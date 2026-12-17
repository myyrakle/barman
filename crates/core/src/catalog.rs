//! Backup catalog in cloud storage (port of `cloud.py::CloudBackupCatalog`
//! plus `annotations.py::KeepManagerMixinCloud` / `AnnotationManagerCloud`).
//!
//! Key layout (all relative to the S3 URL path):
//! `<server>/base/<backup_id>/{backup.info,data*.tar*,<oid>*.tar*,annotations/keep}`
//! and `<server>/wals/<hash dir>/<wal>[.<compression>]`.

use std::collections::{BTreeMap, HashSet};

use tokio::io::AsyncReadExt;

use crate::backup_info::{BackupInfo, STATUS_FAILED, STATUS_STARTED};
use crate::compression::{Compression, CompressionError, ALLOWED_COMPRESSIONS};
use crate::log;
use crate::s3::{CloudError, Store};
use crate::xlog;

/// The only annotation key barman writes.
pub const KEEP_ANNOTATION: &str = "keep";

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("{0}")]
    Cloud(#[from] CloudError),
    /// Generic failure (Python `ValueError` / unexpected exception): exit 4.
    #[error("{0}")]
    Other(String),
    /// Expected backup files are missing (already logged); Python `SystemExit(1)`.
    #[error("missing backup files")]
    MissingFiles,
}

pub type Result<T> = std::result::Result<T, CatalogError>;

/// One object of a backup with the compression inferred from its extension.
/// bzip2/snappy/lz4 are recorded like the original does, but as
/// `Err(Unsupported)`: callers that only need the keys (delete) ignore it,
/// callers that decompress (restore) must check it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupKey {
    pub key: String,
    pub compression: std::result::Result<Compression, CompressionError>,
}

/// Files of one backup: `(oid or "data", objects in part order)`.
/// `data` comes first, then the tablespaces in `backup.info` order. The
/// objects are the main file followed by the `_NNNN` parts in bucket listing
/// order (empty when the main file and parts are missing).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupFiles {
    pub data: Vec<(String, Vec<BackupKey>)>,
}

pub struct Catalog {
    store: Store,
    server: String,
    /// `<path>/<server>/base`
    prefix: String,
    /// `<path>/<server>/wals`
    wal_prefix: String,
    backups: Option<BTreeMap<String, BackupInfo>>,
    unreadable: Vec<String>,
    wal_paths: Option<BTreeMap<String, String>>,
    annotations: Option<HashSet<(String, String)>>,
}

/// `os.path.join` for key components (empty components are skipped).
pub fn join(parts: &[&str]) -> String {
    let mut out = String::new();
    for p in parts.iter().filter(|p| !p.is_empty()) {
        if p.starts_with('/') {
            out.clear();
        }
        if !out.is_empty() && !out.ends_with('/') {
            out.push('/');
        }
        out.push_str(p);
    }
    out
}

/// `re.match(r"(\d{8})T\d{6}$", s)`: `$` also matches before one trailing newline.
pub fn is_backup_id(s: &str) -> bool {
    let s = s.strip_suffix('\n').unwrap_or(s);
    let b = s.as_bytes();
    b.len() == 15
        && b[..8].iter().all(u8::is_ascii_digit)
        && b[8] == b'T'
        && b[9..].iter().all(u8::is_ascii_digit)
}

/// `os.path.splitext(name)` limited to the last extension.
fn splitext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(i) if name[..i].chars().any(|c| c != '.') => (&name[..i], &name[i..]),
        _ => (name, ""),
    }
}

fn basename(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

impl Catalog {
    pub async fn new(store: Store, server: &str) -> Catalog {
        let path = store.target.prefix.clone();
        Catalog {
            prefix: join(&[&path, server, "base"]),
            wal_prefix: join(&[&path, server, "wals"]),
            store,
            server: server.to_string(),
            backups: None,
            unreadable: vec![],
            wal_paths: None,
            annotations: None,
        }
    }

    pub fn server(&self) -> &str {
        &self.server
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// `<path>/<server>/base/<backup_id>`
    pub fn backup_prefix(&self, backup_id: &str) -> String {
        join(&[&self.prefix, backup_id])
    }

    /// Backup ids whose `backup.info` could not be read or parsed.
    pub fn unreadable_backups(&self) -> &[String] {
        &self.unreadable
    }

    /// `get_backup_info`: `None` when the object does not exist.
    pub async fn backup_info(&self, backup_id: &str) -> Result<Option<BackupInfo>> {
        let key = join(&[&self.prefix, backup_id, "backup.info"]);
        let Some(bytes) = self.read_object(&key).await? else {
            return Ok(None);
        };
        let text = String::from_utf8(bytes)
            .map_err(|e| CatalogError::Other(format!("backup.info of {backup_id} is not UTF-8: {e}")))?;
        BackupInfo::load(backup_id, &text)
            .map(Some)
            .map_err(|e| CatalogError::Other(e.to_string()))
    }

    /// `remote_open` + read: `Ok(None)` only for `NoSuchKey`.
    async fn read_object(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut stream = match self.store.get_stream(key).await {
            Ok(s) => s,
            Err(CloudError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut buf = Vec::new();
        stream
            .read_to_end(&mut buf)
            .await
            .map_err(|e| CloudError::Network(format!("read {key}: {e}")))?;
        Ok(Some(buf))
    }

    /// `get_backup_list`: loaded once; unreadable backups are skipped with a warning.
    pub async fn backups(&mut self) -> Result<&BTreeMap<String, BackupInfo>> {
        if self.backups.is_none() {
            let mut list = BTreeMap::new();
            let entries = self.store.list(&format!("{}/", self.prefix), Some("/")).await?;
            for e in entries {
                // We want only the directories
                if !e.key.ends_with('/') {
                    continue;
                }
                let backup_id = basename(e.key.trim_end_matches('/')).to_string();
                match self.backup_info(&backup_id).await {
                    Ok(Some(info)) => {
                        list.insert(backup_id, info);
                    }
                    Ok(None) => {}
                    Err(exc) => {
                        log::warning(&format!("Unable to open backup.info file for {backup_id}: {exc}"));
                        self.unreadable.push(backup_id);
                    }
                }
            }
            self.backups = Some(list);
        }
        Ok(self.backups.as_ref().unwrap())
    }

    /// Drops a backup from the cached list (after deleting it).
    pub fn remove_backup_from_cache(&mut self, backup_id: &str) {
        if let Some(b) = &mut self.backups {
            b.remove(backup_id);
        }
    }

    /// `parse_backup_id`: a backup id, a name, or `latest`/`last`/`oldest`/`first`/`last-failed`.
    pub async fn resolve(&mut self, id_or_name: &str) -> Result<String> {
        if is_backup_id(id_or_name) {
            return Ok(id_or_name.to_string());
        }
        let server = self.server.clone();
        let backups = self.backups().await?;
        resolve_in(backups, &server, id_or_name)
    }

    /// `get_backup_files`. With `allow_missing == false` a missing main file
    /// (and no snapshots) logs an error and returns [`CatalogError::MissingFiles`].
    pub async fn backup_files(&self, info: &BackupInfo, allow_missing: bool) -> Result<BackupFiles> {
        let source_dir = self.backup_prefix(info.backup_id());
        let entries = self.store.list(&format!("{source_dir}/"), Some("/")).await?;
        let items: Vec<String> = entries.into_iter().map(|e| e.key).collect();
        backup_files_from_listing(info, &source_dir, &self.server, &items, allow_missing)
    }

    /// `get_wal_paths`: WAL name (without compression suffix) -> object key.
    pub async fn wal_paths(&mut self) -> Result<&BTreeMap<String, String>> {
        if self.wal_paths.is_none() {
            let keys: Vec<String> = self.store.list(&format!("{}/", self.wal_prefix), None).await?.into_iter().map(|e| e.key).collect();
            self.wal_paths = Some(wal_paths_from_listing(&keys));
        }
        Ok(self.wal_paths.as_ref().unwrap())
    }

    /// `<path>/<server>/base`
    pub fn base_prefix(&self) -> &str {
        &self.prefix
    }

    /// `<path>/<server>/wals`
    pub fn wal_prefix(&self) -> &str {
        &self.wal_prefix
    }

    pub fn remove_wal_from_cache(&mut self, wal_name: &str) {
        if let Some(w) = &mut self.wal_paths {
            w.remove(wal_name);
        }
    }

    /// Key of the annotation `key` of a backup.
    pub fn annotation_key(&self, backup_id: &str, key: &str) -> String {
        join(&[self.store.target.prefix.as_str(), &self.server, "base", backup_id, "annotations", key])
    }

    async fn populate_annotation_cache(&mut self) -> Result<()> {
        let keys: Vec<String> = self.store.list(&format!("{}/", self.prefix), None).await?.into_iter().map(|e| e.key).collect();
        self.annotations = Some(annotation_cache_from_listing(&keys));
        Ok(())
    }

    /// `get_keep_target`: the first line of the `keep` annotation, if any.
    /// With `use_cache` the bucket is walked once to learn which annotations exist.
    pub async fn keep_target_with(&mut self, backup_id: &str, use_cache: bool) -> Result<Option<String>> {
        if use_cache {
            if self.annotations.is_none() {
                self.populate_annotation_cache().await?;
            }
            let known = self.annotations.as_ref().unwrap();
            if !known.contains(&(backup_id.to_string(), KEEP_ANNOTATION.to_string())) {
                return Ok(None);
            }
        }
        let key = self.annotation_key(backup_id, KEEP_ANNOTATION);
        let Some(bytes) = self.read_object(&key).await? else {
            return Ok(None);
        };
        annotation_first_line(&key, &bytes).map(Some)
    }

    pub async fn keep_target(&mut self, backup_id: &str) -> Result<Option<String>> {
        self.keep_target_with(backup_id, true).await
    }
}

/// `get_backup_files` on the listing (delimiter `/`) of `<source_dir>/`.
pub fn backup_files_from_listing(
    info: &BackupInfo,
    source_dir: &str,
    server: &str,
    items: &[String],
    allow_missing: bool,
) -> Result<BackupFiles> {
    struct Slot {
        name: String,
        base: String,
        keys: Vec<BackupKey>,
        main_found: bool,
    }
    let mut slots = vec![Slot {
        name: "data".into(),
        base: join(&[source_dir, "data"]),
        keys: vec![],
        main_found: false,
    }];
    let tablespaces = info.tablespaces().map_err(|e| CatalogError::Other(e.to_string()))?;
    for t in tablespaces.into_iter().flatten() {
        slots.push(Slot {
            name: t.oid.to_string(),
            base: join(&[source_dir, &t.oid.to_string()]),
            keys: vec![],
            main_found: false,
        });
    }

    for item in items {
        let item = item.as_str();
        for slot in slots.iter_mut() {
            if !item.starts_with(&slot.base) {
                continue;
            }
            // Automatically detect additional files
            let suffix = &item[slot.base.len()..];
            // Avoid to match items that are prefix of other items
            if !suffix.starts_with(['.', '_']) {
                log::debug(&format!("Skipping spurious prefix match: {}|{suffix}", slot.base));
                continue;
            }
            // A suffix starting with `_` is an additional part, otherwise it is the main file.
            let is_part = suffix.starts_with('_');
            let ext = if is_part {
                suffix.split_once('.').map_or(suffix, |(_, e)| e)
            } else {
                &suffix[1..]
            };
            let compression = match ext {
                "tar" => Ok(Compression::None),
                "tar.gz" => Ok(Compression::Gzip),
                "tar.zst" => Ok(Compression::Zstd),
                "tar.bz2" => Err(CompressionError::Unsupported("bzip2".into())),
                "tar.snappy" => Err(CompressionError::Unsupported("snappy".into())),
                "tar.lz4" => Err(CompressionError::Unsupported("lz4".into())),
                _ => {
                    log::warning(&format!("Skipping unknown extension: {ext}"));
                    continue;
                }
            };
            let entry = BackupKey { key: item.to_string(), compression };
            if is_part {
                slot.keys.push(entry);
            } else if slot.main_found {
                // the original overwrites `info.path`: the last main file wins
                slot.keys[0] = entry;
            } else {
                slot.keys.insert(0, entry);
                slot.main_found = true;
            }
            log::info(&format!(
                "Found file from backup '{}' of server '{}': {item}",
                info.backup_id(),
                server
            ));
            break;
        }
    }

    let no_snapshots = info.raw("snapshots_info").is_none();
    for slot in &slots {
        if !slot.main_found && no_snapshots {
            let msg = format!("Missing file {}.* for server {}", slot.base, server);
            if allow_missing {
                log::warning(&msg);
            } else {
                log::error(&msg);
                return Err(CatalogError::MissingFiles);
            }
        }
    }
    Ok(BackupFiles {
        data: slots
            .into_iter()
            .map(|s| (s.name, s.keys))
            .collect(),
    })
}

/// `get_wal_paths` on the recursive listing of `<path>/<server>/wals/`.
pub fn wal_paths_from_listing(keys: &[String]) -> BTreeMap<String, String> {
    let mut paths = BTreeMap::new();
    for key in keys {
        let base = basename(key);
        if xlog::is_any_xlog_file(base) {
            // an uncompressed xlog of some kind
            paths.insert(base.to_string(), key.clone());
        } else {
            // allow one suffix for compression and try again
            let (name, suffix) = splitext(base);
            if ALLOWED_COMPRESSIONS.iter().any(|(ext, _)| *ext == suffix) && xlog::is_any_xlog_file(name) {
                paths.insert(name.to_string(), key.clone());
            }
        }
    }
    paths
}

/// `_populate_annotation_cache` on the recursive listing of `<path>/<server>/base/`.
pub fn annotation_cache_from_listing(keys: &[String]) -> HashSet<(String, String)> {
    let mut cache = HashSet::new();
    for key in keys {
        let parts: Vec<&str> = key.split('/').collect();
        if parts.len() > 3 && parts[parts.len() - 2] == "annotations" {
            cache.insert((parts[parts.len() - 3].to_string(), parts[parts.len() - 1].to_string()));
        }
    }
    cache
}

/// `readline().decode("utf-8")` of an annotation object.
pub fn annotation_first_line(key: &str, bytes: &[u8]) -> Result<String> {
    // `readline()`: up to and including the first newline
    let end = bytes.iter().position(|b| *b == b'\n').map_or(bytes.len(), |i| i + 1);
    String::from_utf8(bytes[..end].to_vec()).map_err(|e| CatalogError::Other(format!("annotation {key} is not UTF-8: {e}")))
}

/// `parse_backup_id` on a loaded backup list.
pub fn resolve_in(backups: &BTreeMap<String, BackupInfo>, server: &str, id_or_name: &str) -> Result<String> {
    if is_backup_id(id_or_name) {
        return Ok(id_or_name.to_string());
    }
    if !backups.is_empty() {
        let found = match id_or_name {
            "last" | "latest" => backups
                .iter()
                .rev()
                .find(|(_, b)| b.status() != Some(STATUS_STARTED))
                .map(|(id, _)| id.clone()),
            "first" | "oldest" => backups
                .iter()
                .find(|(_, b)| b.status() != Some(STATUS_STARTED))
                .map(|(id, _)| id.clone()),
            "last-failed" => backups
                .iter()
                .rev()
                .find(|(_, b)| b.status() == Some(STATUS_FAILED))
                .map(|(id, _)| id.clone()),
            _ => None,
        };
        if let Some(id) = found {
            return Ok(id);
        }
    }
    let matching: Vec<&str> = backups
        .values()
        .filter(|b| b.backup_name() == Some(id_or_name))
        .map(|b| b.backup_id())
        .collect();
    match matching.as_slice() {
        [] => Err(CatalogError::Other(format!("Unknown backup '{id_or_name}' for server '{server}'"))),
        [one] => Ok(one.to_string()),
        many => Err(CatalogError::Other(format!(
            "Multiple backups found matching name '{id_or_name}' (try using backup ID instead): {}",
            many.join(" ")
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_id_regex() {
        assert!(is_backup_id("20261217T180001"));
        assert!(is_backup_id("20261217T180001\n"));
        assert!(!is_backup_id("20261217T18000"));
        assert!(!is_backup_id("20261217T1800011"));
        assert!(!is_backup_id("latest"));
        assert!(!is_backup_id("x20261217T180001"));
    }

    #[test]
    fn splitext_like_python() {
        assert_eq!(splitext("000000010000000000000001.gz"), ("000000010000000000000001", ".gz"));
        assert_eq!(splitext("00000002.history.zst"), ("00000002.history", ".zst"));
        assert_eq!(splitext("abc"), ("abc", ""));
        assert_eq!(splitext(".gz"), (".gz", ""));
    }

    #[test]
    fn join_skips_empty() {
        assert_eq!(join(&["", "srv", "base"]), "srv/base");
        assert_eq!(join(&["a/b", "srv", "base"]), "a/b/srv/base");
    }
}
