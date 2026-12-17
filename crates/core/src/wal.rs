//! WAL archive and restore (port of `clients/cloud_walarchive.py::CloudWalUploader`
//! and `cloud.py::CloudWalDownloader`).
//!
//! Keys: `<prefix>/<server>/wals/<hash_dir>/<name><suffix>` (history files
//! live directly under `wals/`). A WAL is always stored with ONE `PutObject`
//! (atomic: either the whole object exists or nothing does) and success is
//! reported only after S3 acknowledged it. Like the original, an existing
//! object is overwritten unconditionally.
//!
//! Restored files are written to a temporary sibling and renamed into place,
//! so a failed download never leaves a truncated WAL at the destination or
//! in the spool (the original writes in place).

use crate::catalog::join;
use crate::compression::{self, Compression, CompressionLevel, ALLOWED_COMPRESSIONS};
use crate::log;
use crate::s3::{CloudError, Store};
use crate::xlog;
use bytes::Bytes;
use std::io::Write;
use std::path::{Path, PathBuf};
use tokio::io::AsyncReadExt;

/// `CloudWalDownloader.DEFAULT_SPOOL_DIR`.
pub const DEFAULT_SPOOL_DIR: &str = "/var/tmp/walrestore";

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    /// Requested WAL not in the archive (`OperationErrorExit`, exit 1).
    #[error("{0}")]
    NotFound(String),
    /// Spool directory problems (`sys.exit(2)` in the original).
    #[error("{0}")]
    Spool(String),
    #[error(transparent)]
    Cloud(#[from] CloudError),
    #[error("{0}")]
    Other(String),
}

fn basename(p: &str) -> &str {
    p.rsplit('/').next().unwrap_or(p)
}

/// Object key of `wal_path` (`CloudWalUploader.upload_wal` destination).
pub fn wal_key(base: &str, server: &str, wal_path: &str, c: Compression) -> Result<String, WalError> {
    let hd = xlog::hash_dir(wal_path).map_err(|e| WalError::Other(e.to_string()))?;
    let name = format!("{}{}", basename(wal_path), c.wal_suffix());
    Ok(join(&[base, server, "wals", &hd, &name]))
}

/// Uploads one WAL file. `override_tags` (history files: `--history-tags`)
/// replace the default tags when non-empty. Returns the key.
pub async fn archive_wal(
    store: &Store,
    server: &str,
    wal_path: &str,
    c: Compression,
    level: Option<CompressionLevel>,
    override_tags: Option<&[(String, String)]>,
) -> Result<String, WalError> {
    let key = wal_key(&store.target.prefix, server, wal_path, c)?;
    let data = std::fs::read(wal_path).map_err(|e| WalError::Other(format!("{e}: '{wal_path}'")))?;
    let body = match c {
        Compression::None => data,
        _ => compression::compress_file(c, &data[..], Vec::with_capacity(data.len() / 2), level)
            .map_err(|e| WalError::Other(e.to_string()))?,
    };
    // Single PutObject: atomic, never a partially visible object.
    store.put(&key, Bytes::from(body), override_tags).await?;
    Ok(key)
}

/// `_remove_compression_suffix`.
pub fn remove_compression_suffix(p: &str) -> &str {
    for (ext, _) in ALLOWED_COMPRESSIONS {
        if let Some(s) = p.strip_suffix(ext) {
            return s;
        }
    }
    p
}

/// `_validate_wal_path`.
fn validate_wal_path(path: &str, no_partial: bool) -> bool {
    let p = remove_compression_suffix(path);
    if !xlog::is_any_xlog_file(p) {
        log::warning(&format!("Unknown WAL file: {p}"));
        false
    } else if xlog::is_backup_file(p) {
        log::info(&format!("Skipping backup file: {p}"));
        false
    } else if no_partial && xlog::is_partial_file(p) {
        log::info(&format!("Skipping partial file: {p}"));
        false
    } else {
        true
    }
}

pub struct WalDownloader {
    store: Store,
    server: String,
    spool_dir: PathBuf,
}

impl WalDownloader {
    pub fn new(store: Store, server: &str, spool_dir: Option<&Path>) -> Self {
        WalDownloader {
            store,
            server: server.to_string(),
            spool_dir: spool_dir.map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from(DEFAULT_SPOOL_DIR)),
        }
    }

    /// `_try_to_deliver_from_spool`.
    fn try_deliver_from_spool(&self, wal_name: &str, dest: &Path) -> Result<bool, WalError> {
        let p = self.spool_dir.join(wal_name);
        if !p.is_file() {
            return Ok(false);
        }
        log::debug(&format!(
            "Moving WAL file {wal_name} for server {} from spool to destination {}",
            self.server,
            dest.display()
        ));
        move_file(&p, dest).map_err(|e| {
            let m = format!("Failure moving {} to {}: {e}", p.display(), dest.display());
            log::error(&m);
            WalError::Spool(m)
        })?;
        Ok(true)
    }

    /// `_ensure_spool_dir_exists`.
    fn ensure_spool_dir(&self) -> Result<(), WalError> {
        if self.spool_dir.exists() {
            return Ok(());
        }
        log::info(&format!("Creating spool directory {}", self.spool_dir.display()));
        std::fs::create_dir_all(&self.spool_dir).map_err(|e| {
            let m = format!("Cannot create {} directory: {e}", self.spool_dir.display());
            log::error(&m);
            WalError::Spool(m)
        })
    }

    /// `_get_wals_to_download`: requested WAL first, then up to
    /// `parallel - 1` following WALs of the same directory, sorted.
    pub async fn wals_to_download(
        &self,
        wal_name: &str,
        no_partial: bool,
        parallel: i64,
    ) -> Result<Vec<String>, WalError> {
        let hd = xlog::hash_dir(wal_name).map_err(|e| WalError::Other(e.to_string()))?;
        let mut source_dir = join(&[&self.store.target.prefix, &self.server, "wals", &hd]);
        if !source_dir.ends_with('/') {
            source_dir.push('/');
        }
        let parallel = if xlog::is_history_file(wal_name) { 0 } else { parallel };
        let requested = join(&[&source_dir, wal_name]);
        let prefix = if parallel > 1 { source_dir.clone() } else { requested.clone() };

        let mut paths: Vec<String> = self.store.list(&prefix, Some("/")).await?.into_iter().map(|e| e.key).collect();
        paths.sort();
        let mut out: Vec<String> = Vec::new();
        let mut found = false;
        let mut count: i64 = 0;
        let with_partial = format!("{wal_name}{}", xlog::PARTIAL_EXTENSION);
        for path in paths {
            let base = remove_compression_suffix(basename(&path));
            let is_requested = base == wal_name || base == with_partial;
            if is_requested || (path > requested && count < parallel) {
                if !validate_wal_path(&path, no_partial) {
                    continue;
                }
                found |= is_requested;
                log::info(&format!("Found WAL {} for server {} as {path}", basename(&path), self.server));
                out.push(path);
                count += 1;
            }
        }
        if !found {
            return Ok(vec![]);
        }
        // <wal> next to <wal>.partial (CNPG): the complete WAL prevails.
        let all = out.clone();
        out.retain(|p| {
            !(xlog::is_partial_file(remove_compression_suffix(p)) && all.contains(&p.replace(".partial", "")))
        });
        Ok(out)
    }

    /// `download_wal`.
    pub async fn download_wal(
        &self,
        wal_name: &str,
        dest: &Path,
        no_partial: bool,
        parallel: i64,
    ) -> Result<(), WalError> {
        if self.try_deliver_from_spool(wal_name, dest)? {
            log::debug(&format!("Found WAL file {wal_name} for server {} in the spool directory", self.server));
            return Ok(());
        }
        let mut wals = self.wals_to_download(wal_name, no_partial, parallel).await?;
        if wals.is_empty() || !wals[0].contains(wal_name) {
            let m = format!("WAL file {wal_name} for server {} does not exist", self.server);
            log::error(&m);
            return Err(WalError::NotFound(m));
        }
        let requested = wals.remove(0);
        if !wals.is_empty() {
            self.ensure_spool_dir()?;
        }
        let mut bg = tokio::task::JoinSet::new();
        for path in wals {
            let name = remove_compression_suffix(basename(&path)).replace(".partial", "");
            let spool_dest = self.spool_dir.join(name);
            let store = self.store.clone();
            bg.spawn(async move {
                // background failures are logged only, like the original threads
                let _ = download_single(&store, &path, &spool_dest).await;
            });
        }
        let res = download_single(&self.store, &requested, dest).await;
        while bg.join_next().await.is_some() {}
        res
    }
}

/// `shutil.move` for a regular file: rename, or copy + remove across devices.
fn move_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    match std::fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(e) if e.raw_os_error() == Some(libc::EXDEV) => {
            std::fs::copy(src, dst)?;
            std::fs::remove_file(src)
        }
        Err(e) => Err(e),
    }
}

fn tmp_path(dest: &Path) -> PathBuf {
    let mut s = dest.as_os_str().to_os_string();
    s.push(format!(".barman-rs-{}.tmp", std::process::id()));
    PathBuf::from(s)
}

/// `_download_single_wal`: GET, decompress by key suffix, write `dest` atomically.
async fn download_single(store: &Store, key: &str, dest: &Path) -> Result<(), WalError> {
    let res = download_single_inner(store, key, dest).await;
    if let Err(e) = &res {
        log::error(&format!("Failure downloading WAL {key} to {}: {e}", dest.display()));
    }
    res
}

async fn download_single_inner(store: &Store, key: &str, dest: &Path) -> Result<(), WalError> {
    let c = Compression::from_key_suffix(key).map_err(|e| WalError::Other(e.to_string()))?;
    log::debug(&format!(
        "Downloading {key} to {} ({})",
        dest.display(),
        match c {
            Compression::None => "no compression".to_string(),
            Compression::Gzip => "decompressing gzip".to_string(),
            Compression::Zstd => "decompressing zstd".to_string(),
        }
    ));
    let mut body = store.get_stream(key).await?;
    let mut buf = Vec::new();
    body.read_to_end(&mut buf).await.map_err(|e| WalError::Other(format!("reading {key}: {e}")))?;
    let dest = dest.to_path_buf();
    tokio::task::spawn_blocking(move || write_atomic(c, buf, &dest))
        .await
        .map_err(|e| WalError::Other(e.to_string()))?
        .map_err(|e| WalError::Other(e.to_string()))
}

fn write_atomic(c: Compression, data: Vec<u8>, dest: &Path) -> std::io::Result<()> {
    let tmp = tmp_path(dest);
    let r = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        match c {
            Compression::None => f.write_all(&data)?,
            _ => {
                compression::decompress_to_file(c, std::io::Cursor::new(data), &mut f)?;
            }
        }
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, dest)
    })();
    if r.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys() {
        assert_eq!(
            wal_key("p/q", "srv", "/pg/pg_wal/000000010000000A000000FF", Compression::Zstd).unwrap(),
            "p/q/srv/wals/000000010000000A/000000010000000A000000FF.zst"
        );
        assert_eq!(wal_key("", "srv", "00000002.history", Compression::None).unwrap(), "srv/wals/00000002.history");
        assert_eq!(
            wal_key("p", "s", "000000010000000000000003.partial", Compression::Gzip).unwrap(),
            "p/s/wals/0000000100000000/000000010000000000000003.partial.gz"
        );
        assert!(wal_key("p", "s", "nope", Compression::None).is_err());
    }

    #[test]
    fn suffixes() {
        assert_eq!(remove_compression_suffix("a/000000010000000000000001.zst"), "a/000000010000000000000001");
        assert_eq!(remove_compression_suffix("x.partial.gz"), "x.partial");
        assert_eq!(remove_compression_suffix("x.tmp"), "x.tmp");
        assert!(validate_wal_path("w/0000000100000000/000000010000000000000001.lz4", false));
        assert!(!validate_wal_path("w/0000000100000000/000000010000000000000001.partial", true));
        assert!(!validate_wal_path("w/0000000100000000/000000010000000000000001.00000028.backup.gz", false));
        assert!(!validate_wal_path("w/0000000100000000/junk", false));
    }
}
