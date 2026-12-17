//! Backup deletion with WAL cleanup (port of `clients/cloud_backup_delete.py`
//! plus `BackupManager.should_remove_wals` / `find_*_backup_in` /
//! `get_timelines_to_protect`).
//!
//! The algorithm runs against a [`Backend`]: [`S3Backend`] for the real
//! command and [`MemoryBackend`] (an in-memory bucket) for
//! [`plan_deletions`] and the unit tests. Order of operations, per backup
//! (oldest first when driven by a retention policy):
//!
//! 1. delete every data/tablespace object of the backup (`--batch-size`
//!    batches, optional Object Lock check), then `backup.info` only if all of
//!    them were deleted; any failure exits 1 with `backup.info` left in place;
//! 2. delete whole WAL prefixes (`<tli><log>/`) that are entirely older than
//!    the next backup's `begin_wal`, then individual WALs older than it,
//!    except history files, WALs of timelines that other backups use and WAL
//!    ranges needed by `keep:standalone` backups. A failed WAL delete is
//!    logged and the command goes on (exit 0), a failed prefix delete exits 4.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::task::{Context, Poll, Waker};

use chrono::{DateTime, TimeZone};

use crate::backup_info::{BackupInfo, STATUS_DONE, STATUS_STARTED, STATUS_WAITING_FOR_WALS};
use crate::catalog::{self, join, BackupFiles, Catalog, CatalogError};
use crate::log;
use crate::pyliteral::{repr, PyValue};
use crate::retention::{PolicyError, RetentionPolicy, RetentionStatus, TARGET_STANDALONE};
use crate::s3::{CloudError, DeleteFailure, Store, MAX_DELETE_BATCH_SIZE};
use crate::xlog;

/// How the command ends early.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fail {
    /// `except Exception` in `main`: logged as `... exception: <msg>`, exit 4.
    General(String),
    /// `SystemExit(code)` (message already logged).
    Exit(i32),
}

impl From<CatalogError> for Fail {
    fn from(e: CatalogError) -> Self {
        match e {
            CatalogError::MissingFiles => Fail::Exit(1),
            e => Fail::General(e.to_string()),
        }
    }
}

impl From<CloudError> for Fail {
    fn from(e: CloudError) -> Self {
        Fail::General(e.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// `-b/--backup-id`: an id, a name or a shortcut (`oldest`, ...).
    BackupId(String),
    /// `-r/--retention-policy`
    RetentionPolicy(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    pub request: Request,
    pub minimum_redundancy: u128,
    pub dry_run: bool,
    pub check_object_lock: bool,
}

/// Storage operations the algorithm needs (the original's
/// `CloudBackupCatalog` + `CloudInterface` calls).
pub trait Backend {
    fn server(&self) -> &str;
    /// `catalog.prefix` (`<path>/<server>/base`).
    fn base_prefix(&self) -> &str;
    /// `get_backup_list` (fresh) and the unreadable backup ids.
    fn backups(&mut self) -> impl Future<Output = Result<(BTreeMap<String, BackupInfo>, Vec<String>), Fail>>;
    /// `get_backup_info`: re-read from storage.
    fn backup_info(&mut self, id: &str) -> impl Future<Output = Result<Option<BackupInfo>, Fail>>;
    /// `get_keep_target(id, use_cache)`.
    fn keep_target(&mut self, id: &str, use_cache: bool) -> impl Future<Output = Result<Option<String>, Fail>>;
    /// `get_backup_files(info, allow_missing=True)`.
    fn backup_files(&mut self, info: &BackupInfo) -> impl Future<Output = Result<BackupFiles, Fail>>;
    /// `get_wal_prefixes`: common prefixes (ending in `/`) under the wals prefix.
    fn wal_prefixes(&mut self) -> impl Future<Output = Result<Vec<String>, Fail>>;
    /// A fresh `get_wal_paths` listing; errors are reported as text.
    fn wal_paths(&mut self) -> impl Future<Output = Result<BTreeMap<String, String>, String>>;
    /// `delete_under_prefix`.
    fn delete_under_prefix(&mut self, prefix: &str) -> impl Future<Output = Result<(), Fail>>;
    /// `delete_objects(paths, check_locks=...)`.
    fn delete_objects(&mut self, keys: &[String], check_locks: bool) -> impl Future<Output = Result<(), String>>;
    /// A line on stdout (the `--dry-run` messages).
    fn print(&mut self, line: &str);
}

fn py_list(items: &[String]) -> String {
    repr(&PyValue::List(items.iter().map(|s| PyValue::Str(s.clone())).collect()))
}

/// `_get_files_for_backup`: PGDATA first, then tablespaces by OID; per
/// slot the main file then the additional `_NNNN` parts sorted by path.
pub fn files_for_backup(files: &BackupFiles) -> Vec<String> {
    let mut slots: Vec<(i64, &String, &Vec<catalog::BackupKey>)> = files
        .data
        .iter()
        .map(|(name, keys)| {
            // `x[0] if x[0] else -1`: PGDATA (and a falsy OID 0) sort first
            let oid = if name == "data" {
                -1
            } else {
                name.parse::<i64>().map(|o| if o == 0 { -1 } else { o }).unwrap_or(-1)
            };
            (oid, name, keys)
        })
        .collect();
    slots.sort_by_key(|(oid, _, _)| *oid);
    let mut out = Vec::new();
    for (_, name, keys) in slots {
        let is_part = |k: &str| {
            let base = k.rsplit('/').next().unwrap_or(k);
            base.get(name.len()..).is_some_and(|s| s.starts_with('_'))
        };
        let (mut parts, main): (Vec<&str>, Vec<&str>) = keys.iter().map(|k| k.key.as_str()).partition(|k| is_part(k));
        parts.sort_unstable();
        out.extend(main.into_iter().chain(parts).map(str::to_string));
    }
    out
}

/// `(tli, log)` of a WAL name as `xlog.decode_segment_name` + unpacking;
/// `None` or a history file name fails like the original's `TypeError`.
fn decode_tli_log(name: Option<&str>) -> Result<(u32, u32), Fail> {
    let name = name.ok_or_else(|| Fail::General("expected string or bytes-like object, got 'NoneType'".into()))?;
    match xlog::decode_segment_name(name).map_err(|e| Fail::General(e.to_string()))? {
        (tli, Some(log), _) => Ok((tli, log)),
        _ => Err(Fail::General("'>=' not supported between instances of 'int' and 'NoneType'".into())),
    }
}

fn none_cmp(op: &str) -> Fail {
    Fail::General(format!("'{op}' not supported between instances of 'str' and 'NoneType'"))
}

const COPY_DONE: [&str; 2] = [STATUS_WAITING_FOR_WALS, STATUS_DONE];

/// `find_previous_backup_in` / `find_next_backup_in` with the default status filter.
fn find_adjacent<'a>(
    backups: &'a BTreeMap<String, BackupInfo>,
    id: &str,
    forward: bool,
) -> Result<Option<&'a BackupInfo>, Fail> {
    if !backups.contains_key(id) {
        return Err(Fail::General(format!("Could not find backup_id {id}")));
    }
    let ok = |b: &&BackupInfo| b.status().is_some_and(|s| COPY_DONE.contains(&s));
    Ok(if forward {
        backups.range::<str, _>((std::ops::Bound::Excluded(id), std::ops::Bound::Unbounded)).map(|(_, b)| b).find(ok)
    } else {
        backups
            .range::<str, _>((std::ops::Bound::Unbounded, std::ops::Bound::Excluded(id)))
            .rev()
            .map(|(_, b)| b)
            .find(ok)
    })
}

type WalRanges = Vec<(Option<String>, Option<String>)>;

struct Deleter<'a, B: Backend> {
    be: &'a mut B,
    opts: &'a Options,
    /// `catalog.get_backup_list()` (entries removed after each deletion).
    backups: BTreeMap<String, BackupInfo>,
    /// `catalog._wal_paths`
    wal_cache: Option<BTreeMap<String, String>>,
}

impl<B: Backend> Deleter<'_, B> {
    /// `BackupManager.should_remove_wals`
    async fn should_remove_wals(&mut self, id: &str, skip_if_standalone: bool) -> Result<(bool, WalRanges), Fail> {
        let mut previous = find_adjacent(&self.backups, id, false)?.cloned();
        let mut ranges = Vec::new();
        loop {
            let Some(prev) = previous else { return Ok((true, ranges)) };
            if self.be.keep_target(prev.backup_id(), true).await?.as_deref() == Some(TARGET_STANDALONE) {
                if skip_if_standalone {
                    return Ok((false, vec![]));
                }
                ranges.push((prev.begin_wal().map(str::to_string), prev.end_wal().map(str::to_string)));
                previous = find_adjacent(&self.backups, prev.backup_id(), false)?.cloned();
            } else {
                return Ok((false, vec![]));
            }
        }
    }

    /// `_remove_wals_for_backup`
    async fn remove_wals(&mut self, deleted: &BackupInfo, skip_if_standalone: bool) -> Result<(), Fail> {
        let id = deleted.backup_id().to_string();
        let (should_remove, ranges) = self.should_remove_wals(&id, skip_if_standalone).await?;
        let next = find_adjacent(&self.backups, &id, true)?.cloned();
        let mut to_delete: BTreeMap<String, String> = BTreeMap::new();
        if should_remove {
            let remove_until = next.as_ref().unwrap_or(deleted);
            // `get_timelines_to_protect`: the original skips the deleted
            // backup by identity, but `deleted` is a freshly loaded object,
            // so every listed backup's timeline counts.
            let mut protect: HashSet<Option<i64>> = HashSet::new();
            for b in self.backups.values() {
                protect.insert(b.timeline().map_err(|e| Fail::General(e.to_string()))?);
            }
            protect.remove(&remove_until.timeline().map_err(|e| Fail::General(e.to_string()))?);

            let mut deletable: Vec<String> = Vec::new();
            for prefix in self.be.wal_prefixes().await? {
                let parts: Vec<&str> = prefix.split('/').collect();
                let decoded = if parts.len() >= 2 { xlog::decode_hash_dir(parts[parts.len() - 2]).ok() } else { None };
                let Some((tli, log)) = decoded else {
                    log::warning(&format!("Ignoring malformed WAL object prefix: {prefix}"));
                    continue;
                };
                if protect.contains(&Some(i64::from(tli))) {
                    continue;
                }
                let mut protected = false;
                for (begin, end) in &ranges {
                    let (bt, bl) = decode_tli_log(begin.as_deref())?;
                    let (et, el) = decode_tli_log(end.as_deref())?;
                    if tli >= bt && log >= bl && tli <= et && log <= el {
                        protected = true;
                        break;
                    }
                }
                if !protected {
                    let (ut, ul) = decode_tli_log(remove_until.begin_wal())?;
                    if tli == ut && log < ul {
                        // every WAL under this prefix predates the backup
                        deletable.push(prefix);
                    }
                }
            }
            for prefix in &deletable {
                if self.opts.dry_run {
                    self.be.print(&format!(
                        "Skipping deletion of all objects under prefix {prefix} due to --dry-run option"
                    ));
                } else {
                    self.be.delete_under_prefix(prefix).await?;
                }
            }
            if self.wal_cache.is_none() {
                match self.be.wal_paths().await {
                    Ok(w) => self.wal_cache = Some(w),
                    Err(e) => {
                        log::error(&format!(
                            "Cannot clean up WALs for backup {id} because an error occurred listing WALs: {e}"
                        ));
                        return Ok(());
                    }
                }
            }
            let until = remove_until.begin_wal();
            for (name, path) in self.wal_cache.as_ref().unwrap() {
                // already covered by a prefix (keeps the dry-run output accurate)
                if deletable.iter().any(|p| path.starts_with(p.as_str())) {
                    continue;
                }
                if xlog::is_history_file(name) {
                    continue;
                }
                if !protect.is_empty() {
                    let (tli, _, _) = xlog::decode_segment_name(name).map_err(|e| Fail::General(e.to_string()))?;
                    if protect.contains(&Some(i64::from(tli))) {
                        continue;
                    }
                }
                // in a range required by an archival standalone backup
                let range_name =
                    if xlog::is_backup_file(name) { name.get(..24).unwrap_or(name) } else { name.as_str() };
                let mut in_range = false;
                for (begin, end) in &ranges {
                    let begin = begin.as_deref().ok_or_else(|| none_cmp(">="))?;
                    if range_name >= begin {
                        let end = end.as_deref().ok_or_else(|| none_cmp("<="))?;
                        if range_name <= end {
                            in_range = true;
                            break;
                        }
                    }
                }
                if in_range {
                    continue;
                }
                if name.as_str() < until.ok_or_else(|| none_cmp("<"))? {
                    to_delete.insert(name.clone(), path.clone());
                }
            }
        }
        let mut paths: Vec<String> = to_delete.values().cloned().collect();
        paths.sort();
        if !paths.is_empty() {
            if self.opts.dry_run {
                self.be.print(&format!("Skipping deletion of objects {} due to --dry-run option", py_list(&paths)));
            } else if let Err(e) = self.be.delete_objects(&paths, false).await {
                log::error(&format!(
                    "Could not delete the following WALs for backup {id}: {}, Reason: {e}",
                    py_list(&paths)
                ));
                // leave them in the cache for a later deletion
                return Ok(());
            }
            if let Some(cache) = &mut self.wal_cache {
                for name in to_delete.keys() {
                    cache.remove(name);
                }
            }
        }
        Ok(())
    }

    /// `_delete_backup`
    async fn delete_backup(&mut self, id: &str, skip_if_standalone: bool) -> Result<(), Fail> {
        let Some(info) = self.be.backup_info(id).await? else {
            log::warning(&format!("Backup {id} does not exist"));
            return Ok(());
        };
        if info.raw("snapshots_info").is_some() {
            if !self.opts.dry_run {
                return Err(Fail::General(format!("Deleting snapshot backup {id} is not supported")));
            }
            self.be.print("Skipping deletion of snapshots due to --dry-run option");
            let label = join(&[self.be.base_prefix(), id, "backup_label"]);
            self.be.print(&format!("Skipping deletion of {label} due to --dry-run option"));
        }
        let files = files_for_backup(&self.be.backup_files(&info).await?);
        let info_path = join(&[self.be.base_prefix(), id, "backup.info"]);
        log::debug(&format!("Will delete backup.info file at {info_path}"));
        if self.opts.dry_run {
            let mut all = files.clone();
            all.push(info_path);
            self.be.print(&format!("Skipping deletion of objects {} due to --dry-run option", py_list(&all)));
        } else {
            // backup.info goes last so that a failed deletion can be retried
            let res = match self.be.delete_objects(&files, self.opts.check_object_lock).await {
                Ok(()) => self.be.delete_objects(std::slice::from_ref(&info_path), false).await,
                Err(e) => Err(e),
            };
            if let Err(e) = res {
                log::error(&format!("Could not delete backup {id}: {e}"));
                return Err(Fail::Exit(1));
            }
        }
        self.remove_wals(&info, skip_if_standalone).await?;
        // after the WAL cleanup, which needs the backup in the list
        self.backups.remove(id);
        Ok(())
    }
}

/// `cloud_backup_delete.main` after the cloud interface is set up.
pub async fn run<B: Backend, Tz: TimeZone>(be: &mut B, opts: &Options, now: &DateTime<Tz>) -> Result<(), Fail> {
    let server = be.server().to_string();
    let (backups, unreadable) = be.backups().await?;
    if !unreadable.is_empty() {
        log::error(&format!(
            "Cannot read the following backups: {}\nUnsafe to proceed with deletion due to failure reading backup catalog",
            py_list(&unreadable)
        ));
        return Err(Fail::Exit(1));
    }
    let mut d = Deleter { be, opts, backups, wal_cache: None };
    match &opts.request {
        Request::BackupId(raw) => {
            let id = catalog::resolve_in(&d.backups, &server, raw)?;
            if d.be.keep_target(&id, false).await?.is_some() {
                log::error(&format!(
                    "Skipping delete of backup {id} for server {server} as it has a current keep request. \
                     If you really want to delete this backup please remove the keep and try again."
                ));
                return Err(Fail::Exit(1));
            }
            if opts.minimum_redundancy > 0 {
                let completed = d.backups.values().filter(|b| b.status() != Some(STATUS_STARTED)).count() as u128;
                if opts.minimum_redundancy >= completed {
                    log::error(&format!(
                        "Skipping delete of backup {id} for server {server} due to minimum redundancy requirements \
                         (minimum redundancy = {}, current redundancy = {completed})",
                        opts.minimum_redundancy
                    ));
                    return Err(Fail::Exit(1));
                }
            }
            d.delete_backup(&id, true).await
        }
        Request::RetentionPolicy(value) => {
            let policy = match RetentionPolicy::parse(value) {
                Ok(p) => p,
                Err(PolicyError::Invalid(msg)) => {
                    log::error(&format!("Could not create retention policy {value}: {msg}"));
                    return Err(Fail::Exit(3));
                }
                Err(PolicyError::Other(msg)) => return Err(Fail::General(msg)),
            };
            // get_keep_target of every DONE backup, newest first like the report
            let mut keeps = HashMap::new();
            for (id, b) in d.backups.iter().rev() {
                if b.parent_backup_id().is_none() && b.status() == Some(STATUS_DONE) {
                    keeps.insert(id.clone(), d.be.keep_target(id, true).await?);
                }
            }
            let report = policy
                .backup_report(&d.backups, &keeps, opts.minimum_redundancy, &server, now)
                .map_err(Fail::General)?;
            // oldest first, so that the WALs are cleaned up after each one
            let obsolete: Vec<String> =
                report.iter().filter(|(_, s)| **s == RetentionStatus::Obsolete).map(|(id, _)| id.clone()).collect();
            for id in obsolete {
                d.delete_backup(&id, false).await?;
            }
            Ok(())
        }
    }
}

// ------------------------------------------------------------------ S3

/// The real backend: the catalog in the bucket.
pub struct S3Backend {
    catalog: Catalog,
    /// `delete_batch_size` (clamped to 1..=1000).
    batch_size: usize,
}

impl S3Backend {
    /// `batch_size`: `--batch-size` (clamped like the original).
    pub async fn new(store: Store, server: &str, batch_size: Option<i128>) -> S3Backend {
        let batch_size =
            batch_size.map_or(MAX_DELETE_BATCH_SIZE, |b| b.clamp(1, MAX_DELETE_BATCH_SIZE as i128) as usize);
        S3Backend { catalog: Catalog::new(store, server).await, batch_size }
    }

    fn store(&self) -> &Store {
        self.catalog.store()
    }
}

/// `prefix`: `delete_under_prefix` says "Deletion" for bulk errors too.
fn log_failures(failures: &[DeleteFailure], prefix: bool) {
    for f in failures {
        if !f.bulk && f.code.is_empty() {
            // `_delete_object`: `except Exception` (not a ClientError)
            log::error(&format!("Deletion of object {} failed with error: {}", f.key, f.message));
            continue;
        }
        let what = if f.bulk && !prefix { "Bulk deletion" } else { "Deletion" };
        log::error(&format!(
            "{what} of object {} failed with error code: \"{}\", message: \"{}\"",
            f.key, f.code, f.message
        ));
    }
}

/// `CloudInterface.delete_objects` + `S3CloudInterface._delete_objects_batch`:
/// a batch with per-object errors (or a locked object) is logged and the
/// remaining batches are still attempted; any other error stops at once.
async fn s3_delete_objects(store: &Store, keys: &[String], batch_size: usize, check_locks: bool) -> Result<(), String> {
    let mut errors = false;
    'batches: for batch in keys.chunks(batch_size) {
        if check_locks {
            log::debug("Checking Object Lock status of objects");
            for key in batch {
                match store.object_lock(key).await {
                    Ok(None) => log::debug(&format!("Object {key} is not locked")),
                    Ok(Some(reason)) => {
                        // atomic: abort this batch on the first locked object
                        log::error(&format!("Cannot delete locked object {key}: {reason}"));
                        errors = true;
                        continue 'batches;
                    }
                    Err(CloudError::Network(m)) => return Err(m),
                    Err(e) => {
                        log::debug(&format!("Error checking Object Lock for {key}: {e}"));
                        errors = true;
                        continue 'batches;
                    }
                }
            }
        }
        let failures = store.delete_batch(batch).await.map_err(|e| e.to_string())?;
        if !failures.is_empty() {
            log_failures(&failures, false);
            errors = true;
        }
    }
    if errors {
        return Err("Error from cloud provider while deleting objects - please check the command output.".into());
    }
    Ok(())
}

impl Backend for S3Backend {
    fn server(&self) -> &str {
        self.catalog.server()
    }

    fn base_prefix(&self) -> &str {
        self.catalog.base_prefix()
    }

    async fn backups(&mut self) -> Result<(BTreeMap<String, BackupInfo>, Vec<String>), Fail> {
        let list = self.catalog.backups().await?.clone();
        Ok((list, self.catalog.unreadable_backups().to_vec()))
    }

    async fn backup_info(&mut self, id: &str) -> Result<Option<BackupInfo>, Fail> {
        Ok(self.catalog.backup_info(id).await?)
    }

    async fn keep_target(&mut self, id: &str, use_cache: bool) -> Result<Option<String>, Fail> {
        Ok(self.catalog.keep_target_with(id, use_cache).await?)
    }

    async fn backup_files(&mut self, info: &BackupInfo) -> Result<BackupFiles, Fail> {
        Ok(self.catalog.backup_files(info, true).await?)
    }

    async fn wal_prefixes(&mut self) -> Result<Vec<String>, Fail> {
        let entries = self.store().list(&format!("{}/", self.catalog.wal_prefix()), Some("/")).await?;
        Ok(entries.into_iter().map(|e| e.key).filter(|k| k.ends_with('/')).collect())
    }

    async fn wal_paths(&mut self) -> Result<BTreeMap<String, String>, String> {
        self.catalog.wal_paths().await.cloned().map_err(|e| e.to_string())
    }

    async fn delete_under_prefix(&mut self, prefix: &str) -> Result<(), Fail> {
        if prefix.is_empty() || prefix == "/" || !prefix.ends_with('/') {
            return Err(Fail::General(format!("Deleting all objects under prefix {prefix} is not allowed")));
        }
        let keys: Vec<String> = self.store().list(prefix, None).await?.into_iter().map(|e| e.key).collect();
        for batch in keys.chunks(MAX_DELETE_BATCH_SIZE) {
            let failures = self.store().delete_batch(batch).await?;
            if !failures.is_empty() {
                log_failures(&failures, true);
                return Err(Fail::General(String::new()));
            }
        }
        Ok(())
    }

    async fn delete_objects(&mut self, keys: &[String], check_locks: bool) -> Result<(), String> {
        s3_delete_objects(self.store(), keys, self.batch_size, check_locks).await
    }

    fn print(&mut self, line: &str) {
        use std::io::Write;
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{line}");
        let _ = out.flush();
    }
}

// ------------------------------------------------------------- in memory

/// A bucket's objects under `path` (`path/<server>/...`), for planning.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogSnapshot {
    /// The S3 URL path (may be empty).
    pub path: String,
    pub server: String,
    /// Object key -> content (only `backup.info` and annotations are read).
    pub objects: BTreeMap<String, Vec<u8>>,
}

/// [`Backend`] over a [`CatalogSnapshot`]; deletions remove objects.
pub struct MemoryBackend {
    pub snapshot: CatalogSnapshot,
    base: String,
    wals: String,
    pub batch_size: usize,
    pub printed: Vec<String>,
    /// Keys removed, in order.
    pub deleted: Vec<String>,
    /// Test hook: a delete request containing a key with this substring fails.
    pub fail_delete_containing: Option<String>,
    annotations: Option<HashSet<(String, String)>>,
}

impl MemoryBackend {
    pub fn new(snapshot: CatalogSnapshot) -> MemoryBackend {
        let base = join(&[&snapshot.path, &snapshot.server, "base"]);
        let wals = join(&[&snapshot.path, &snapshot.server, "wals"]);
        MemoryBackend {
            snapshot,
            base,
            wals,
            batch_size: MAX_DELETE_BATCH_SIZE,
            printed: vec![],
            deleted: vec![],
            fail_delete_containing: None,
            annotations: None,
        }
    }

    /// S3 `ListObjectsV2`: common prefixes then objects.
    fn list(&self, prefix: &str, delimiter: Option<char>) -> Vec<String> {
        let mut prefixes = BTreeSet::new();
        let mut keys = Vec::new();
        for k in self.snapshot.objects.keys().filter(|k| k.starts_with(prefix)) {
            let rest = &k[prefix.len()..];
            match delimiter.and_then(|d| rest.find(d)) {
                Some(i) => {
                    prefixes.insert(format!("{prefix}{}", &rest[..=i]));
                }
                None => keys.push(k.clone()),
            }
        }
        prefixes.into_iter().chain(keys).collect()
    }

    fn remove(&mut self, keys: &[String]) -> Result<(), String> {
        if let Some(m) = &self.fail_delete_containing {
            if keys.iter().any(|k| k.contains(m.as_str())) {
                return Err(format!("injected failure deleting {}", py_list(keys)));
            }
        }
        for k in keys {
            if self.snapshot.objects.remove(k).is_some() {
                self.deleted.push(k.clone());
            }
        }
        Ok(())
    }

    fn read_info(&self, id: &str) -> Result<Option<BackupInfo>, String> {
        let key = join(&[&self.base, id, "backup.info"]);
        let Some(bytes) = self.snapshot.objects.get(&key) else { return Ok(None) };
        let text = String::from_utf8(bytes.clone()).map_err(|e| e.to_string())?;
        BackupInfo::load(id, &text).map(Some).map_err(|e| e.to_string())
    }
}

impl Backend for MemoryBackend {
    fn server(&self) -> &str {
        &self.snapshot.server
    }

    fn base_prefix(&self) -> &str {
        &self.base
    }

    async fn backups(&mut self) -> Result<(BTreeMap<String, BackupInfo>, Vec<String>), Fail> {
        let mut list = BTreeMap::new();
        let mut unreadable = vec![];
        for dir in self.list(&format!("{}/", self.base), Some('/')) {
            if !dir.ends_with('/') {
                continue;
            }
            let id = dir.trim_end_matches('/').rsplit('/').next().unwrap_or("").to_string();
            match self.read_info(&id) {
                Ok(Some(info)) => {
                    list.insert(id, info);
                }
                Ok(None) => {}
                Err(e) => {
                    log::warning(&format!("Unable to open backup.info file for {id}: {e}"));
                    unreadable.push(id);
                }
            }
        }
        Ok((list, unreadable))
    }

    async fn backup_info(&mut self, id: &str) -> Result<Option<BackupInfo>, Fail> {
        self.read_info(id).map_err(Fail::General)
    }

    async fn keep_target(&mut self, id: &str, use_cache: bool) -> Result<Option<String>, Fail> {
        if use_cache {
            if self.annotations.is_none() {
                let keys = self.list(&format!("{}/", self.base), None);
                self.annotations = Some(catalog::annotation_cache_from_listing(&keys));
            }
            if !self.annotations.as_ref().unwrap().contains(&(id.to_string(), catalog::KEEP_ANNOTATION.to_string())) {
                return Ok(None);
            }
        }
        let key = join(&[&self.base, id, "annotations", catalog::KEEP_ANNOTATION]);
        match self.snapshot.objects.get(&key) {
            None => Ok(None),
            Some(b) => Ok(Some(catalog::annotation_first_line(&key, b)?)),
        }
    }

    async fn backup_files(&mut self, info: &BackupInfo) -> Result<BackupFiles, Fail> {
        let dir = join(&[&self.base, info.backup_id()]);
        let items = self.list(&format!("{dir}/"), Some('/'));
        Ok(catalog::backup_files_from_listing(info, &dir, &self.snapshot.server, &items, true)?)
    }

    async fn wal_prefixes(&mut self) -> Result<Vec<String>, Fail> {
        Ok(self.list(&format!("{}/", self.wals), Some('/')).into_iter().filter(|k| k.ends_with('/')).collect())
    }

    async fn wal_paths(&mut self) -> Result<BTreeMap<String, String>, String> {
        Ok(catalog::wal_paths_from_listing(&self.list(&format!("{}/", self.wals), None)))
    }

    async fn delete_under_prefix(&mut self, prefix: &str) -> Result<(), Fail> {
        if prefix.is_empty() || prefix == "/" || !prefix.ends_with('/') {
            return Err(Fail::General(format!("Deleting all objects under prefix {prefix} is not allowed")));
        }
        let keys = self.list(prefix, None);
        for batch in keys.chunks(MAX_DELETE_BATCH_SIZE) {
            self.remove(batch).map_err(Fail::General)?;
        }
        Ok(())
    }

    async fn delete_objects(&mut self, keys: &[String], _check_locks: bool) -> Result<(), String> {
        let mut errors = false;
        for batch in keys.chunks(self.batch_size) {
            if self.remove(batch).is_err() {
                errors = true;
            }
        }
        if errors {
            return Err("Error from cloud provider while deleting objects - please check the command output.".into());
        }
        Ok(())
    }

    fn print(&mut self, line: &str) {
        self.printed.push(line.to_string());
    }
}

/// Polls a future that never waits (the in-memory backend's).
fn ready<F: Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => unreachable!("the in-memory backend never waits"),
    }
}

/// What a run deletes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionPlan {
    /// Backups whose `backup.info` is deleted, in deletion order.
    pub backups: Vec<String>,
    /// WAL objects deleted (individually or under a prefix), sorted.
    pub wals: Vec<String>,
    /// How the run ended.
    pub outcome: Result<(), Fail>,
}

/// The deletions a run with `opts` makes on `snapshot` at time `now` (the
/// real algorithm, executed on a copy). Pure: no I/O, time injected.
pub fn plan_deletions<Tz: TimeZone>(snapshot: &CatalogSnapshot, opts: &Options, now: &DateTime<Tz>) -> DeletionPlan {
    let mut be = MemoryBackend::new(snapshot.clone());
    let opts = Options { dry_run: false, ..opts.clone() };
    let outcome = ready(run(&mut be, &opts, now));
    let base = format!("{}/", be.base);
    let wal_prefix = format!("{}/", be.wals);
    let backups = be
        .deleted
        .iter()
        .filter_map(|k| k.strip_prefix(&base)?.strip_suffix("/backup.info").map(str::to_string))
        .collect();
    let mut wals: Vec<String> = be.deleted.iter().filter(|k| k.starts_with(&wal_prefix)).cloned().collect();
    wals.sort();
    DeletionPlan { backups, wals, outcome }
}

/// The `--dry-run` stdout lines of a run with `opts` on `snapshot` at `now`.
pub fn dry_run_output<Tz: TimeZone>(
    snapshot: &CatalogSnapshot,
    opts: &Options,
    now: &DateTime<Tz>,
) -> (Vec<String>, Result<(), Fail>) {
    let mut be = MemoryBackend::new(snapshot.clone());
    let opts = Options { dry_run: true, ..opts.clone() };
    let outcome = ready(run(&mut be, &opts, now));
    (be.printed, outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::FixedOffset;

    const BASE: &str = "p/srv/base";
    const WALS: &str = "p/srv/wals";

    fn now() -> DateTime<FixedOffset> {
        DateTime::parse_from_rfc3339("2026-12-18T12:00:00+00:00").unwrap()
    }

    fn wal(tli: u32, log: u32, seg: u32) -> String {
        xlog::encode_segment_name(tli, log, seg)
    }

    #[derive(Default)]
    struct Cat {
        objects: BTreeMap<String, Vec<u8>>,
    }

    impl Cat {
        /// A backup on `tli` whose begin/end WAL are in log `log`, ending `day` of 2026-12.
        fn backup(mut self, day: u32, status: &str, tli: u32, log: u32) -> Self {
            let id = format!("202612{day:02}T000000");
            let mut b = BackupInfo::new(&id);
            b.set_raw("status", Some(status.into()));
            b.set_raw("timeline", Some(tli.to_string()));
            b.set_raw("end_time", Some(format!("2026-12-{day:02} 00:30:00+00:00")));
            b.set_raw("begin_wal", Some(wal(tli, log, 0x10)));
            b.set_raw("end_wal", Some(wal(tli, log, 0x11)));
            self.objects.insert(format!("{BASE}/{id}/backup.info"), b.save().into_bytes());
            for f in ["data.tar.gz", "data_0002.tar.gz", "data_0001.tar.gz", "16400.tar"] {
                self.objects.insert(format!("{BASE}/{id}/{f}"), b"x".to_vec());
            }
            self
        }
        fn keep(mut self, day: u32, target: &str) -> Self {
            self.objects.insert(format!("{BASE}/202612{day:02}T000000/annotations/keep"), target.as_bytes().to_vec());
            self
        }
        /// Segments 0x0F..=0x12 of every `log` on `tli`, some compressed, plus a `.backup` file.
        fn wals(mut self, tli: u32, logs: std::ops::RangeInclusive<u32>) -> Self {
            for log in logs {
                for seg in 0x0F..=0x12 {
                    let ext = if seg % 2 == 0 { ".gz" } else { "" };
                    self.objects
                        .insert(format!("{WALS}/{tli:08X}{log:08X}/{}{ext}", wal(tli, log, seg)), b"w".to_vec());
                }
                self.objects.insert(
                    format!("{WALS}/{tli:08X}{log:08X}/{}.00000028.backup", wal(tli, log, 0x10)),
                    b"w".to_vec(),
                );
            }
            self
        }
        fn object(mut self, key: &str) -> Self {
            self.objects.insert(key.to_string(), b"w".to_vec());
            self
        }
        fn snap(self) -> CatalogSnapshot {
            CatalogSnapshot { path: "p".into(), server: "srv".into(), objects: self.objects }
        }
    }

    fn policy(p: &str, min: u128) -> Options {
        Options {
            request: Request::RetentionPolicy(p.into()),
            minimum_redundancy: min,
            dry_run: false,
            check_object_lock: false,
        }
    }

    fn by_id(id: &str) -> Options {
        Options {
            request: Request::BackupId(id.into()),
            minimum_redundancy: 0,
            dry_run: false,
            check_object_lock: false,
        }
    }

    fn wal_names(plan: &DeletionPlan) -> Vec<String> {
        plan.wals.iter().map(|k| k.rsplit('/').next().unwrap().to_string()).collect()
    }

    #[test]
    fn files_order_like_python() {
        let snap = Cat::default().backup(1, STATUS_DONE, 1, 1).snap();
        let mut be = MemoryBackend::new(snap);
        let info = ready(be.backup_info("20261201T000000")).unwrap().unwrap();
        let mut info2 = info.clone();
        info2.set_raw("tablespaces", Some("[('t', 16400, '/x'), ('u', 900, '/y')]".into()));
        be.snapshot.objects.insert(format!("{BASE}/20261201T000000/900_0001.tar"), vec![]);
        be.snapshot.objects.insert(format!("{BASE}/20261201T000000/900.tar"), vec![]);
        let files = files_for_backup(&ready(be.backup_files(&info2)).unwrap());
        let names: Vec<&str> = files.iter().map(|k| k.rsplit('/').next().unwrap()).collect();
        assert_eq!(
            names,
            ["data.tar.gz", "data_0001.tar.gz", "data_0002.tar.gz", "900.tar", "900_0001.tar", "16400.tar"]
        );
    }

    #[test]
    fn window_deletes_oldest_and_its_wals() {
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .backup(3, STATUS_DONE, 1, 3)
            .backup(5, "FAILED", 1, 5)
            .backup(15, STATUS_DONE, 1, 7)
            .wals(1, 0..=8)
            .object(&format!("{WALS}/00000002.history"))
            .object(&format!("{WALS}/00000001.history"))
            .snap();
        let plan = plan_deletions(&snap, &policy("RECOVERY WINDOW OF 7 DAYS", 0), &now());
        assert_eq!(plan.outcome, Ok(()));
        // 12-15 is the newest one outside the window... no: 12-15 is inside, 12-03 is the first outside
        assert_eq!(plan.backups, ["20261201T000000"]);
        // prefix 0 is deleted whole; log 1 up to (excluded) the next backup's begin_wal 3/10
        let names = wal_names(&plan);
        assert!(names.contains(&format!("{}.gz", wal(1, 0, 0x10))));
        assert!(names.contains(&format!("{}.gz", wal(1, 2, 0x12))));
        assert!(names.contains(&wal(1, 3, 0x0F)));
        assert!(!names.iter().any(|n| n.starts_with(&wal(1, 3, 0x10))), "{names:?}");
        assert!(!names.iter().any(|n| n.contains("history")));
        // the deleted backup's objects, backup.info last
        let mut be = MemoryBackend::new(snap.clone());
        ready(run(&mut be, &policy("RECOVERY WINDOW OF 7 DAYS", 0), &now())).unwrap();
        let first_wal = be.deleted.iter().position(|k| k.starts_with(WALS)).unwrap();
        assert!(be.deleted[first_wal - 1].ends_with("20261201T000000/backup.info"));
        assert!(be.deleted[..first_wal - 1].iter().all(|k| k.starts_with(&format!("{BASE}/20261201T000000/"))));

        let (out, res) = dry_run_output(&snap, &policy("RECOVERY WINDOW OF 7 DAYS", 0), &now());
        assert_eq!(res, Ok(()));
        assert_eq!(out[0], format!(
            "Skipping deletion of objects ['{BASE}/20261201T000000/data.tar.gz', '{BASE}/20261201T000000/data_0001.tar.gz', \
             '{BASE}/20261201T000000/data_0002.tar.gz', '{BASE}/20261201T000000/backup.info'] due to --dry-run option"
        ));
        assert_eq!(
            out[1],
            format!("Skipping deletion of all objects under prefix {WALS}/0000000100000000/ due to --dry-run option")
        );
        assert!(
            out[2].starts_with("Skipping deletion of all objects under prefix") && out[2].contains("0000000100000001/")
        );
        assert!(
            out[3].starts_with("Skipping deletion of all objects under prefix") && out[3].contains("0000000100000002/")
        );
        assert_eq!(
            out[4],
            format!(
                "Skipping deletion of objects ['{WALS}/0000000100000003/{}'] due to --dry-run option",
                wal(1, 3, 0x0F)
            )
        );
        assert_eq!(out.len(), 5);
    }

    #[test]
    fn other_timelines_and_standalone_ranges_are_kept() {
        // oldest is keep:standalone; deleting the next one keeps its WAL range
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .keep(1, "standalone")
            .backup(2, STATUS_DONE, 1, 3)
            .backup(16, STATUS_DONE, 2, 5)
            .backup(17, STATUS_DONE, 2, 6)
            .wals(1, 0..=5)
            .wals(2, 4..=6)
            .snap();
        let plan = plan_deletions(&snap, &policy("REDUNDANCY 2", 0), &now());
        assert_eq!(plan.outcome, Ok(()));
        assert_eq!(plan.backups, ["20261202T000000"]);
        let names = wal_names(&plan);
        // remove_until (the next backup) is on tli 2: timeline 1 is protected
        // (the deleted and the standalone backups use it), tli 2 WALs before
        // its begin_wal 2/5/10 go
        assert_eq!(names.len(), 6, "{names:?}");
        assert!(names.iter().all(|n| n.starts_with("00000002") && n.as_str() < wal(2, 5, 0x10).as_str()), "{names:?}");

        // same on one timeline: the standalone range 1/10..1/11 is protected
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .keep(1, "standalone")
            .backup(2, STATUS_DONE, 1, 3)
            .backup(16, STATUS_DONE, 1, 5)
            .backup(17, STATUS_DONE, 1, 6)
            .wals(1, 0..=6)
            .snap();
        let plan = plan_deletions(&snap, &policy("REDUNDANCY 2", 0), &now());
        assert_eq!(plan.backups, ["20261202T000000"]);
        let names = wal_names(&plan);
        assert!(names.contains(&wal(1, 0, 0x0F)), "prefix 0 deleted");
        assert!(names.contains(&format!("{}.gz", wal(1, 1, 0x12))));
        assert!(names.contains(&wal(1, 1, 0x0F)));
        // inside the standalone range (begin 1/10, end 1/11), including the .backup file
        assert!(!names.contains(&format!("{}.gz", wal(1, 1, 0x10))));
        assert!(!names.contains(&wal(1, 1, 0x11)));
        assert!(!names.contains(&format!("{}.00000028.backup", wal(1, 1, 0x10))));
        assert!(names.contains(&format!("{}.gz", wal(1, 4, 0x12))));
        assert!(!names.iter().any(|n| n.starts_with(&wal(1, 5, 0x10))));

        // by id the standalone previous backup stops the cleanup entirely
        let plan = plan_deletions(&snap, &by_id("20261202T000000"), &now());
        assert_eq!(plan.backups, ["20261202T000000"]);
        assert!(plan.wals.is_empty());
    }

    #[test]
    fn keep_full_previous_stops_wal_cleanup() {
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .keep(1, "full")
            .backup(2, STATUS_DONE, 1, 3)
            .backup(17, STATUS_DONE, 1, 6)
            .wals(1, 0..=6)
            .snap();
        let plan = plan_deletions(&snap, &policy("REDUNDANCY 1", 0), &now());
        assert_eq!(plan.backups, ["20261202T000000"]);
        assert!(plan.wals.is_empty());
    }

    #[test]
    fn by_id_refusals() {
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .keep(1, "full")
            .backup(2, STATUS_DONE, 1, 3)
            .backup(3, STATUS_STARTED, 1, 4)
            .wals(1, 0..=4)
            .snap();
        assert_eq!(plan_deletions(&snap, &by_id("20261201T000000"), &now()).outcome, Err(Fail::Exit(1)));
        let mut o = by_id("20261202T000000");
        o.minimum_redundancy = 2;
        let p = plan_deletions(&snap, &o, &now());
        assert_eq!(p.outcome, Err(Fail::Exit(1)));
        assert!(p.backups.is_empty());
        o.minimum_redundancy = 1;
        assert_eq!(plan_deletions(&snap, &o, &now()).backups, ["20261202T000000"]);
        // an id without backup.info: warning only
        let p = plan_deletions(&snap, &by_id("20200101T000000"), &now());
        assert_eq!(p.outcome, Ok(()));
        assert!(p.backups.is_empty() && p.wals.is_empty());
        assert!(matches!(plan_deletions(&snap, &by_id("nope"), &now()).outcome, Err(Fail::General(_))));
        assert_eq!(plan_deletions(&snap, &policy("bogus", 0), &now()).outcome, Err(Fail::Exit(3)));
        // unreadable backup.info: nothing is deleted
        let mut snap2 = snap.clone();
        snap2.objects.insert(format!("{BASE}/20261210T000000/backup.info"), b"garbage".to_vec());
        let p = plan_deletions(&snap2, &policy("REDUNDANCY 1", 0), &now());
        assert_eq!(p.outcome, Err(Fail::Exit(1)));
        assert!(p.backups.is_empty());
    }

    #[test]
    fn failed_file_delete_keeps_backup_info() {
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .backup(2, STATUS_DONE, 1, 3)
            .backup(17, STATUS_DONE, 1, 6)
            .wals(1, 0..=6)
            .snap();
        let mut be = MemoryBackend::new(snap.clone());
        be.batch_size = 1;
        be.fail_delete_containing = Some("20261202T000000/data_0001".into());
        let res = ready(run(&mut be, &policy("REDUNDANCY 1", 0), &now()));
        assert_eq!(res, Err(Fail::Exit(1)));
        // the first backup is gone with its WALs, the second keeps backup.info and the failed part
        assert!(!be.snapshot.objects.contains_key(&format!("{BASE}/20261201T000000/backup.info")));
        assert!(be.snapshot.objects.contains_key(&format!("{BASE}/20261202T000000/backup.info")));
        assert!(be.snapshot.objects.contains_key(&format!("{BASE}/20261202T000000/data_0001.tar.gz")));
        // other batches are still attempted
        assert!(!be.snapshot.objects.contains_key(&format!("{BASE}/20261202T000000/data_0002.tar.gz")));
        // no WAL of the second backup's range was touched
        assert!(be.snapshot.objects.keys().any(|k| k.contains(&wal(1, 4, 0x10))));
        assert!(!be.snapshot.objects.keys().any(|k| k.contains(&wal(1, 3, 0x0F))));
    }

    #[test]
    fn failed_wal_delete_is_not_fatal() {
        let snap = Cat::default()
            .backup(1, STATUS_DONE, 1, 1)
            .backup(2, STATUS_DONE, 1, 3)
            .backup(17, STATUS_DONE, 1, 6)
            .wals(1, 1..=6)
            .snap();
        let mut be = MemoryBackend::new(snap.clone());
        // 3/0F is deleted on its own (log 1 and 2 go by prefix)
        be.fail_delete_containing = Some(wal(1, 3, 0x0F));
        let res = ready(run(&mut be, &policy("REDUNDANCY 2", 0), &now()));
        assert_eq!(res, Ok(()));
        assert!(!be.snapshot.objects.contains_key(&format!("{BASE}/20261201T000000/backup.info")));
        assert!(be.snapshot.objects.keys().any(|k| k.contains(&wal(1, 3, 0x0F))));
        assert!(!be.snapshot.objects.keys().any(|k| k.contains(&wal(1, 2, 0x10))));
        // with two obsolete backups the next deletion removes prefix 3 whole, failing: exit 4
        let mut be = MemoryBackend::new(snap);
        be.fail_delete_containing = Some(wal(1, 3, 0x0F));
        let res = ready(run(&mut be, &policy("REDUNDANCY 1", 0), &now()));
        assert!(matches!(res, Err(Fail::General(_))), "{res:?}");
        // the second backup was already deleted before its WAL cleanup failed
        assert!(!be.snapshot.objects.contains_key(&format!("{BASE}/20261202T000000/backup.info")));
    }

    #[test]
    fn missing_begin_wal_on_deleted_failed_backup_is_an_error() {
        let mut snap = Cat::default().backup(1, "FAILED", 1, 1).wals(1, 0..=2).snap();
        let key = format!("{BASE}/20261201T000000/backup.info");
        let mut info = BackupInfo::load("20261201T000000", std::str::from_utf8(&snap.objects[&key]).unwrap()).unwrap();
        info.set_raw("begin_wal", None);
        snap.objects.insert(key, info.save().into_bytes());
        let p = plan_deletions(&snap, &by_id("20261201T000000"), &now());
        assert!(matches!(p.outcome, Err(Fail::General(_))), "{:?}", p.outcome);
        assert_eq!(p.backups, ["20261201T000000"]);
        assert!(p.wals.is_empty());
    }
}
