//! `barman-cloud-backup` flow: port of `cloud.py::CloudBackup.coordinate_backup`,
//! `CloudBackupUploader` and `backup_executor.py::ConcurrentBackupStrategy`.
//!
//! Tar + compression run on a blocking thread ([`UploadController`]); the
//! multipart uploads run on tokio ([`consume`]); the backup session gets a
//! heartbeat query every `keepalive_interval` seconds during the copy.
//! Whatever fails after the backup was registered (pg_backup_start, either
//! side of the copy, pg_backup_stop, completing the uploads) aborts the open
//! multipart upload, marks the backup FAILED with
//! `failure <action> (<first line>)`, uploads backup.info and exits 1.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use chrono::{DateTime, FixedOffset, Local};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::backup_info::{parse_time, BackupInfo, Tablespace, STATUS_DONE, STATUS_FAILED, STATUS_STARTED};
use crate::catalog::join;
use crate::cloud_args::CloudArgs;
use crate::compression::Compression;
use crate::exclude::{pgdata_excludes, tablespace_filters};
use crate::log;
use crate::pg::{parse_dsn, PgConn, StartInfo, StopInfo};
use crate::pyliteral::PyValue;
use crate::s3::Store;
use crate::upload::{consume, sizes, statistics, Msg, UploadController, UploadError, Uploaded, CHANNEL_DEPTH};
use crate::xlog::location_to_xlogfile_name_offset;

/// Options of `barman-cloud-backup` (the arguments of `CloudBackupUploader`).
#[derive(Debug, Clone)]
pub struct BackupConfig {
    pub cloud: CloudArgs,
    pub conninfo: String,
    pub immediate_checkpoint: bool,
    pub jobs: usize,
    pub compression: Compression,
    pub name: Option<String>,
    pub max_archive_size: u64,
    pub min_chunk_size: Option<u64>,
    pub keepalive_interval: u64,
}

/// How a backup ended without success.
#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    /// `Cannot connect to postgres: ...` (`OperationErrorExit`, exit 1).
    #[error("{0}")]
    Connect(String),
    /// The backup failed after it was registered: already logged as
    /// `Backup failed ...`, backup.info marked FAILED (`SystemExit(1)`).
    #[error("{0}")]
    Failed(String),
    /// Any other exception (`Barman cloud backup exception: ...`, exit 4).
    #[error("{0}")]
    General(String),
}

impl BackupError {
    pub fn exit_code(&self) -> i32 {
        match self {
            BackupError::Connect(_) | BackupError::Failed(_) => 1,
            BackupError::General(_) => 4,
        }
    }
}

/// A failure inside `coordinate_backup` (`str(exc)`).
#[derive(Debug)]
struct Fail(String);

impl<E: std::fmt::Display> From<E> for Fail {
    fn from(e: E) -> Self {
        Fail(e.to_string())
    }
}

type FResult<T> = std::result::Result<T, Fail>;

const LOST: &str = "Connection to the Postgres server was lost during the backup.";
const APPLICATION_NAME: &str = "barman_cloud_backup";
/// `CloudBackupUploader.backup()` hard-codes the backup_info server name.
const INFO_SERVER_NAME: &str = "cloud";

fn now_tz() -> DateTime<FixedOffset> {
    Local::now().fixed_offset()
}

/// `datetime.now()` (naive local) as Python prints it in log lines.
fn py_now_str(t: DateTime<FixedOffset>) -> String {
    t.naive_local().format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

/// `utils.human_readable_timedelta`.
fn human_readable_timedelta(d: Duration) -> String {
    if d < Duration::from_secs(1) {
        return "less than one second".into();
    }
    let total = d.as_secs();
    let secs = total % 86400;
    let map = [("day", total / 86400), ("hour", secs / 3600), ("minute", (secs / 60) % 60), ("second", secs % 60)];
    map.iter()
        .filter(|(_, v)| *v > 0)
        .map(|(k, v)| format!("{v} {k}{}", if *v > 1 { "s" } else { "" }))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The running copy: uploader task, its cancel switch and the blocking
/// tar/compress side (running, or parked between the two copy phases).
struct Copy {
    consumer: Option<JoinHandle<Result<Vec<Uploaded>, UploadError>>>,
    cancel: watch::Sender<bool>,
    producer: Option<JoinHandle<(UploadController, std::io::Result<()>)>>,
    controller: Option<UploadController>,
}

impl Copy {
    /// Stops everything after a failure; the open multipart upload is
    /// aborted by the uploader.
    async fn shutdown(mut self) {
        let _ = self.cancel.send(true);
        if let Some(p) = self.producer.take() {
            if let Ok((c, _)) = p.await {
                let _ = tokio::task::spawn_blocking(move || c.abandon()).await;
            }
        }
        if let Some(c) = self.controller.take() {
            let _ = tokio::task::spawn_blocking(move || c.abandon()).await;
        }
        if let Some(c) = self.consumer.take() {
            let _ = c.await;
        }
    }

    /// Error of the uploader if it failed (the root cause when the producer
    /// only saw the channel close), waiting for it after cancelling.
    async fn uploader_error(&mut self) -> Option<String> {
        let _ = self.cancel.send(true);
        match self.consumer.take()?.await {
            Ok(Err(UploadError::ProducerGone | UploadError::Cancelled)) | Ok(Ok(_)) => None,
            Ok(Err(e)) => Some(e.to_string()),
            Err(e) => Some(format!("upload task failed: {e}")),
        }
    }
}

struct Ctx {
    cfg: BackupConfig,
    store: Store,
    pg: PgConn,
    info: BackupInfo,
    part_size: usize,
    max_archive_size: u64,
    controller_start: SystemTime,
    /// `CloudBackup.copy_start_time`.
    copy_start: DateTime<FixedOffset>,
    copy: Option<Copy>,
}

/// `barman-cloud-backup` without `--test`: returns the backup id.
pub async fn run_backup(cfg: BackupConfig) -> Result<String, BackupError> {
    let store = Store::new(&cfg.cloud, cfg.jobs).await.map_err(|e| BackupError::General(e.to_string()))?;

    // PostgreSQL.__init__ rejects what parse_dsn cannot split.
    if parse_dsn(&cfg.conninfo).is_none() {
        return Err(BackupError::General(format!(
            "Cannot connect to postgres: \"{}\" is not a valid connection string",
            cfg.conninfo
        )));
    }
    let pg = PgConn::connect(&cfg.conninfo, APPLICATION_NAME)
        .await
        .map_err(|e| BackupError::Connect(e.0))?;

    // CloudBackupUploader.backup()
    let backup_id = Local::now().format("%Y%m%dT%H%M%S").to_string();
    let mut info = BackupInfo::new(&backup_id);
    let set_err = |e: crate::backup_info::Error| BackupError::General(e.to_string());
    info.set("server_name", INFO_SERVER_NAME).map_err(set_err)?;
    info.set("systemid", pg.get_systemid().await).map_err(set_err)?;
    let controller_start = SystemTime::now();
    let (max_archive_size, part_size) = sizes(cfg.max_archive_size, cfg.min_chunk_size);

    if !pg.is_minimal_postgres_version() {
        return Err(BackupError::General(format!(
            "unsupported PostgresSQL version {}. Expecting {} or above.",
            pg.server_major_version().await.unwrap_or_else(|| "None".into()),
            pg.minimal_txt_version()
        )));
    }

    let mut ctx = Ctx {
        cfg,
        store,
        pg,
        info,
        part_size,
        max_archive_size,
        controller_start,
        copy_start: now_tz(),
        copy: None,
    };
    ctx.coordinate_backup().await?;
    Ok(backup_id)
}

impl Ctx {
    fn backup_id(&self) -> String {
        self.info.backup_id().to_string()
    }

    fn key_prefix(&self) -> String {
        join(&[&self.store.target.prefix, &self.cfg.cloud.server_name, "base", &self.backup_id()])
    }

    async fn upload_backup_info(&self) -> FResult<()> {
        let key = join(&[&self.key_prefix(), "backup.info"]);
        log::info(&format!("Uploading '{key}'"));
        self.store.put(&key, Bytes::from(self.info.save()), None).await?;
        Ok(())
    }

    fn set(&mut self, name: &str, v: impl Into<crate::backup_info::SetValue>) -> FResult<()> {
        self.info.set(name, v).map_err(|e| Fail(e.to_string()))
    }

    /// `handle_backup_errors(action, exc)`.
    fn handle_backup_errors(&mut self, action: &str, msg: &str) {
        let first = msg.trim().lines().next().map(str::to_string).unwrap_or_else(|| "Exception".into());
        let _ = self.info.set("status", STATUS_FAILED);
        let _ = self.info.set("error", format!("failure {action} ({first})"));
        log::error(&format!("Backup failed {action} ({first})"));
    }

    async fn coordinate_backup(&mut self) -> Result<(), BackupError> {
        self.copy_start = now_tz();
        let res = tokio::select! {
            r = self.coordinate_inner() => r,
            _ = tokio::signal::ctrl_c() => Err(Fail("KeyboardInterrupt".into())),
        };
        let mut failed = None;
        if let Err(Fail(msg)) = res {
            if let Some(c) = self.copy.take() {
                c.shutdown().await;
            }
            self.handle_backup_errors("uploading data", &msg);
            failed = Some(msg);
        }
        // finally:
        if let Some(n) = self.cfg.name.clone() {
            let _ = self.info.set("backup_name", n);
        }
        if let Err(Fail(msg)) = self.upload_backup_info().await {
            self.handle_backup_errors("uploading backup.info file", &msg);
            return Err(BackupError::Failed(msg));
        }
        if let Some(msg) = failed {
            return Err(BackupError::Failed(msg));
        }
        self.log_end_of_backup();
        Ok(())
    }

    async fn coordinate_inner(&mut self) -> FResult<()> {
        self.start_backup().await?;

        // Keepalive context: STARTED backup.info, then the copy.
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let (lost_tx, lost_rx) = oneshot::channel::<()>();
        let keepalive = (self.cfg.keepalive_interval > 0).then(|| {
            tokio::spawn(keepalive(self.pg.heartbeat_handle(), self.cfg.keepalive_interval, stop_rx, lost_tx))
        });
        let r = {
            let work = async {
                self.set("status", STATUS_STARTED)?;
                self.upload_backup_info().await?;
                self.take_backup().await
            };
            tokio::pin!(work);
            tokio::select! {
                r = &mut work => r,
                Ok(()) = lost_rx => Err(Fail(LOST.into())),
            }
        };
        let _ = stop_tx.send(());
        if let Some(k) = keepalive {
            let _ = k.await;
        }
        r?;

        self.stop_backup().await?;
        // _create_restore_point
        self.pg.create_restore_point(&format!("barman_{}", self.backup_id())).await;
        let uploads = self.finish_copy().await?;
        let copy_end = SystemTime::now();
        let stats = statistics(self.controller_start, copy_end, self.cfg.jobs, &uploads);
        self.set("copy_stats", stats)?;
        self.set("status", STATUS_DONE)?;
        Ok(())
    }

    /// `ConcurrentBackupStrategy.start_backup` (`_pg_get_metadata` +
    /// `_concurrent_start_backup`).
    async fn start_backup(&mut self) -> FResult<()> {
        log::info(&format!("Starting backup '{}'", self.backup_id()));
        let pg = &self.pg;
        let pgdata = pg.get_setting("data_directory").await;
        let version = pg.server_version;
        let seg = pg.xlog_segment_size().await?;
        let cf = pg.get_configuration_files().await;
        let tablespaces = pg.get_tablespaces().await;
        let data_checksums = pg.get_setting("data_checksums").await;
        let summarize_wal = if version >= 170000 { pg.get_setting("summarize_wal").await } else { None };
        let cluster_size = pg.current_size().await;

        self.set("pgdata", pgdata)?;
        self.set("version", version)?;
        self.set("xlog_segment_size", seg as i64)?;
        for (k, v) in cf.files {
            self.set(&k, v)?;
        }
        if !cf.included_files.is_empty() {
            self.set("included_files", PyValue::List(cf.included_files.into_iter().map(PyValue::Str).collect()))?;
        }
        if let Some(ts) = tablespaces.filter(|t| !t.is_empty()) {
            for t in &ts {
                log::info(&format!("\t{}, {}, {}", t.oid, t.name, t.location));
            }
            self.set("tablespaces", ts)?;
        }
        self.set("data_checksums", data_checksums)?;
        self.set("summarize_wal", summarize_wal)?;
        match cluster_size {
            Some(s) => self.info.set_raw("cluster_size", Some(s)),
            None => self.set("cluster_size", None::<String>)?,
        }

        let label = format!("Barman backup {INFO_SERVER_NAME} {}", self.backup_id());
        if !self.pg.is_minimal_postgres_version() {
            log::error("Postgres version not supported");
            return Err(Fail("Postgres version not supported".into()));
        }
        let start = self.pg.start_concurrent_backup(&label, self.cfg.immediate_checkpoint).await?;
        self.set_start_location(&start, seg)
    }

    /// `_backup_info_from_start_location`.
    fn set_start_location(&mut self, s: &StartInfo, seg: u64) -> FResult<()> {
        self.set("status", STATUS_STARTED)?;
        self.set("begin_time", parse_time("begin_time", &s.timestamp)?)?;
        self.set("begin_xlog", s.location.as_str())?;
        let tli = s.timeline.ok_or_else(|| Fail("pg_backup_start returned no timeline".into()))?;
        self.set("timeline", tli)?;
        let (name, off) = location_to_xlogfile_name_offset(&s.location, tli as u32, seg)?;
        self.set("begin_wal", name)?;
        self.set("begin_offset", off as i64)?;
        Ok(())
    }

    /// `ConcurrentBackupStrategy.stop_backup`.
    async fn stop_backup(&mut self) -> FResult<()> {
        log::info(&format!("Stopping backup '{}'", self.backup_id()));
        let stop: StopInfo = self.pg.stop_concurrent_backup().await?;
        self.set("backup_label", PyValue::Str(stop.backup_label.clone()))?;
        let seg = self.info.xlog_segment_size()?.unwrap_or(16 << 20) as u64;
        let tli = match stop.timeline {
            Some(t) => t,
            None => self.info.timeline()?.ok_or_else(|| Fail("no timeline".into()))?,
        };
        let (name, off) = location_to_xlogfile_name_offset(&stop.location, tli as u32, seg)?;
        self.set("end_time", parse_time("end_time", &stop.timestamp)?)?;
        self.set("end_xlog", stop.location.as_str())?;
        self.set("end_wal", name)?;
        self.set("end_offset", off as i64)?;
        // switch_wal: PostgresIsInRecovery is ignored, missing privileges fail.
        self.pg.switch_wal().await?;
        Ok(())
    }

    /// `CloudBackupUploader._take_backup` (`_backup_data_files` +
    /// `_backup_config_files`) on the blocking side, with the uploader
    /// running alongside.
    async fn take_backup(&mut self) -> FResult<()> {
        let (tx, rx) = mpsc::channel::<Msg>(CHANNEL_DEPTH);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let consumer = tokio::spawn(consume(self.store.clone(), self.part_size, rx, cancel_rx));
        let mut ctl = UploadController::new(tx, &self.key_prefix(), self.cfg.compression, self.max_archive_size);

        let plan = CopyPlan {
            pgdata: self.info.pgdata().map(PathBuf::from).ok_or_else(|| Fail("unknown data directory".into()))?,
            tablespaces: self.info.tablespaces()?.unwrap_or_default(),
            server_major_version: self.pg.server_major_version().await.unwrap_or_else(|| "None".into()),
            config_files: ["config_file", "hba_file", "ident_file"]
                .iter()
                .filter_map(|k| self.info.raw(k).filter(|v| !v.is_empty()).map(|v| (k.to_string(), v)))
                .collect(),
            included_files: match self.info.literal("included_files")? {
                Some(PyValue::List(v)) => v
                    .into_iter()
                    .filter_map(|x| if let PyValue::Str(s) = x { Some(s) } else { None })
                    .collect(),
                _ => vec![],
            },
        };
        let producer = tokio::task::spawn_blocking(move || {
            let r = plan.run(&mut ctl);
            (ctl, r)
        });
        self.copy = Some(Copy { consumer: Some(consumer), cancel: cancel_tx, producer: Some(producer), controller: None });
        let copy = self.copy.as_mut().unwrap();
        let res = copy.producer.as_mut().unwrap().await;
        copy.producer = None;
        match res {
            Ok((ctl, Ok(()))) => {
                copy.controller = Some(ctl);
                Ok(())
            }
            Ok((ctl, Err(e))) => {
                copy.controller = Some(ctl);
                let _ = copy.cancel.send(true);
                // The uploader's error is the root cause when it went first.
                let up = copy.uploader_error().await;
                Err(Fail(up.unwrap_or_else(|| e.to_string())))
            }
            Err(e) => Err(Fail(format!("backup copy thread failed: {e}"))),
        }
    }

    /// `_upload_backup_label` + `_finalise_copy`: append backup_label to the
    /// data archive, close it and wait for every upload to complete.
    async fn finish_copy(&mut self) -> FResult<Vec<Uploaded>> {
        let label = self.info.backup_label()?;
        let pgdata = self.info.pgdata().map(PathBuf::from);
        let copy = self.copy.as_mut().ok_or_else(|| Fail("no copy in progress".into()))?;
        let mut ctl = copy.controller.take().ok_or_else(|| Fail("no copy in progress".into()))?;
        let res = tokio::task::spawn_blocking(move || {
            let r = (|| -> std::io::Result<()> {
                if let (Some(label), Some(pgdata)) = (label.filter(|l| !l.is_empty()), pgdata) {
                    use std::os::unix::fs::MetadataExt;
                    // owner of PGDATA (the original stores uid 0 by mistake)
                    let st = std::fs::metadata(&pgdata)?;
                    ctl.add_bytes("backup_label", label.as_bytes(), "data", "backup_label", st.uid(), st.gid())?;
                }
                Ok(())
            })();
            match r {
                Ok(()) => (None, ctl.close()),
                Err(e) => (Some(ctl), Err(e)),
            }
        })
        .await;
        match res {
            Ok((_, Ok(()))) => {}
            Ok((ctl, Err(e))) => {
                copy.controller = ctl;
                let up = copy.uploader_error().await;
                return Err(Fail(up.unwrap_or_else(|| e.to_string())));
            }
            Err(e) => return Err(Fail(format!("backup copy thread failed: {e}"))),
        }
        let consumer = copy.consumer.take().ok_or_else(|| Fail("no uploader".into()))?;
        let uploads = match consumer.await {
            Ok(Ok(u)) => u,
            Ok(Err(e)) => return Err(Fail(e.to_string())),
            Err(e) => return Err(Fail(format!("upload task failed: {e}"))),
        };
        self.copy = None;
        if uploads.is_empty() {
            return Err(Fail("no archive was uploaded".into()));
        }
        Ok(uploads)
    }

    /// `_log_end_of_backup`.
    fn log_end_of_backup(&self) {
        log::info(&format!(
            "Backup end at LSN: {} ({}, {:08X})",
            self.info.end_xlog().unwrap_or("None"),
            self.info.end_wal().unwrap_or("None"),
            self.info.end_offset().ok().flatten().unwrap_or(0)
        ));
        let elapsed = (now_tz() - self.copy_start).to_std().unwrap_or_default();
        log::info(&format!(
            "Backup completed (start time: {}, elapsed time: {})",
            py_now_str(self.copy_start),
            human_readable_timedelta(elapsed)
        ));
    }
}

/// `PostgresKeepAlive(raise_exception=True)`: a heartbeat right away, then
/// every `interval` seconds; a failed heartbeat reports the connection lost.
async fn keepalive(hb: crate::pg::Heartbeat, interval: u64, mut stop: oneshot::Receiver<()>, lost: oneshot::Sender<()>) {
    loop {
        if hb.send().await.is_err() {
            let _ = lost.send(());
            return;
        }
        tokio::select! {
            _ = &mut stop => return,
            _ = tokio::time::sleep(Duration::from_secs(interval)) => {}
        }
    }
}

/// What the blocking side copies (`_backup_data_files`, `_backup_config_files`).
struct CopyPlan {
    pgdata: PathBuf,
    tablespaces: Vec<Tablespace>,
    server_major_version: String,
    config_files: Vec<(String, String)>,
    included_files: Vec<String>,
}

impl CopyPlan {
    fn run(&self, ctl: &mut UploadController) -> std::io::Result<()> {
        let pgdata_str = self.pgdata.to_string_lossy().into_owned();
        let mut pgdata_exclude = pgdata_excludes();
        for ts in &self.tablespaces {
            if ts.location.starts_with(&format!("{pgdata_str}/")) {
                pgdata_exclude.push(ts.location[pgdata_str.len()..].to_string());
            }
            pgdata_exclude.push(format!("/pg_tblspc/{}", ts.oid));
            let (include, exclude) = tablespace_filters(&self.server_major_version, None);
            ctl.upload_directory(&ts.name, Path::new(&ts.location), &ts.oid.to_string(), &exclude, Some(&include))?;
        }
        // A symlinked PGDATA is followed (the link itself is not stored).
        let pgdata = match std::fs::symlink_metadata(&self.pgdata) {
            Ok(m) if m.file_type().is_symlink() => std::fs::canonicalize(&self.pgdata)?,
            _ => self.pgdata.clone(),
        };
        ctl.upload_directory("pgdata", &pgdata, "data", &pgdata_exclude, None)?;
        ctl.add_file("pg_control", &pgdata.join("global/pg_control"), "data", "global/pg_control", false)?;

        // get_external_config_files (prefix test on the raw string, like the original)
        let mut includes = Vec::new();
        for (kind, path) in &self.config_files {
            if path.starts_with(&pgdata_str) {
                log::debug(&format!(
                    "Config file '{}' already in PGDATA",
                    path.get(pgdata_str.len() + 1..).unwrap_or("")
                ));
                continue;
            }
            let base = Path::new(path).file_name().map(|b| b.to_string_lossy().into_owned()).unwrap_or_default();
            ctl.add_file(kind, Path::new(path), "data", &base, kind == "ident_file")?;
        }
        for f in &self.included_files {
            if !f.starts_with(&pgdata_str) {
                includes.push(f.clone());
            }
        }
        if !includes.is_empty() {
            log::warning(&format!(
                "The usage of include directives is not supported for files that reside outside PGDATA.\n\
                 Please manually backup the following files:\n\t{}\n",
                includes.join("\n\t")
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timedelta_text() {
        assert_eq!(human_readable_timedelta(Duration::from_millis(300)), "less than one second");
        assert_eq!(human_readable_timedelta(Duration::from_secs(60)), "1 minute");
        assert_eq!(human_readable_timedelta(Duration::from_secs(2 * 86400 + 7201)), "2 days, 2 hours, 1 second");
    }
}
