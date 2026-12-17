//! Object-store restore: port of `clients/cloud_restore.py`
//! (`CloudBackupDownloaderObjectStore.download_backup`) and
//! `cloud.py::CloudInterface.extract_tar`.
//!
//! Layout (same as the original): `data*.tar*` is extracted into the
//! destination, each tablespace `<oid>*.tar*` into its `backup.info`
//! location (or the `--tablespace NAME:LOCATION` remap, `realpath`ed), then
//! `<dest>/pg_tblspc/<oid>` symlinks are created to those directories
//! (`<location>/<whpg_dbid>` for WarehousePG) and a missing `pg_wal`
//! (`pg_xlog` before 10) is created. Split archives are extracted part after
//! part, each being a standalone tar.
//!
//! Every target directory must be missing or empty, checked before anything
//! is written. Unsupported compressions (bzip2, snappy, lz4) are rejected
//! with exit 1 before the first download, so the destination is left
//! untouched (the original fails when it reaches the object, exit 1 when the
//! codec module is missing).
//!
//! Streaming: one task reads the S3 body into a bounded queue of chunks
//! ([`READ_AHEAD_CHUNK`] x [`READ_AHEAD_DEPTH`], like the original
//! `ReadAheadIO`) while a blocking thread decompresses and extracts. After
//! the tar end marker the decompressor is drained to EOF so the gzip CRC /
//! zstd frame end is verified and a truncated object is an error.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc;

use crate::backup_info::BackupInfo;
use crate::catalog::{BackupFiles, BackupKey};
use crate::compression::{decoder, Compression};
use crate::log;
use crate::s3::Store;
use crate::tar_read;

/// Bytes read from the S3 body per queued chunk.
pub const READ_AHEAD_CHUNK: usize = 1 << 20;
/// Chunks buffered ahead of the extractor (bounds memory per object).
pub const READ_AHEAD_DEPTH: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    /// Already logged; the original's `OperationErrorExit` (exit 1).
    #[error("{0}")]
    Operation(String),
    /// Any other failure; the original's `except Exception` (exit 4).
    #[error("{0}")]
    General(String),
}

pub type Result<T> = std::result::Result<T, RestoreError>;

fn general(e: impl std::fmt::Display) -> RestoreError {
    RestoreError::General(e.to_string())
}

/// `tablespace_map`: `NAME:LOCATION` rules (split on the first `:`, the last
/// rule for a name wins). `Err(rule)` for a rule without `:`.
pub fn tablespace_map(rules: &[String]) -> std::result::Result<BTreeMap<String, String>, String> {
    let mut out = BTreeMap::new();
    for rule in rules {
        let (name, loc) = rule.split_once(':').ok_or_else(|| rule.clone())?;
        out.insert(name.to_string(), loc.to_string());
    }
    Ok(out)
}

/// `os.path.exists(d) and os.listdir(d)` (an existing non-directory raises).
fn exists_and_not_empty(d: &Path) -> Result<bool> {
    if !d.exists() {
        return Ok(false);
    }
    let mut it = std::fs::read_dir(d).map_err(|e| general(format!("{e}: '{}'", d.display())))?;
    Ok(it.next().is_some())
}

/// Fails (logged, exit 1) when `d` exists and is not empty.
pub fn check_destination(d: &Path) -> Result<()> {
    if exists_and_not_empty(d)? {
        let msg = format!("Destination {} already exists and it is not empty", d.display());
        log::error(&msg);
        return Err(RestoreError::Operation(msg));
    }
    Ok(())
}

/// `os.path.realpath` (non-strict): absolute, symlinks of the existing
/// prefix resolved, `.`/`..` collapsed.
pub fn realpath(p: &Path) -> PathBuf {
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().map(|c| c.join(p)).unwrap_or_else(|_| p.to_path_buf())
    };
    let mut cur = PathBuf::from("/");
    for c in abs.components() {
        match c {
            Component::RootDir | Component::Prefix(_) | Component::CurDir => {}
            Component::ParentDir => {
                cur.pop();
            }
            Component::Normal(n) => {
                let next = cur.join(n);
                let is_link = std::fs::symlink_metadata(&next).map(|m| m.file_type().is_symlink()).unwrap_or(false);
                cur = if is_link { std::fs::canonicalize(&next).unwrap_or(next) } else { next };
            }
        }
    }
    cur
}

/// What to download where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// Objects in extraction order with their target directory.
    pub copies: Vec<(BackupKey, PathBuf)>,
    /// `(link path, target)` symlinks created after the extraction.
    pub links: Vec<(PathBuf, String)>,
    /// `pg_wal` / `pg_xlog` of the destination, created when missing.
    pub wal_dir: PathBuf,
}

/// Computes the copy jobs and checks every target directory (exit 1 when
/// one is not empty), like the first loop of `download_backup`.
pub fn plan(
    info: &BackupInfo,
    files: &BackupFiles,
    dest: &str,
    tablespaces: &BTreeMap<String, String>,
) -> Result<Plan> {
    let backup_tablespaces = info.tablespaces().map_err(general)?.unwrap_or_default();
    let is_whpg = info.whpg_dbid().map_err(general)?.is_some() && info.whpg_version().map_err(general)?.is_some();
    let mut copies = Vec::new();
    let mut links = Vec::new();
    for (oid, keys) in &files.data {
        let target_dir = if oid == "data" {
            PathBuf::from(dest)
        } else {
            let t = backup_tablespaces.iter().find(|t| t.oid.to_string() == *oid).ok_or_else(|| {
                general(format!("The backup file oid '{oid}' must be present in backupinfo.tablespaces list"))
            })?;
            let target = match tablespaces.get(&t.name) {
                Some(loc) => realpath(Path::new(loc)).to_string_lossy().into_owned(),
                None => t.location.clone(),
            };
            log::debug(&format!("Tablespace {} (oid={oid}) will be located at {target}", t.name));
            let link_target = if is_whpg {
                let dbid = info.whpg_dbid().map_err(general)?.unwrap_or_default();
                format!("{}/{dbid}", target.trim_end_matches('/'))
            } else {
                target.clone()
            };
            links.push((PathBuf::from(format!("{dest}/pg_tblspc/{oid}")), link_target));
            PathBuf::from(target)
        };
        check_destination(&target_dir)?;
        for k in keys {
            copies.push((k.clone(), target_dir.clone()));
        }
    }
    let version = info.version().map_err(general)?.ok_or_else(|| general("backup.info has no version"))?;
    let wal = if version >= 100000 { "pg_wal" } else { "pg_xlog" };
    Ok(Plan { copies, links, wal_dir: Path::new(dest).join(wal) })
}

/// Every object must use a compression we can decode; checked before the
/// first download so nothing is written. Logged, exit 1: what the original
/// does when the codec module is missing (`SystemExit("Missing required
/// python module: lz4")`), and not retried by CloudNativePG.
pub fn check_compressions(plan: &Plan) -> Result<Vec<Compression>> {
    plan.copies
        .iter()
        .map(|(k, _)| {
            k.compression.clone().map_err(|e| {
                let msg = format!("{e} (object {})", k.key);
                log::error(&msg);
                RestoreError::Operation(msg)
            })
        })
        .collect()
}

enum Msg {
    Data(Bytes),
    Done,
}

/// Blocking reader over the read-ahead queue. A closed queue without
/// `Done` is an error (the download side went away).
struct QueueReader {
    rx: mpsc::Receiver<io::Result<Msg>>,
    cur: Bytes,
    eof: bool,
}

impl Read for QueueReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.cur.is_empty() {
            if self.eof || buf.is_empty() {
                return Ok(0);
            }
            match self.rx.blocking_recv() {
                Some(Ok(Msg::Data(b))) => self.cur = b,
                Some(Ok(Msg::Done)) => self.eof = true,
                Some(Err(e)) => return Err(e),
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "download stopped before the end of the object",
                    ))
                }
            }
        }
        let n = buf.len().min(self.cur.len());
        buf[..n].copy_from_slice(&self.cur[..n]);
        self.cur.advance(n);
        Ok(n)
    }
}

/// Reads `body` into the queue until EOF, an error, or the reader is gone.
async fn pump<R: AsyncRead + Unpin>(mut body: R, tx: mpsc::Sender<io::Result<Msg>>) {
    loop {
        let mut buf = BytesMut::with_capacity(READ_AHEAD_CHUNK);
        let mut eof = false;
        while buf.len() < READ_AHEAD_CHUNK {
            match body.read_buf(&mut buf).await {
                Ok(0) => {
                    eof = true;
                    break;
                }
                Ok(_) => {}
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            }
        }
        if !buf.is_empty() && tx.send(Ok(Msg::Data(buf.freeze()))).await.is_err() {
            return;
        }
        if eof {
            let _ = tx.send(Ok(Msg::Done)).await;
            return;
        }
    }
}

/// Decompresses and extracts one tar stream, then drains the decompressor
/// to its end (verifies the gzip/zstd trailer).
pub fn extract_stream<R: Read + 'static>(c: Compression, r: R, dst: &Path) -> io::Result<()> {
    let mut d = decoder(c, r)?;
    tar_read::extract(&mut d, dst)?;
    io::copy(&mut d, &mut io::sink())?;
    Ok(())
}

/// `extract_tar`: streams one object into `dst`.
pub async fn extract_object(store: &Store, key: &str, c: Compression, dst: &Path) -> Result<()> {
    let body = store.get_stream(key).await.map_err(general)?;
    let (tx, rx) = mpsc::channel(READ_AHEAD_DEPTH);
    let reader = QueueReader { rx, cur: Bytes::new(), eof: false };
    let dst_owned = dst.to_path_buf();
    let worker = tokio::task::spawn_blocking(move || extract_stream(c, reader, &dst_owned));
    let (_, res) = tokio::join!(pump(body, tx), worker);
    match res {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(general(format!("extraction of {key} into {} failed: {e}", dst.display()))),
        Err(e) => Err(general(format!("extraction of {key} into {} failed: {e}", dst.display()))),
    }
}

/// Second half of `download_backup`: downloads, links, `pg_wal`.
pub async fn execute(store: &Store, plan: &Plan) -> Result<()> {
    let comps = check_compressions(plan)?;
    for ((k, dir), c) in plan.copies.iter().zip(comps) {
        let what = match c {
            Compression::None => "no compression".to_string(),
            Compression::Gzip => "decompressing gz".to_string(),
            Compression::Zstd => "decompressing zst".to_string(),
        };
        log::debug(&format!("Extracting {} to {} ({what})", k.key, dir.display()));
        extract_object(store, &k.key, c, dir).await?;
    }
    for (link, target) in &plan.links {
        std::os::unix::fs::symlink(target, link)
            .map_err(|e| general(format!("{e}: '{target}' -> '{}'", link.display())))?;
    }
    // If pg_wal was not restored from the archives (it was a symlink), recreate it.
    if !plan.wal_dir.exists() {
        std::fs::create_dir(&plan.wal_dir).map_err(|e| general(format!("{e}: '{}'", plan.wal_dir.display())))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::CompressionError;

    fn info(extra: &str) -> BackupInfo {
        let text = format!(
            "status=DONE\nversion=170002\ntablespaces=[('tbs1', 16390, '/var/lib/pg/tbs1'), ('tbs 2', 16391, '/x/tbs2')]\n{extra}"
        );
        BackupInfo::load("20261217T180001", &text).unwrap()
    }

    fn key(k: &str, c: Compression) -> BackupKey {
        BackupKey { key: k.into(), compression: Ok(c) }
    }

    fn files() -> BackupFiles {
        BackupFiles {
            data: vec![
                (
                    "data".into(),
                    vec![key("p/data.tar.gz", Compression::Gzip), key("p/data_0001.tar.gz", Compression::Gzip)],
                ),
                ("16390".into(), vec![key("p/16390.tar", Compression::None)]),
                ("16391".into(), vec![key("p/16391.tar.zst", Compression::Zstd)]),
            ],
        }
    }

    fn tmp(name: &str) -> PathBuf {
        let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let d = std::env::temp_dir().join(format!("bc-restore-{name}-{n}"));
        std::fs::create_dir_all(&d).unwrap();
        realpath(&d)
    }

    #[test]
    fn tablespace_rules() {
        let m = tablespace_map(&["a:/x".into(), "b:/y:z".into(), "a:/w".into()]).unwrap();
        assert_eq!(m.get("a").unwrap(), "/w");
        assert_eq!(m.get("b").unwrap(), "/y:z");
        assert_eq!(tablespace_map(&["nocolon".into()]), Err("nocolon".into()));
    }

    #[test]
    fn plan_layout_and_remap() {
        let t = tmp("plan");
        let dest = t.join("pgdata");
        let remap = t.join("new").join("..").join("tbs1-new");
        let map = tablespace_map(&[format!("tbs1:{}", remap.display())]).unwrap();
        let p = plan(&info(""), &files(), dest.to_str().unwrap(), &map).unwrap();
        let dirs: Vec<(&str, PathBuf)> = p.copies.iter().map(|(k, d)| (k.key.as_str(), d.clone())).collect();
        assert_eq!(
            dirs,
            vec![
                ("p/data.tar.gz", dest.clone()),
                ("p/data_0001.tar.gz", dest.clone()),
                ("p/16390.tar", t.join("tbs1-new")),
                ("p/16391.tar.zst", PathBuf::from("/x/tbs2")),
            ]
        );
        assert_eq!(
            p.links,
            vec![
                (
                    PathBuf::from(format!("{}/pg_tblspc/16390", dest.display())),
                    t.join("tbs1-new").to_string_lossy().into_owned()
                ),
                (PathBuf::from(format!("{}/pg_tblspc/16391", dest.display())), "/x/tbs2".to_string()),
            ]
        );
        assert_eq!(p.wal_dir, dest.join("pg_wal"));
        std::fs::remove_dir_all(&t).unwrap();
    }

    #[test]
    fn plan_whpg_and_old_version() {
        let t = tmp("whpg");
        let dest = t.join("d");
        let i = BackupInfo::load(
            "20261217T180001",
            "status=DONE\nversion=90600\nwhpg_dbid=3\nwhpg_version=70000\ntablespaces=[('tbs1', 16390, '/var/lib/pg/tbs1/')]\n",
        )
        .unwrap();
        let f = BackupFiles {
            data: vec![("data".into(), vec![]), ("16390".into(), vec![key("p/16390.tar", Compression::None)])],
        };
        let p = plan(&i, &f, dest.to_str().unwrap(), &BTreeMap::new()).unwrap();
        assert_eq!(p.links[0].1, "/var/lib/pg/tbs1/3");
        assert_eq!(p.wal_dir, dest.join("pg_xlog"));
        std::fs::remove_dir_all(&t).unwrap();
    }

    #[test]
    fn plan_rejects_nonempty_targets() {
        let t = tmp("nonempty");
        let dest = t.join("d");
        std::fs::create_dir_all(dest.join("x")).unwrap();
        let e = plan(&info(""), &files(), dest.to_str().unwrap(), &BTreeMap::new()).unwrap_err();
        assert!(matches!(e, RestoreError::Operation(_)), "{e:?}");
        // a non-empty remapped tablespace location too
        std::fs::remove_dir_all(dest.join("x")).unwrap();
        let ts = t.join("ts");
        std::fs::create_dir_all(ts.join("y")).unwrap();
        let map = tablespace_map(&[format!("tbs1:{}", ts.display())]).unwrap();
        let e = plan(&info(""), &files(), dest.to_str().unwrap(), &map).unwrap_err();
        assert!(matches!(e, RestoreError::Operation(m) if m.contains(ts.to_str().unwrap())));
        // empty or missing is fine
        assert!(check_destination(&dest).is_ok());
        assert!(check_destination(&t.join("missing")).is_ok());
        // a file is an error (listdir raises)
        std::fs::write(t.join("f"), b"x").unwrap();
        assert!(matches!(check_destination(&t.join("f")), Err(RestoreError::General(_))));
        std::fs::remove_dir_all(&t).unwrap();
    }

    #[test]
    fn unknown_oid_is_an_error() {
        let f = BackupFiles { data: vec![("16999".into(), vec![])] };
        assert!(matches!(plan(&info(""), &f, "/nonexistent-dest", &BTreeMap::new()), Err(RestoreError::General(_))));
    }

    #[test]
    fn unsupported_compression_rejected_up_front() {
        let mut f = files();
        f.data[2].1[0].compression = Err(CompressionError::Unsupported("lz4".into()));
        let p = plan(&info(""), &f, "/nonexistent-dest", &BTreeMap::new()).unwrap();
        let e = check_compressions(&p).unwrap_err();
        assert!(matches!(e, RestoreError::Operation(_)));
        assert!(e.to_string().contains("lz4") && e.to_string().contains("p/16391.tar.zst"), "{e}");
    }

    fn tar_bytes() -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_ustar();
        h.set_size(5);
        h.set_mode(0o600);
        h.set_uid(0);
        h.set_gid(0);
        h.set_mtime(0);
        h.set_cksum();
        b.append_data(&mut h, "PG_VERSION", &b"17\nxx"[..]).unwrap();
        b.into_inner().unwrap()
    }

    #[test]
    fn truncated_gzip_is_an_error() {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut enc, &tar_bytes()).unwrap();
        let gz = enc.finish().unwrap();
        let t = tmp("gz");
        extract_stream(Compression::Gzip, std::io::Cursor::new(gz.clone()), &t.join("ok")).unwrap();
        assert_eq!(std::fs::read(t.join("ok/PG_VERSION")).unwrap(), b"17\nxx");
        // drop the trailer (CRC + size): the tar itself is complete
        let cut = gz[..gz.len() - 8].to_vec();
        assert!(extract_stream(Compression::Gzip, std::io::Cursor::new(cut), &t.join("cut")).is_err());
        std::fs::remove_dir_all(&t).unwrap();
    }

    #[test]
    fn truncated_zstd_is_an_error() {
        let z = zstd::encode_all(&tar_bytes()[..], 3).unwrap();
        let t = tmp("zst");
        extract_stream(Compression::Zstd, std::io::Cursor::new(z.clone()), &t.join("ok")).unwrap();
        let cut = z[..z.len() - 4].to_vec();
        assert!(extract_stream(Compression::Zstd, std::io::Cursor::new(cut), &t.join("cut")).is_err());
        std::fs::remove_dir_all(&t).unwrap();
    }

    #[test]
    fn queue_reader_needs_done() {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        // closed without Done: error
        let (tx, rx) = mpsc::channel(4);
        rt.block_on(tx.send(Ok(Msg::Data(Bytes::from_static(b"abc"))))).unwrap();
        drop(tx);
        let mut r = QueueReader { rx, cur: Bytes::new(), eof: false };
        let mut out = Vec::new();
        assert!(r.read_to_end(&mut out).is_err());
        assert_eq!(out, b"abc");
        // the pump ends with Done
        let (tx, rx) = mpsc::channel(4);
        let data: Vec<u8> = (0..3 * READ_AHEAD_CHUNK + 7).map(|i| i as u8).collect();
        let src = std::io::Cursor::new(data.clone());
        let h = rt.spawn(pump(src, tx));
        let mut r = QueueReader { rx, cur: Bytes::new(), eof: false };
        let mut out = Vec::new();
        r.read_to_end(&mut out).unwrap();
        rt.block_on(h).unwrap();
        assert_eq!(out, data);
    }
}
