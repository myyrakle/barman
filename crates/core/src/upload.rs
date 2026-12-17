//! Upload of the base backup archives (port of `cloud.py::CloudUploadController`
//! and `CloudTarUploader`).
//!
//! The work is split in two halves joined by a bounded channel:
//!
//! - [`UploadController`] (blocking thread): walks the files, writes tar,
//!   compresses, and sends the compressed bytes as [`Msg`]s. It names the
//!   archives (`_build_dest_name`) and rolls over to `<name>_0001.tar...` when
//!   the compressed size of the current archive exceeds `max_archive_size`
//!   (checked before each entry is added, like `_get_tar`). Every archive is
//!   a complete tar inside its own compressed stream.
//! - [`consume`] (async): one fixed-part-size multipart upload per archive.
//!
//! Memory is bounded by the channel depth (`CHANNEL_DEPTH * CHUNK`), the
//! multipart buffer and in-flight parts (`(jobs + 1) * part_size`) and the
//! compressor's buffers.

use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};

use crate::catalog::join;
use crate::compression::{encoder, CompressWriter, Compression};
use crate::log;
use crate::pyliteral::PyValue;
use crate::s3::{
    CloudError, MultipartWriter, Store, UploadStats, MAX_ARCHIVE_SIZE, MAX_CHUNKS_PER_FILE, MIN_CHUNK_SIZE,
};
use crate::tar_write::TarStream;

/// Size of the data messages sent to the uploader.
pub const CHUNK: usize = 1 << 20;
/// Messages buffered between the tar/compress thread and the uploader.
pub const CHANNEL_DEPTH: usize = 8;

/// Stream of archives sent to [`consume`]: `Start`, `Data`*, `End`, repeated.
#[derive(Debug)]
pub enum Msg {
    Start { name: String, key: String },
    Data(Bytes),
    End,
}

/// `CloudUploadController.__init__`: capped max archive size and part size
/// `max(2 * int(max_archive_size / MAX_CHUNKS_PER_FILE), MIN_CHUNK_SIZE, min_chunk_size)`.
pub fn sizes(max_archive_size: u64, min_chunk_size: Option<u64>) -> (u64, usize) {
    let max = if max_archive_size < MAX_ARCHIVE_SIZE {
        max_archive_size
    } else {
        log::warning(&format!(
            "max-archive-size too big. Capping it to to {}",
            crate::render::pretty_size(MAX_ARCHIVE_SIZE as f64)
        ));
        MAX_ARCHIVE_SIZE
    };
    let calculated = 2 * (max / MAX_CHUNKS_PER_FILE as u64);
    let part = calculated.max(MIN_CHUNK_SIZE as u64).max(min_chunk_size.unwrap_or(0));
    (max, part as usize)
}

/// `_build_dest_name(name, count)`.
pub fn build_dest_name(name: &str, count: usize, compression: Compression) -> String {
    let mut s = name.to_string();
    if count > 0 {
        s.push_str(&format!("_{count:04}"));
    }
    s.push_str(".tar");
    s.push_str(compression.tar_suffix());
    s
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "upload stopped")
}

/// Sync writer feeding one archive into the upload channel. `Start` is sent
/// lazily with the first data so that the previous archive's `End` always
/// precedes it.
pub struct ChanSink {
    tx: mpsc::Sender<Msg>,
    start: Option<(String, String)>,
    buf: Vec<u8>,
    written: Arc<AtomicU64>,
    dead: Arc<AtomicBool>,
}

impl ChanSink {
    fn new(tx: mpsc::Sender<Msg>, name: &str, key: String, dead: Arc<AtomicBool>) -> (Self, Arc<AtomicU64>) {
        let written = Arc::new(AtomicU64::new(0));
        (
            ChanSink {
                tx,
                start: Some((name.to_string(), key)),
                buf: Vec::with_capacity(CHUNK),
                written: written.clone(),
                dead,
            },
            written,
        )
    }

    fn send(&mut self, msg: Msg) -> io::Result<()> {
        if self.dead.load(Ordering::Relaxed) {
            return Err(stopped());
        }
        if let Some((name, key)) = self.start.take() {
            self.tx.blocking_send(Msg::Start { name, key }).map_err(|_| stopped())?;
        }
        self.tx.blocking_send(msg).map_err(|_| stopped())
    }

    fn send_buf(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let b = Bytes::from(std::mem::replace(&mut self.buf, Vec::with_capacity(CHUNK)));
            self.send(Msg::Data(b))?;
        }
        Ok(())
    }

    /// Sends the buffered data and the end of the archive.
    fn end(mut self) -> io::Result<()> {
        self.send_buf()?;
        self.send(Msg::End)
    }
}

impl Write for ChanSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.dead.load(Ordering::Relaxed) {
            return Err(stopped());
        }
        self.buf.extend_from_slice(data);
        self.written.fetch_add(data.len() as u64, Ordering::Relaxed);
        if self.buf.len() >= CHUNK {
            self.send_buf()?;
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.send_buf()
    }
}

type Tar = TarStream<CompressWriter<ChanSink>>;

/// Naming/rollover state of the open archive.
struct Part {
    name: String,
    /// `count` of `_build_dest_name` for the current part.
    index: usize,
    /// Compressed bytes of the current part (`CloudTarUploader.size`).
    written: Arc<AtomicU64>,
}

struct Open {
    tar: Tar,
    part: Part,
}

/// Sync half of `CloudUploadController` (one archive open at a time).
pub struct UploadController {
    tx: mpsc::Sender<Msg>,
    key_prefix: String,
    compression: Compression,
    max_archive_size: u64,
    open: Option<Open>,
    /// Parts opened per name, in first-use order.
    parts: Vec<(String, usize)>,
    dead: Arc<AtomicBool>,
}

fn to_io(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

impl UploadController {
    pub fn new(tx: mpsc::Sender<Msg>, key_prefix: &str, compression: Compression, max_archive_size: u64) -> Self {
        UploadController {
            tx,
            key_prefix: key_prefix.trim_start_matches('/').to_string(),
            compression,
            max_archive_size,
            open: None,
            parts: Vec::new(),
            dead: Arc::new(AtomicBool::new(false)),
        }
    }

    fn writer(&self, name: &str, index: usize) -> io::Result<(CompressWriter<ChanSink>, Arc<AtomicU64>)> {
        let key = join(&[&self.key_prefix, &build_dest_name(name, index, self.compression)]);
        let (sink, written) = ChanSink::new(self.tx.clone(), name, key, self.dead.clone());
        Ok((encoder(self.compression, sink).map_err(to_io)?, written))
    }

    /// `_get_tar(name)`: the open archive for `name`, rolled over when its
    /// compressed size exceeds the maximum.
    fn get_tar(&mut self, name: &str) -> io::Result<&mut Open> {
        if self.open.as_ref().is_some_and(|o| o.part.name != name) {
            self.close_open()?;
        }
        if self.open.is_none() {
            let index = match self.parts.iter_mut().find(|(n, _)| n == name) {
                Some((_, c)) => {
                    *c += 1;
                    *c - 1
                }
                None => {
                    self.parts.push((name.to_string(), 1));
                    0
                }
            };
            let (w, written) = self.writer(name, index)?;
            self.open = Some(Open { tar: TarStream::new(w), part: Part { name: name.to_string(), index, written } });
        }
        let max = self.max_archive_size;
        let (tx, prefix, compression, dead) =
            (self.tx.clone(), self.key_prefix.clone(), self.compression, self.dead.clone());
        let parts = &mut self.parts;
        let open = self.open.as_mut().unwrap();
        rollover(&mut open.tar, &mut open.part, max, &tx, &prefix, compression, &dead, parts)?;
        Ok(open)
    }

    fn close_open(&mut self) -> io::Result<()> {
        if let Some(o) = self.open.take() {
            o.tar.finish()?.finish()?.end()?;
        }
        Ok(())
    }

    /// `upload_directory(label, src, dst, exclude, include)`. The root must be
    /// a readable directory (the original silently uploads an empty archive).
    pub fn upload_directory(
        &mut self,
        label: &str,
        src: &Path,
        dst: &str,
        exclude: &[String],
        include: Option<&[String]>,
    ) -> io::Result<()> {
        log::info(&format!(
            "Uploading '{label}' directory '{}' as '{}'",
            src.display(),
            build_dest_name(dst, 0, self.compression)
        ));
        std::fs::read_dir(src)
            .map_err(|e| io::Error::new(e.kind(), format!("cannot read {label} directory '{}': {e}", src.display())))?;
        self.get_tar(dst)?;
        let max = self.max_archive_size;
        let (tx, prefix, compression, dead) =
            (self.tx.clone(), self.key_prefix.clone(), self.compression, self.dead.clone());
        let parts = &mut self.parts;
        let Open { tar, part } = self.open.as_mut().unwrap();
        tar.add_dir_tree_with(src, "", exclude, include, &mut |t: &mut Tar| {
            rollover(t, part, max, &tx, &prefix, compression, &dead, parts)
        })?;
        Ok(())
    }

    /// `add_file(label, src, dst, path, optional)`.
    pub fn add_file(&mut self, label: &str, src: &Path, dst: &str, path: &str, optional: bool) -> io::Result<()> {
        if optional && !src.exists() {
            return Ok(());
        }
        log::info(&format!(
            "Uploading '{label}' file from '{}' to '{}' with path '{path}'",
            src.display(),
            build_dest_name(dst, 0, self.compression)
        ));
        self.get_tar(dst)?.tar.add_file(src, path)
    }

    /// `add_fileobj(label, fileobj, dst, path, mode, uid, gid)` (mode 0644,
    /// mtime 0, like a fresh `TarInfo`).
    pub fn add_bytes(&mut self, label: &str, data: &[u8], dst: &str, path: &str, uid: u32, gid: u32) -> io::Result<()> {
        log::info(&format!(
            "Uploading '{label}' file to '{}' with path '{path}'",
            build_dest_name(dst, 0, self.compression)
        ));
        self.get_tar(dst)?.tar.add_bytes(path, data, 0o644, uid, gid)
    }

    /// `close()`: terminates the open archive (the uploader completes it).
    pub fn close(mut self) -> io::Result<()> {
        log::info("Marking all the uploaded archives as 'completed'");
        self.close_open()
    }

    /// Stops a failed backup: nothing more is sent, the open archive is
    /// dropped unterminated (the uploader aborts its multipart upload).
    pub fn abandon(mut self) {
        self.dead.store(true, Ordering::Relaxed);
        if let Some(o) = self.open.take() {
            o.tar.into_writer().abandon();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn rollover(
    t: &mut Tar,
    part: &mut Part,
    max: u64,
    tx: &mpsc::Sender<Msg>,
    prefix: &str,
    compression: Compression,
    dead: &Arc<AtomicBool>,
    parts: &mut [(String, usize)],
) -> io::Result<()> {
    if part.written.load(Ordering::Relaxed) <= max {
        return Ok(());
    }
    let index = parts.iter_mut().find(|(n, _)| *n == part.name).map(|(_, c)| {
        *c += 1;
        *c - 1
    });
    let index = index.unwrap_or(part.index + 1);
    let key = join(&[prefix, &build_dest_name(&part.name, index, compression)]);
    let (sink, written) = ChanSink::new(tx.clone(), &part.name, key, dead.clone());
    let w = encoder(compression, sink).map_err(to_io)?;
    let prev = t.replace_writer(w)?;
    prev.finish()?.end()?;
    part.index = index;
    part.written = written;
    Ok(())
}

/// Why [`consume`] stopped.
#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    #[error("{0}")]
    Cloud(#[from] CloudError),
    /// The producer went away in the middle of an archive (its own error is
    /// the root cause).
    #[error("archive stream ended unexpectedly")]
    ProducerGone,
    #[error("upload cancelled")]
    Cancelled,
}

/// One completed archive.
#[derive(Debug, Clone)]
pub struct Uploaded {
    pub name: String,
    pub key: String,
    pub stats: UploadStats,
}

/// Async half: uploads every archive of the stream as a multipart upload with
/// fixed `part_size` parts. On any failure or cancellation the open upload is
/// aborted before returning.
pub async fn consume(
    store: Store,
    part_size: usize,
    mut rx: mpsc::Receiver<Msg>,
    mut cancel: watch::Receiver<bool>,
) -> Result<Vec<Uploaded>, UploadError> {
    let mut done = Vec::new();
    let mut cur: Option<(String, String, MultipartWriter)> = None;
    let res: Result<(), UploadError> = async {
        // Every await also watches the cancel switch so that a stalled
        // request cannot hold up the failure handling.
        macro_rules! or_cancel {
            ($f:expr) => {
                tokio::select! {
                    biased;
                    _ = cancel.wait_for(|c| *c) => return Err(UploadError::Cancelled),
                    r = $f => r,
                }
            };
        }
        loop {
            match or_cancel!(rx.recv()) {
                None => {
                    return if cur.is_some() { Err(UploadError::ProducerGone) } else { Ok(()) };
                }
                Some(Msg::Start { name, key }) => {
                    if cur.is_some() {
                        return Err(UploadError::ProducerGone);
                    }
                    log::debug(&format!("Starting multipart upload of {key}"));
                    let w = or_cancel!(store.multipart(&key, part_size, &[]))?;
                    cur = Some((name, key, w));
                }
                Some(Msg::Data(b)) => {
                    let (_, _, w) = cur.as_mut().ok_or(UploadError::ProducerGone)?;
                    or_cancel!(w.write(&b))?;
                }
                Some(Msg::End) => {
                    let (name, key, mut w) = cur.take().ok_or(UploadError::ProducerGone)?;
                    let fin = tokio::select! {
                        biased;
                        _ = cancel.wait_for(|c| *c) => None,
                        r = w.finish_ref() => Some(r),
                    };
                    let stats = match fin {
                        Some(r) => r?,
                        None => {
                            w.abort().await;
                            return Err(UploadError::Cancelled);
                        }
                    };
                    log::debug(&format!("Completed upload of {key} ({} bytes)", stats.size));
                    done.push(Uploaded { name, key, stats });
                }
            }
        }
    }
    .await;
    match res {
        Ok(()) => Ok(done),
        Err(e) => {
            rx.close();
            // A failed write/finish already aborted it; aborting again is harmless.
            if let Some((_, _, w)) = cur.take() {
                w.abort().await;
            }
            Err(e)
        }
    }
}

fn micros(a: SystemTime, b: SystemTime) -> i128 {
    match b.duration_since(a) {
        Ok(d) => d.as_micros() as i128,
        Err(e) => -(e.duration().as_micros() as i128),
    }
}

/// `timedelta.total_seconds()`.
fn secs(us: i128) -> PyValue {
    PyValue::Float(us as f64 / 1e6)
}

/// `CloudUploadController.statistics()` (the `copy_stats` dict).
pub fn statistics(copy_start: SystemTime, copy_end: SystemTime, workers: usize, uploads: &[Uploaded]) -> PyValue {
    // Group by name in first-seen order (the `upload_stats` dict).
    let mut names: Vec<(&str, Vec<&UploadStats>)> = Vec::new();
    for u in uploads {
        match names.iter_mut().find(|(n, _)| *n == u.name) {
            Some((_, v)) => v.push(&u.stats),
            None => names.push((&u.name, vec![&u.stats])),
        }
    }
    let s = |k: &str| PyValue::Str(k.to_string());
    let mut analysis = Vec::new();
    let mut copy_per = Vec::new();
    let mut serialized_per = Vec::new();
    let (mut up_start, mut up_end): (Option<SystemTime>, Option<SystemTime>) = (None, None);
    let mut serialized: i128 = 0;
    for (name, list) in &names {
        let (mut n_start, mut n_end): (Option<SystemTime>, Option<SystemTime>) = (None, None);
        let mut total: i128 = 0;
        for d in list {
            if up_start.is_none_or(|x| x > d.start_time) {
                up_start = Some(d.start_time);
            }
            if up_end.is_none_or(|x| x < d.end_time) {
                up_end = Some(d.end_time);
            }
            if n_start.is_none_or(|x| x > d.start_time) {
                n_start = Some(d.start_time);
            }
            if n_end.is_none_or(|x| x < d.end_time) {
                n_end = Some(d.end_time);
            }
            for (ps, pe) in d.parts.values() {
                total += micros(*ps, *pe);
            }
            // The original stores the running total and adds it to the grand
            // total once per archive.
            match serialized_per.iter_mut().find(|(k, _): &&mut (PyValue, PyValue)| k == &s(name)) {
                Some((_, v)) => *v = secs(total),
                None => serialized_per.push((s(name), secs(total))),
            }
            serialized += total;
        }
        analysis.push((s(name), PyValue::Int(0)));
        copy_per.push((s(name), secs(micros(n_start.unwrap(), n_end.unwrap()))));
    }
    let copy_time = match (up_start, up_end) {
        (Some(a), Some(b)) => secs(micros(a, b)),
        _ => PyValue::Float(0.0),
    };
    PyValue::Dict(vec![
        (s("total_time"), secs(micros(copy_start, copy_end))),
        (s("number_of_workers"), PyValue::Int(workers as i64)),
        (s("analysis_time"), PyValue::Int(0)),
        (s("analysis_time_per_item"), PyValue::Dict(analysis)),
        (s("copy_time_per_item"), PyValue::Dict(copy_per)),
        (s("serialized_copy_time_per_item"), PyValue::Dict(serialized_per)),
        (s("copy_time"), copy_time),
        (s("serialized_copy_time"), secs(serialized)),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// Runs `f` with a controller whose messages are collected per archive:
    /// `(name, key, compressed bytes)`.
    fn collect(
        f: impl FnOnce(&mut UploadController) -> io::Result<()>,
        c: Compression,
        max: u64,
    ) -> Vec<(String, String, Vec<u8>)> {
        let (tx, mut rx) = mpsc::channel(CHANNEL_DEPTH);
        let reader = std::thread::spawn(move || {
            let mut out: Vec<(String, String, Vec<u8>)> = Vec::new();
            let mut open = false;
            while let Some(m) = rx.blocking_recv() {
                match m {
                    Msg::Start { name, key } => {
                        assert!(!open, "Start inside an archive");
                        open = true;
                        out.push((name, key, Vec::new()));
                    }
                    Msg::Data(b) => {
                        assert!(open);
                        out.last_mut().unwrap().2.extend_from_slice(&b);
                    }
                    Msg::End => {
                        assert!(open);
                        open = false;
                    }
                }
            }
            assert!(!open, "stream ended inside an archive");
            out
        });
        let mut ctl = UploadController::new(tx, "/p/srv/base/ID", c, max);
        f(&mut ctl).unwrap();
        ctl.close().unwrap();
        reader.join().unwrap()
    }

    fn entries(tar: &[u8]) -> Vec<String> {
        let mut a = tar::Archive::new(tar);
        a.entries().unwrap().map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned()).collect()
    }

    fn tree() -> std::path::PathBuf {
        let d =
            std::env::temp_dir().join(format!("bcrs-upload-{}-{:?}", std::process::id(), std::thread::current().id()));
        let _ = std::fs::remove_dir_all(&d);
        for i in 0..20 {
            let sub = d.join(format!("dir{i}"));
            std::fs::create_dir_all(&sub).unwrap();
            // incompressible content so the compressed size grows
            let mut x: u64 = 0x9E3779B97F4A7C15 ^ (i as u64 + 1);
            let data: Vec<u8> = (0..20000)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect();
            std::fs::write(sub.join("f"), data).unwrap();
        }
        d
    }

    #[test]
    fn controller_rolls_over_by_compressed_size() {
        let d = tree();
        let parts = collect(
            |ctl| {
                ctl.upload_directory("pgdata", &d, "data", &[], None)?;
                ctl.add_bytes("backup_label", b"label", "data", "backup_label", 1, 2)
            },
            Compression::Gzip,
            30000,
        );
        assert!(parts.len() > 3, "{}", parts.len());
        let mut all = Vec::new();
        for (i, (name, key, bytes)) in parts.iter().enumerate() {
            assert_eq!(name, "data");
            assert_eq!(key, &format!("p/srv/base/ID/{}", build_dest_name("data", i, Compression::Gzip)));
            let mut tar = Vec::new();
            io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&bytes[..]), &mut tar).unwrap();
            let e = entries(&tar);
            assert!(!e.is_empty(), "every part is a complete, non-empty tar");
            all.extend(e);
        }
        assert_eq!(all.len(), 1 + 20 * 2 + 1);
        assert_eq!(all.last().unwrap(), "backup_label");
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn controller_archives_per_name() {
        let d = tree();
        let parts = collect(
            |ctl| {
                ctl.upload_directory("ts", &d.join("dir1"), "16385", &[], None)?;
                ctl.upload_directory("pgdata", &d, "data", &[], None)?;
                assert!(ctl.upload_directory("x", &d.join("missing"), "data", &[], None).is_err());
                Ok(())
            },
            Compression::Zstd,
            1 << 30,
        );
        let keys: Vec<&str> = parts.iter().map(|p| p.1.as_str()).collect();
        assert_eq!(keys, ["p/srv/base/ID/16385.tar.zst", "p/srv/base/ID/data.tar.zst"]);
        for (_, _, bytes) in &parts {
            let tar = zstd::decode_all(&bytes[..]).unwrap();
            assert!(!entries(&tar).is_empty());
        }
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn dest_names() {
        assert_eq!(build_dest_name("data", 0, Compression::Zstd), "data.tar.zst");
        assert_eq!(build_dest_name("data", 1, Compression::Zstd), "data_0001.tar.zst");
        assert_eq!(build_dest_name("16385", 12, Compression::Gzip), "16385_0012.tar.gz");
        assert_eq!(build_dest_name("data", 0, Compression::None), "data.tar");
    }

    #[test]
    fn part_sizes() {
        // default 100GB: 2 * int(107374182400 / 10000)
        assert_eq!(sizes(100 << 30, None), (100 << 30, 2 * ((100u64 << 30) / 10000) as usize));
        assert_eq!(sizes(1 << 20, None), (1 << 20, MIN_CHUNK_SIZE));
        assert_eq!(sizes(1 << 20, Some(64 << 20)), (1 << 20, 64 << 20));
        let (max, part) = sizes(4 << 40, None);
        assert_eq!(max, MAX_ARCHIVE_SIZE);
        assert_eq!(part, 2 * (MAX_ARCHIVE_SIZE / 10000) as usize);
    }

    fn st(t0: SystemTime, a: u64, b: u64, parts: &[(u64, u64)]) -> UploadStats {
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        UploadStats {
            start_time: at(a),
            end_time: at(b),
            parts: parts
                .iter()
                .enumerate()
                .map(|(i, (x, y))| (i as u32 + 1, (at(*x), at(*y))))
                .collect::<BTreeMap<_, _>>(),
            size: 0,
            verified_part_sizes: vec![],
        }
    }

    #[test]
    fn statistics_like_original() {
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let up = |name: &str, s: UploadStats| Uploaded { name: name.into(), key: String::new(), stats: s };
        let uploads = vec![
            up("16385", st(t0, 100, 600, &[(100, 300), (300, 600)])),
            up("data", st(t0, 700, 1500, &[(700, 1000)])),
            up("data", st(t0, 1500, 2500, &[(1500, 2000)])),
        ];
        let v = statistics(t0, t0 + Duration::from_millis(3000), 2, &uploads);
        assert_eq!(
            crate::pyliteral::repr(&v),
            "{'total_time': 3.0, 'number_of_workers': 2, 'analysis_time': 0, \
             'analysis_time_per_item': {'16385': 0, 'data': 0}, \
             'copy_time_per_item': {'16385': 0.5, 'data': 1.8}, \
             'serialized_copy_time_per_item': {'16385': 0.5, 'data': 0.8}, \
             'copy_time': 2.4, 'serialized_copy_time': 1.6}"
        );
    }
}
