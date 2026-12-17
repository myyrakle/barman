//! Compression codecs compatible with the original barman-cloud tools.
//!
//! Writers: gzip (level 9, as Python `tarfile` `w|gz`) and zstd (multithreaded,
//! always ONE frame so the original's `decompressobj()` streaming restore can
//! read it). Readers accept everything the original writes: multi-member gzip
//! and multi-frame zstd.
//!
//! WAL files use the same codecs but the original's WAL defaults (gzip 6,
//! zstd 4, single thread; `--compression-level` semantics of
//! `barman.compression`): see [`compress_file`] / [`decompress_to_file`].
//!
//! IMPORTANT: always call [`CompressWriter::finish`]; a stream that is only
//! dropped is finished best-effort and any error is lost (truncated output).

use crate::exit::CliError;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use std::io::{self, Read, Write};

pub const ENV_ZSTD_THREADS: &str = "BARMAN_RS_ZSTD_THREADS";
pub const ENV_ZSTD_LEVEL: &str = "BARMAN_RS_ZSTD_LEVEL";
pub const DEFAULT_ZSTD_THREADS: u32 = 4;
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;
/// Python `tarfile` default `compresslevel` for `w|gz`.
pub const GZIP_TAR_LEVEL: u32 = 9;

/// Mapping of the original `cloud.py::ALLOWED_COMPRESSIONS` (extension, name).
pub const ALLOWED_COMPRESSIONS: &[(&str, &str)] =
    &[(".gz", "gzip"), (".bz2", "bzip2"), (".xz", "xz"), (".snappy", "snappy"), (".zst", "zstd"), (".lz4", "lz4")];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompressionError {
    #[error("Unsupported compression: {0}")]
    Unsupported(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Zstd,
}

impl Compression {
    /// Maps a command line compression flag (`--gzip`, `-z`, `--zstd`, ...).
    pub fn from_cli(flag: &str) -> Result<Compression, CliError> {
        match flag.trim_start_matches('-') {
            "gzip" | "z" => Ok(Compression::Gzip),
            "zstd" => Ok(Compression::Zstd),
            "bzip2" | "j" | "xz" | "snappy" | "lz4" => Err(CliError::new(format!(
                "Unsupported compression option: {flag} (only --gzip and --zstd are supported)"
            ))),
            _ => Err(CliError::new(format!("Unknown compression option: {flag}"))),
        }
    }

    /// Suffix appended to tar / WAL object keys.
    pub fn tar_suffix(&self) -> &'static str {
        match self {
            Compression::None => "",
            Compression::Gzip => ".gz",
            Compression::Zstd => ".zst",
        }
    }

    /// Same as `tar_suffix`; WAL objects use the identical mapping.
    pub fn wal_suffix(&self) -> &'static str {
        self.tar_suffix()
    }

    /// Identifies the compression from an object key, like the original
    /// `_identify_cloud_compression` (`endswith` on `ALLOWED_COMPRESSIONS`).
    pub fn from_key_suffix(key: &str) -> Result<Compression, CompressionError> {
        let name = key.rsplit('/').next().unwrap_or(key);
        for (ext, algo) in ALLOWED_COMPRESSIONS {
            if name.ends_with(ext) {
                return match *ext {
                    ".gz" => Ok(Compression::Gzip),
                    ".zst" => Ok(Compression::Zstd),
                    _ => Err(CompressionError::Unsupported(algo.to_string())),
                };
            }
        }
        Ok(Compression::None)
    }
}

fn parse_env<T: std::str::FromStr>(name: &str, default: T) -> Result<T, CliError> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(v) => v
            .trim()
            .parse::<T>()
            .map_err(|_| CliError::new(format!("Invalid value for {name}: {v:?} (expected an integer)"))),
    }
}

pub fn zstd_threads_from_env() -> Result<u32, CliError> {
    let n: u32 = parse_env(ENV_ZSTD_THREADS, DEFAULT_ZSTD_THREADS)?;
    if n > 256 {
        return Err(CliError::new(format!("Invalid value for {ENV_ZSTD_THREADS}: {n} (max 256)")));
    }
    Ok(n)
}

pub fn zstd_level_from_env() -> Result<i32, CliError> {
    let l: i32 = parse_env(ENV_ZSTD_LEVEL, DEFAULT_ZSTD_LEVEL)?;
    let range = zstd::compression_level_range();
    if !range.contains(&l) {
        return Err(CliError::new(format!(
            "Invalid value for {ENV_ZSTD_LEVEL}: {l} (allowed {}..={})",
            range.start(),
            range.end()
        )));
    }
    Ok(l)
}

enum Inner<W: Write> {
    None(W),
    Gzip(GzEncoder<W>),
    Zstd(zstd::Encoder<'static, W>),
}

/// Compressing writer. Call [`finish`](Self::finish) to terminate the stream
/// and learn about write errors. Dropping an unfinished writer finishes the
/// stream best-effort only (errors are lost, a warning is printed), so a
/// caller must never rely on Drop to produce a complete backup.
pub struct CompressWriter<W: Write> {
    inner: Option<Inner<W>>,
}

impl<W: Write> CompressWriter<W> {
    pub fn finish(mut self) -> io::Result<W> {
        match self.inner.take().expect("finished twice") {
            Inner::None(mut w) => {
                w.flush()?;
                Ok(w)
            }
            Inner::Gzip(e) => e.finish(),
            Inner::Zstd(e) => e.finish(),
        }
    }
}

impl<W: Write> CompressWriter<W> {
    /// Drops the stream without terminating it (for abandoning a failed
    /// backup; no warning). gzip may still try to write its trailer.
    pub fn abandon(mut self) {
        self.inner.take();
    }
}

impl<W: Write> Write for CompressWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.inner.as_mut().expect("finished") {
            Inner::None(w) => w.write(buf),
            Inner::Gzip(e) => e.write(buf),
            Inner::Zstd(e) => e.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self.inner.as_mut().expect("finished") {
            Inner::None(w) => w.flush(),
            Inner::Gzip(e) => e.flush(),
            Inner::Zstd(e) => e.flush(),
        }
    }
}

impl<W: Write> Drop for CompressWriter<W> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else { return };
        eprintln!("warning: compression stream dropped without finish(); output may be incomplete");
        let _ = match inner {
            Inner::None(mut w) => w.flush(),
            Inner::Gzip(e) => e.finish().map(drop),
            Inner::Zstd(e) => e.finish().map(drop),
        };
    }
}

fn build<W: Write>(
    c: Compression,
    w: W,
    gzip_level: u32,
    zstd_level: i32,
    threads: u32,
) -> Result<CompressWriter<W>, CliError> {
    let inner = match c {
        Compression::None => Inner::None(w),
        Compression::Gzip => Inner::Gzip(GzEncoder::new(w, flate2::Compression::new(gzip_level))),
        Compression::Zstd => {
            let mut e =
                zstd::Encoder::new(w, zstd_level).map_err(|e| CliError::new(format!("zstd init failed: {e}")))?;
            if threads > 0 {
                // nbWorkers > 0 still yields a single frame.
                e.multithread(threads).map_err(|e| CliError::new(format!("zstd multithread init failed: {e}")))?;
            }
            Inner::Zstd(e)
        }
    };
    Ok(CompressWriter { inner: Some(inner) })
}

/// Base-backup tar encoder: gzip level 9 (Python `tarfile` `w|gz`), zstd with
/// level/threads from `BARMAN_RS_ZSTD_LEVEL` / `BARMAN_RS_ZSTD_THREADS`.
/// Callers MUST call `finish()`.
pub fn encoder<W: Write>(c: Compression, w: W) -> Result<CompressWriter<W>, CliError> {
    let (lvl, threads) = if c == Compression::Zstd {
        (zstd_level_from_env()?, zstd_threads_from_env()?)
    } else {
        (DEFAULT_ZSTD_LEVEL, 0)
    };
    build(c, w, GZIP_TAR_LEVEL, lvl, threads)
}

/// `--compression-level` value (port of `config.parse_compression_level`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionLevel {
    Low,
    Medium,
    High,
    Int(i32),
}

impl CompressionLevel {
    /// Accepts `low`/`medium`/`high` (case-insensitive) or any integer
    /// (negative allowed, like the original).
    pub fn parse(value: &str) -> Result<CompressionLevel, CliError> {
        let v = value.to_lowercase();
        if !v.is_empty()
            && v.trim_start_matches('-').chars().all(|c| c.is_ascii_digit())
            && !v.trim_start_matches('-').is_empty()
        {
            return v
                .parse::<i32>()
                .map(CompressionLevel::Int)
                .map_err(|_| CliError::new(format!("Invalid compression level: '{value}'")));
        }
        match v.as_str() {
            "low" => Ok(CompressionLevel::Low),
            "medium" => Ok(CompressionLevel::Medium),
            "high" => Ok(CompressionLevel::High),
            _ => Err(CliError::new(format!(
                "Invalid value: '{value}' (must be one in [low, medium, high] or an acceptable integer)"
            ))),
        }
    }

    /// Resolves like `barman.compression.Compressor.__init__`: integers are
    /// clamped to the algorithm's range, names map to per-algorithm levels,
    /// no level means medium. gzip: 1..9 (1/6/9); zstd: -22..22 (1/4/9).
    pub fn resolve(level: Option<CompressionLevel>, c: Compression) -> i32 {
        let (min, max, low, med, high) = match c {
            Compression::Zstd => (-22, 22, 1, 4, 9),
            _ => (1, 9, 1, 6, 9),
        };
        match level {
            Some(CompressionLevel::Int(n)) => n.clamp(min, max),
            Some(CompressionLevel::Low) => low,
            Some(CompressionLevel::High) => high,
            Some(CompressionLevel::Medium) | None => med,
        }
    }
}

/// WAL encoder with the original's semantics: gzip default 6, zstd default 4,
/// single-threaded. Callers MUST call `finish()`.
pub fn wal_encoder<W: Write>(
    c: Compression,
    w: W,
    level: Option<CompressionLevel>,
) -> Result<CompressWriter<W>, CliError> {
    let l = CompressionLevel::resolve(level, c);
    build(c, w, l.max(0) as u32, l, 0)
}

/// Streaming decoder; reads multi-member gzip and multi-frame zstd.
pub fn decoder<R: Read + 'static>(c: Compression, r: R) -> io::Result<Box<dyn Read>> {
    Ok(match c {
        Compression::None => Box::new(r),
        Compression::Gzip => Box::new(MultiGzDecoder::new(r)),
        // zstd's Decoder reads concatenated frames by default.
        Compression::Zstd => Box::new(zstd::Decoder::new(r)?),
    })
}

/// WAL-level API: compress everything from `src` into `dst` (wal-archive).
pub fn compress_file<R: Read, W: Write>(
    c: Compression,
    mut src: R,
    dst: W,
    level: Option<CompressionLevel>,
) -> Result<W, CliError> {
    let mut w = wal_encoder(c, dst, level)?;
    io::copy(&mut src, &mut w).map_err(|e| CliError::new(format!("compression failed: {e}")))?;
    w.finish().map_err(|e| CliError::new(format!("compression failed: {e}")))
}

/// WAL-level API: decompress `src` into `dst` (wal-restore); returns bytes written.
pub fn decompress_to_file<R: Read + 'static, W: Write>(c: Compression, src: R, mut dst: W) -> io::Result<u64> {
    let mut r = decoder(c, src)?;
    io::copy(&mut r, &mut dst)
}
