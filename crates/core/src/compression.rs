//! Compression codecs compatible with the original barman-cloud tools.
//!
//! Writers: gzip (level 9, as Python `tarfile` `w|gz`) and zstd (multithreaded,
//! always ONE frame so the original's `decompressobj()` streaming restore can
//! read it). Readers accept everything the original writes: multi-member gzip
//! and multi-frame zstd.
//!
//! WAL files use the same codecs; see [`compress_file`] / [`decompress_to_file`].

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
pub const ALLOWED_COMPRESSIONS: &[(&str, &str)] = &[
    (".gz", "gzip"),
    (".bz2", "bzip2"),
    (".xz", "xz"),
    (".snappy", "snappy"),
    (".zst", "zstd"),
    (".lz4", "lz4"),
];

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

/// Compressing writer. [`finish`](Self::finish) terminates the stream and
/// reports errors; dropping it also finishes the stream, but ignores errors.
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
        match self.inner.take() {
            Some(Inner::None(mut w)) => {
                let _ = w.flush();
            }
            Some(Inner::Gzip(e)) => {
                let _ = e.finish();
            }
            Some(Inner::Zstd(e)) => {
                let _ = e.finish();
            }
            None => {}
        }
    }
}

/// Concrete-typed encoder; `level` overrides the default (gzip 9 / zstd env).
pub fn compress_writer<W: Write>(c: Compression, w: W, level: Option<i32>) -> Result<CompressWriter<W>, CliError> {
    let inner = match c {
        Compression::None => Inner::None(w),
        Compression::Gzip => {
            let lvl = match level {
                None => GZIP_TAR_LEVEL,
                Some(l) if (0..=9).contains(&l) => l as u32,
                Some(l) => return Err(CliError::new(format!("Invalid gzip compression level: {l}"))),
            };
            Inner::Gzip(GzEncoder::new(w, flate2::Compression::new(lvl)))
        }
        Compression::Zstd => {
            let threads = zstd_threads_from_env()?;
            let lvl = match level {
                Some(l) => l,
                None => zstd_level_from_env()?,
            };
            let mut e = zstd::Encoder::new(w, lvl).map_err(|e| CliError::new(format!("zstd init failed: {e}")))?;
            // nbWorkers > 0 still yields a single frame.
            e.multithread(threads)
                .map_err(|e| CliError::new(format!("zstd multithread init failed: {e}")))?;
            Inner::Zstd(e)
        }
    };
    Ok(CompressWriter { inner: Some(inner) })
}

/// Streaming encoder (tar base backups). Finishes the stream on drop.
pub fn encoder<W: Write + 'static>(c: Compression, w: W) -> Result<Box<dyn Write>, CliError> {
    Ok(Box::new(compress_writer(c, w, None)?))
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

/// WAL-level API: compress everything from `src` into `dst` (e.g. for
/// wal-archive). `level` is the `--compression-level` value if given.
pub fn compress_file<R: Read, W: Write>(c: Compression, mut src: R, dst: W, level: Option<i32>) -> Result<W, CliError> {
    let mut w = compress_writer(c, dst, level)?;
    io::copy(&mut src, &mut w).map_err(|e| CliError::new(format!("compression failed: {e}")))?;
    w.finish().map_err(|e| CliError::new(format!("compression failed: {e}")))
}

/// WAL-level API: decompress `src` into `dst` (wal-restore); returns bytes written.
pub fn decompress_to_file<R: Read + 'static, W: Write>(c: Compression, src: R, mut dst: W) -> io::Result<u64> {
    let mut r = decoder(c, src)?;
    io::copy(&mut r, &mut dst)
}
