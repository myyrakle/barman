//! WAL file names and LSN arithmetic (port of `barman/xlog.py`).
//!
//! Semantics follow the Python original; results are checked against
//! `tests/fixtures/xlog.json`, generated from real `barman.xlog`.
//!
//! Known, intentional differences from CPython:
//! * Hex classes are ASCII only (`\d` in Python also matches other Unicode
//!   decimal digits).
//! * Numbers are fixed width: LSNs are `u64` (negative or > 64-bit values that
//!   Python accepts are errors), timeline/log/segment are `u32`.
//! * `previous_segment_name`/`next_segment_name` return an error where Python
//!   would produce a malformed name (negative or 9-digit log number).
//! * `decode_history_file` is not ported (needs `WalFileInfo`/compression).

/// Default WAL segment size (16 MiB).
pub const DEFAULT_XLOG_SEG_SIZE: u64 = 1 << 24;
/// Extension used by pg_receivewal for partial WAL files.
pub const PARTIAL_EXTENSION: &str = ".partial";

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum XlogError {
    /// `BadXlogSegmentName`
    #[error("Invalid xlog segment name: {0}")]
    BadSegmentName(String),
    /// `BadXlogPrefix`
    #[error("Invalid xlog prefix: {0}")]
    BadPrefix(String),
    #[error("Invalid LSN: {0}")]
    InvalidLsn(String),
    /// `WalArchiveContentError`
    #[error("{0}")]
    WalArchiveContent(String),
    /// `CommandException`
    #[error("{0}")]
    Command(String),
    /// Python would raise `AssertionError` / `ZeroDivisionError` / produce junk.
    #[error("{0}")]
    Invalid(String),
}

type Result<T> = std::result::Result<T, XlogError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Wal,
    Partial,
    Backup,
    History,
}

struct Parsed {
    tli: u32,
    /// (log, seg); `None` for history files.
    pos: Option<(u32, u32)>,
    kind: Kind,
}

fn is_hex(s: &str, n: usize) -> bool {
    s.len() == n && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn hex(s: &str) -> u32 {
    u32::from_str_radix(s, 16).expect("validated hex")
}

/// Equivalent of `_xlog_re.match(os.path.basename(path))`.
fn parse_name(path: &str) -> Option<Parsed> {
    let base = path.rsplit('/').next().unwrap_or(path);
    // Python's `$` also matches just before a single trailing newline.
    let name = base.strip_suffix('\n').unwrap_or(base);
    if name.len() < 8 || !name.is_char_boundary(8) || !is_hex(&name[..8], 8) {
        return None;
    }
    let tli = hex(&name[..8]);
    let rest = &name[8..];
    if rest == ".history" {
        return Some(Parsed { tli, pos: None, kind: Kind::History });
    }
    if rest.len() < 16 || !rest.is_char_boundary(16) || !is_hex(&rest[..16], 16) {
        return None;
    }
    let pos = Some((hex(&rest[..8]), hex(&rest[8..16])));
    let suffix = &rest[16..];
    let kind = if suffix.is_empty() {
        Kind::Wal
    } else if suffix == PARTIAL_EXTENSION {
        Kind::Partial
    } else if let Some(off) = suffix
        .strip_prefix('.')
        .and_then(|s| s.strip_suffix(".backup"))
    {
        if !is_hex(off, 8) {
            return None;
        }
        Kind::Backup
    } else {
        return None;
    };
    Some(Parsed { tli, pos, kind })
}

fn kind_of(path: &str) -> Option<Kind> {
    parse_name(path).map(|p| p.kind)
}

/// WAL segment, `.backup` or `.history` file (full path or file name).
pub fn is_any_xlog_file(path: &str) -> bool {
    parse_name(path).is_some()
}
pub fn is_history_file(path: &str) -> bool {
    kind_of(path) == Some(Kind::History)
}
pub fn is_backup_file(path: &str) -> bool {
    kind_of(path) == Some(Kind::Backup)
}
pub fn is_partial_file(path: &str) -> bool {
    kind_of(path) == Some(Kind::Partial)
}
/// Regular WAL segment (no `.partial`/`.backup`/`.history`).
pub fn is_wal_file(path: &str) -> bool {
    kind_of(path) == Some(Kind::Wal)
}

/// `(timeline, log, seg)`; `log`/`seg` are `None` for history files.
pub fn decode_segment_name(path: &str) -> Result<(u32, Option<u32>, Option<u32>)> {
    let name = path.rsplit('/').next().unwrap_or(path);
    match parse_name(path) {
        Some(p) => Ok((p.tli, p.pos.map(|x| x.0), p.pos.map(|x| x.1))),
        None => Err(XlogError::BadSegmentName(name.to_string())),
    }
}

fn decode_wal_position(path: &str) -> Result<(u32, u32, u32)> {
    match decode_segment_name(path)? {
        (t, Some(l), Some(s)) => Ok((t, l, s)),
        // Python would fail unpacking/arithmetic on None.
        _ => Err(XlogError::Invalid(format!("{path} is not a WAL segment name"))),
    }
}

pub fn encode_segment_name(tli: u32, log: u32, seg: u32) -> String {
    format!("{tli:08X}{log:08X}{seg:08X}")
}

pub fn encode_history_file_name(tli: u32) -> String {
    format!("{tli:08X}.history")
}

fn check_size(size: u64) -> Result<u64> {
    if size == 0 {
        Err(XlogError::Invalid("xlog segment size must not be zero".into()))
    } else {
        Ok(size)
    }
}

/// Number of XLOG segments per XLOG file (`0xFFFFFFFF // size`).
pub fn xlog_segments_per_file(xlog_segment_size: u64) -> Result<u64> {
    Ok(0xFFFF_FFFF / check_size(xlog_segment_size)?)
}

pub fn xlog_segment_mask(xlog_segment_size: u64) -> Result<u64> {
    Ok(xlog_segment_size * xlog_segments_per_file(xlog_segment_size)?)
}

/// Lazy sequence of segment names (see [`generate_segment_names`]).
#[derive(Debug, Clone)]
pub struct SegmentNames {
    tli: u32,
    end: Option<(u32, u32)>,
    per_file: u64,
    skip_last: bool,
    log: u64,
    seg: u64,
}

impl Iterator for SegmentNames {
    type Item = String;
    fn next(&mut self) -> Option<String> {
        if let Some((el, es)) = self.end {
            let (el, es) = (el as u64, es as u64);
            if !(self.log < el || (self.log == el && self.seg <= es)) {
                return None;
            }
        }
        let name = format!("{:08X}{:08X}{:08X}", self.tli, self.log, self.seg);
        self.seg += 1;
        if self.seg > self.per_file || (self.skip_last && self.seg == self.per_file) {
            self.seg = 0;
            self.log += 1;
        }
        Some(name)
    }
}

/// Sequence of segment names from `begin` (to `end` inclusive, else endless).
/// `version` is the PostgreSQL version as integer (e.g. 90301); below 90300 the
/// last segment of each file is skipped. Without a segment size every possible
/// name is generated (`0x7FFFF` segments per file), as in the original.
pub fn generate_segment_names(
    begin: &str,
    end: Option<&str>,
    version: Option<u32>,
    xlog_segment_size: Option<u64>,
) -> Result<SegmentNames> {
    let (tli, log, seg) = decode_wal_position(begin)?;
    let end = match end {
        Some(e) => {
            let (etli, elog, eseg) = decode_wal_position(e)?;
            if etli != tli {
                return Err(XlogError::Invalid(format!(
                    "Begin segment ({begin}) and end segment ({e}) must have the same timeline part"
                )));
            }
            Some((elog, eseg))
        }
        None => None,
    };
    let per_file = match xlog_segment_size {
        Some(s) if s != 0 => xlog_segments_per_file(s)?,
        _ => 0x7FFFF,
    };
    Ok(SegmentNames {
        tli,
        end,
        per_file,
        skip_last: version.is_some_and(|v| v < 90300),
        log: log as u64,
        seg: seg as u64,
    })
}

pub fn previous_segment_name(segment: &str, xlog_segment_size: u64) -> Result<String> {
    let (tli, log, seg) = decode_wal_position(segment)?;
    let per_file = xlog_segments_per_file(xlog_segment_size)?;
    let (plog, pseg) = if seg == 0 {
        let l = log.checked_sub(1).ok_or_else(|| {
            XlogError::Invalid(format!("no segment precedes {segment}"))
        })?;
        (l, per_file as u32)
    } else {
        (log, seg - 1)
    };
    Ok(encode_segment_name(tli, plog, pseg))
}

pub fn next_segment_name(segment: &str, xlog_segment_size: u64) -> Result<String> {
    let (tli, log, seg) = decode_wal_position(segment)?;
    let per_file = xlog_segments_per_file(xlog_segment_size)?;
    let (nlog, nseg) = if seg as u64 == per_file {
        let l = log.checked_add(1).ok_or_else(|| {
            XlogError::Invalid(format!("no segment follows {segment}"))
        })?;
        (l, 0)
    } else {
        (log, seg + 1)
    };
    Ok(encode_segment_name(tli, nlog, nseg))
}

/// Directory (object key prefix) of a WAL: `<tli><log>`; "" for history files.
pub fn hash_dir(path: &str) -> Result<String> {
    let (tli, log, _) = decode_segment_name(path)?;
    Ok(match log {
        Some(l) => format!("{tli:08X}{l:08X}"),
        None => String::new(),
    })
}

/// `(timeline, log)` from a hash dir prefix.
pub fn decode_hash_dir(hash_dir: &str) -> Result<(u32, u32)> {
    // Python's `$` accepts one trailing newline.
    let h = hash_dir.strip_suffix('\n').unwrap_or(hash_dir);
    if is_hex(h, 16) {
        Ok((hex(&h[..8]), hex(&h[8..])))
    } else {
        Err(XlogError::BadPrefix(hash_dir.to_string()))
    }
}

/// Emulates `int(s, 16)` for the accepted subset (no negatives).
fn py_int16(s: &str) -> Option<u128> {
    let t = s.trim();
    let t = t.strip_prefix('+').unwrap_or(t);
    let (t, prefixed) = match t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
        Some(r) => (r, true),
        None => (t, false),
    };
    // one underscore allowed after the prefix and between digits
    let t = if prefixed { t.strip_prefix('_').unwrap_or(t) } else { t };
    if t.is_empty() || t.starts_with('_') || t.ends_with('_') || t.contains("__") {
        return None;
    }
    let mut v: u128 = 0;
    for c in t.chars().filter(|c| *c != '_') {
        v = v.checked_mul(16)?.checked_add(c.to_digit(16)? as u128)?;
    }
    Some(v)
}

/// `"X/Y"` to numeric LSN.
pub fn parse_lsn(lsn_string: &str) -> Result<u64> {
    let bad = || XlogError::InvalidLsn(lsn_string.to_string());
    let parts: Vec<&str> = lsn_string.split('/').collect();
    if parts.len() != 2 {
        return Err(bad());
    }
    let hi = py_int16(parts[0]).ok_or_else(bad)?;
    let lo = py_int16(parts[1]).ok_or_else(bad)?;
    let v = (hi << 32).checked_add(lo).ok_or_else(bad)?;
    u64::try_from(v).map_err(|_| bad())
}

/// Difference in bytes of two LSN strings (`None` if either is `None`).
pub fn diff_lsn(a: Option<&str>, b: Option<&str>) -> Result<Option<i128>> {
    match (a, b) {
        (Some(a), Some(b)) => Ok(Some(parse_lsn(a)? as i128 - parse_lsn(b)? as i128)),
        _ => Ok(None),
    }
}

pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// `pg_walfile_name_offset`: `(file_name, file_offset)`.
pub fn location_to_xlogfile_name_offset(
    location: &str,
    timeline: u32,
    xlog_segment_size: u64,
) -> Result<(String, u64)> {
    let lsn = parse_lsn(location)?;
    let log = (lsn >> 32) as u32;
    let seg = ((lsn & xlog_segment_mask(xlog_segment_size)?) / xlog_segment_size) as u32;
    let offset = lsn & (xlog_segment_size - 1);
    Ok((encode_segment_name(timeline, log, seg), offset))
}

/// Inverse of [`location_to_xlogfile_name_offset`].
pub fn location_from_xlogfile_name_offset(
    file_name: &str,
    file_offset: u64,
    xlog_segment_size: u64,
) -> Result<String> {
    let (_, log, seg) = decode_wal_position(file_name)?;
    let loc = ((log as u64) << 32) + seg as u64 * xlog_segment_size + file_offset;
    Ok(format_lsn(loc))
}

/// Pre-flight check of a WAL archive's content before archiving from
/// `timeline` (`None`: archive must be empty). `existing_wals` are file names
/// (or paths) found in the archive.
pub fn check_archive_usable<S: AsRef<str>>(
    existing_wals: &[S],
    timeline: Option<i64>,
) -> Result<()> {
    let Some(timeline) = timeline else {
        return if existing_wals.is_empty() {
            Ok(())
        } else {
            Err(XlogError::WalArchiveContent("Expected empty archive".into()))
        };
    };
    if timeline < 1 {
        return Err(XlogError::Command(format!(
            "Cannot check WAL archive with malformed timeline {timeline}"
        )));
    }
    let mut unexpected = 0usize;
    for wal in existing_wals {
        let wal = wal.as_ref();
        let p = parse_name(wal).ok_or_else(|| {
            XlogError::WalArchiveContent(format!("Unexpected file {wal} found in WAL archive"))
        })?;
        if timeline <= p.tli as i64 {
            unexpected += 1;
        }
    }
    if unexpected > 0 {
        return Err(XlogError::WalArchiveContent(format!(
            "Found {unexpected} file{} in WAL archive equal to or newer than timeline {timeline}",
            if unexpected > 1 { "s" } else { "" }
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basics() {
        assert!(is_wal_file("000000010000000A000000FF"));
        assert!(is_partial_file("000000010000000A000000FF.partial"));
        assert!(is_history_file("/x/00000002.history"));
        assert!(is_backup_file("000000010000000A00000028.00000028.backup"));
        assert!(!is_any_xlog_file("backup.info"));
        assert_eq!(hash_dir("000000010000000A000000FF").unwrap(), "000000010000000A");
        assert_eq!(hash_dir("00000002.history").unwrap(), "");
        assert_eq!(parse_lsn("2/82000168").unwrap(), 0x2_8200_0168);
        assert_eq!(format_lsn(0x2_8200_0168), "2/82000168");
        assert_eq!(
            location_to_xlogfile_name_offset("0/16000028", 1, DEFAULT_XLOG_SEG_SIZE).unwrap(),
            ("000000010000000000000016".to_string(), 0x28)
        );
    }
}
