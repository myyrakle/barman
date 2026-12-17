//! `backup.info` catalog records (port of barman 3.21 `infofile.BackupInfo`).
//!
//! The file is `name=value` lines, one per `Field`, sorted by field name. Values
//! are kept as the raw (stripped) strings read from the file, so load -> save is
//! byte-identical and unknown keys written by a newer barman survive a rewrite.
//! Typed views are computed on access.
//!
//! What is mirrored from the original:
//! * `save` writes every known field (absent ones as their Python default,
//!   `None` otherwise) plus preserved unknown keys, all sorted by name;
//!   `backup_name`/`snapshots_info` are omitted while `None` (`_hide_if_null`).
//! * `load` skips blank lines and lines whose right-stripped text starts with
//!   `#`, splits on the first `=`, strips both sides, maps `None` to null and
//!   validates typed fields like the Python `load=` functions do (an invalid
//!   value is an error, as in Python).
//! * `to_show_json` is `BackupInfo.to_json()`: what
//!   `barman-cloud-backup-show/list --format json` print per backup, with the
//!   same key order.
//!
//! Known differences: Python refuses unknown keys on load (it exits), we keep
//! them (they are not part of the JSON, like Python's `items()`);
//! `snapshots_info` is rendered from its literal dict instead of going through
//! the cloud provider snapshot classes; int fields are limited to `i64`;
//! timestamps accept the `str(datetime)`/ISO spellings, not every dateutil one.

use std::collections::BTreeMap;

use chrono::{
    DateTime, Datelike, FixedOffset, Local, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike,
};
use serde_json::{Map, Number, Value};

use crate::pyliteral::{self, PyValue};
use crate::xlog::DEFAULT_XLOG_SEG_SIZE;

pub const STATUS_EMPTY: &str = "EMPTY";
pub const STATUS_STARTED: &str = "STARTED";
pub const STATUS_FAILED: &str = "FAILED";
pub const STATUS_WAITING_FOR_WALS: &str = "WAITING_FOR_WALS";
pub const STATUS_DONE: &str = "DONE";
pub const STATUS_SYNCING: &str = "SYNCING";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tablespace {
    pub name: String,
    pub oid: i64,
    pub location: String,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid line {0}")]
    InvalidLine(String),
    #[error("unknown backup.info field '{0}'")]
    UnknownField(String),
    #[error("invalid value for field '{field}': {value:?}: {msg}")]
    InvalidValue {
        field: String,
        value: String,
        msg: String,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// How a field is loaded (`load=`), dumped (`dump=`) and shown in `to_json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Plain string, no load/dump function.
    Str,
    /// `load=int`.
    Int,
    /// `load=load_datetime_tz`; JSON shows `ctime()` plus an `_iso` field.
    Time,
    /// `load_tablespace_list` / `output_tablespace_list`; JSON list of lists.
    Tablespaces,
    /// `ast.literal_eval` / `null_repr`, overridden in `to_dict` by the object.
    LiteralTop,
    /// `ast.literal_eval` / `null_repr`, JSON shows the dumped repr string.
    LiteralDumped,
    /// `load_snapshots_info` / `output_snapshots_info` (dict literal).
    Snapshots,
    /// `load_backup_ids` / `dump_backup_ids` (comma separated).
    Ids,
}

/// All `BackupInfo` fields, sorted by name (Python sorts `inspect.getmembers`).
const FIELDS: &[(&str, Kind)] = &[
    ("backup_label", Kind::LiteralDumped),
    ("backup_name", Kind::Str),
    ("begin_offset", Kind::Int),
    ("begin_time", Kind::Time),
    ("begin_wal", Kind::Str),
    ("begin_xlog", Kind::Str),
    ("children_backup_ids", Kind::Ids),
    ("cluster_size", Kind::Int),
    ("compression", Kind::Str),
    ("config_file", Kind::Str),
    ("copy_stats", Kind::LiteralTop),
    ("data_checksums", Kind::Str),
    ("deduplicated_size", Kind::Int),
    ("encryption", Kind::Str),
    ("end_offset", Kind::Int),
    ("end_time", Kind::Time),
    ("end_wal", Kind::Str),
    ("end_xlog", Kind::Str),
    ("error", Kind::Str),
    ("hba_file", Kind::Str),
    ("ident_file", Kind::Str),
    ("included_files", Kind::LiteralTop),
    ("mode", Kind::Str),
    ("parent_backup_id", Kind::Str),
    ("pgdata", Kind::Str),
    ("server_name", Kind::Str),
    ("size", Kind::Int),
    ("snapshots_info", Kind::Snapshots),
    ("status", Kind::Str),
    ("summarize_wal", Kind::Str),
    ("systemid", Kind::Str),
    ("tablespaces", Kind::Tablespaces),
    ("timeline", Kind::Int),
    ("version", Kind::Int),
    ("whpg_dbid", Kind::Int),
    ("whpg_version", Kind::Int),
    ("xlog_segment_size", Kind::Int),
];

/// `_hide_if_null`.
const HIDE_IF_NULL: &[&str] = &["backup_name", "snapshots_info"];

fn kind_of(name: &str) -> Option<Kind> {
    FIELDS.iter().find(|(n, _)| *n == name).map(|(_, k)| *k)
}

/// Python default of a field, already dumped (`Field(default=...)`).
fn default_of(name: &str) -> Option<String> {
    match name {
        "status" => Some(STATUS_EMPTY.to_string()),
        "xlog_segment_size" => Some(DEFAULT_XLOG_SEG_SIZE.to_string()),
        _ => None,
    }
}

/// A value for [`BackupInfo::set`], converted with the field's `dump` rules.
#[derive(Debug, Clone)]
pub enum SetValue {
    None,
    Str(String),
    Py(PyValue),
    Time(DateTime<FixedOffset>),
    Tablespaces(Vec<Tablespace>),
    Ids(Vec<String>),
}

impl From<&str> for SetValue {
    fn from(v: &str) -> Self {
        SetValue::Str(v.to_string())
    }
}
impl From<String> for SetValue {
    fn from(v: String) -> Self {
        SetValue::Str(v)
    }
}
impl From<i64> for SetValue {
    fn from(v: i64) -> Self {
        SetValue::Py(PyValue::Int(v))
    }
}
impl From<PyValue> for SetValue {
    fn from(v: PyValue) -> Self {
        SetValue::Py(v)
    }
}
impl From<DateTime<FixedOffset>> for SetValue {
    fn from(v: DateTime<FixedOffset>) -> Self {
        SetValue::Time(v)
    }
}
impl From<Vec<Tablespace>> for SetValue {
    fn from(v: Vec<Tablespace>) -> Self {
        SetValue::Tablespaces(v)
    }
}
impl From<Vec<String>> for SetValue {
    fn from(v: Vec<String>) -> Self {
        SetValue::Ids(v)
    }
}
impl<T: Into<SetValue>> From<Option<T>> for SetValue {
    fn from(v: Option<T>) -> Self {
        v.map_or(SetValue::None, Into::into)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BackupInfo {
    backup_id: String,
    /// Raw stripped values by name; `None` is the literal `None`. Absent known
    /// fields take their Python default.
    fields: BTreeMap<String, Option<String>>,
}

impl BackupInfo {
    /// `BackupInfo(backup_id)` with every field at its default.
    pub fn new(backup_id: &str) -> Self {
        BackupInfo {
            backup_id: backup_id.to_string(),
            fields: BTreeMap::new(),
        }
    }

    /// `BackupInfo(backup_id).load(file_object=...)`.
    pub fn load(backup_id: &str, text: &str) -> Result<Self> {
        let mut info = Self::new(backup_id);
        for line in text.split_inclusive('\n') {
            if line.chars().all(py_isspace) || py_rstrip(line).starts_with('#') {
                continue;
            }
            let (name, value) = line
                .split_once('=')
                .ok_or_else(|| Error::InvalidLine(py_strip(line).to_string()))?;
            let (name, value) = (py_strip(name), py_strip(value));
            let value = if value == "None" {
                None
            } else {
                Some(value.to_string())
            };
            if let (Some(kind), Some(v)) = (kind_of(name), &value) {
                validate(name, kind, v)?;
            }
            info.fields.insert(name.to_string(), value);
        }
        Ok(info)
    }

    /// `save(file_object=...)` output.
    pub fn save(&self) -> String {
        let mut out = String::new();
        for (name, value) in self.all_raw() {
            if value.is_none() && HIDE_IF_NULL.contains(&name) {
                continue;
            }
            out.push_str(name);
            out.push('=');
            out.push_str(value.as_deref().unwrap_or("None"));
            out.push('\n');
        }
        out
    }

    /// Every known field plus preserved unknown keys, sorted by name.
    fn all_raw(&self) -> Vec<(&str, Option<String>)> {
        let mut names: Vec<&str> = FIELDS.iter().map(|(n, _)| *n).collect();
        names.extend(
            self.fields
                .keys()
                .map(String::as_str)
                .filter(|n| kind_of(n).is_none()),
        );
        names.sort_unstable();
        names
            .into_iter()
            .map(|n| (n, self.raw_or_default(n)))
            .collect()
    }

    fn raw_or_default(&self, name: &str) -> Option<String> {
        match self.fields.get(name) {
            Some(v) => v.clone(),
            None => default_of(name),
        }
    }

    /// Raw stored value (after the default): `None` when it is `None`.
    pub fn raw(&self, name: &str) -> Option<String> {
        self.raw_or_default(name)
    }

    /// Sets a raw value as it will appear in the file (`None` writes `None`).
    pub fn set_raw(&mut self, name: &str, value: Option<String>) {
        self.fields.insert(name.to_string(), value);
    }

    /// `setattr(info, name, value)`: the value is dumped like Python's `save`
    /// would (`str()` for plain fields, `null_repr`, tablespace and id-list
    /// dumpers for the others).
    ///
    /// Only known fields are accepted (Python raises `AttributeError`, and an
    /// unknown key makes barman's `load` exit), and the dumped value must load
    /// back through the field's `load=` function (e.g. `timeline` must be an
    /// int). Nothing is changed on error. Use [`Self::set_raw`] to bypass.
    pub fn set(&mut self, name: &str, value: impl Into<SetValue>) -> Result<()> {
        let kind = kind_of(name).ok_or_else(|| Error::UnknownField(name.to_string()))?;
        let raw = dump(kind, value.into());
        if let Some(v) = &raw {
            validate(name, kind, v)?;
        }
        self.fields.insert(name.to_string(), raw);
        Ok(())
    }

    pub fn backup_id(&self) -> &str {
        &self.backup_id
    }

    fn str_field(&self, name: &str) -> Option<&str> {
        match self.fields.get(name) {
            Some(v) => v.as_deref(),
            None if name == "status" => Some(STATUS_EMPTY),
            None => None,
        }
    }

    fn int_field(&self, name: &str) -> Result<Option<i64>> {
        self.raw_or_default(name)
            .map(|v| parse_int(name, &v))
            .transpose()
    }

    fn time_field(&self, name: &str) -> Result<Option<DateTime<FixedOffset>>> {
        self.fields
            .get(name)
            .cloned()
            .flatten()
            .map(|v| parse_time(name, &v))
            .transpose()
    }

    /// `ast.literal_eval` of a literal field (`copy_stats`, `included_files`, ...).
    pub fn literal(&self, name: &str) -> Result<Option<PyValue>> {
        self.fields
            .get(name)
            .cloned()
            .flatten()
            .map(|v| parse_literal(name, &v))
            .transpose()
    }

    pub fn status(&self) -> Option<&str> {
        self.str_field("status")
    }
    pub fn begin_wal(&self) -> Option<&str> {
        self.str_field("begin_wal")
    }
    pub fn end_wal(&self) -> Option<&str> {
        self.str_field("end_wal")
    }
    pub fn begin_xlog(&self) -> Option<&str> {
        self.str_field("begin_xlog")
    }
    pub fn end_xlog(&self) -> Option<&str> {
        self.str_field("end_xlog")
    }
    pub fn backup_name(&self) -> Option<&str> {
        self.str_field("backup_name")
    }
    pub fn systemid(&self) -> Option<&str> {
        self.str_field("systemid")
    }
    pub fn compression(&self) -> Option<&str> {
        self.str_field("compression")
    }
    pub fn encryption(&self) -> Option<&str> {
        self.str_field("encryption")
    }
    pub fn pgdata(&self) -> Option<&str> {
        self.str_field("pgdata")
    }
    pub fn error(&self) -> Option<&str> {
        self.str_field("error")
    }
    pub fn server_name(&self) -> Option<&str> {
        self.str_field("server_name")
    }
    pub fn mode(&self) -> Option<&str> {
        self.str_field("mode")
    }
    pub fn parent_backup_id(&self) -> Option<&str> {
        self.str_field("parent_backup_id")
    }
    pub fn timeline(&self) -> Result<Option<i64>> {
        self.int_field("timeline")
    }
    pub fn version(&self) -> Result<Option<i64>> {
        self.int_field("version")
    }
    pub fn size(&self) -> Result<Option<i64>> {
        self.int_field("size")
    }
    pub fn begin_offset(&self) -> Result<Option<i64>> {
        self.int_field("begin_offset")
    }
    pub fn end_offset(&self) -> Result<Option<i64>> {
        self.int_field("end_offset")
    }
    pub fn cluster_size(&self) -> Result<Option<i64>> {
        self.int_field("cluster_size")
    }
    pub fn deduplicated_size(&self) -> Result<Option<i64>> {
        self.int_field("deduplicated_size")
    }
    pub fn whpg_dbid(&self) -> Result<Option<i64>> {
        self.int_field("whpg_dbid")
    }
    pub fn whpg_version(&self) -> Result<Option<i64>> {
        self.int_field("whpg_version")
    }
    pub fn data_checksums(&self) -> Option<&str> {
        self.str_field("data_checksums")
    }
    pub fn summarize_wal(&self) -> Option<&str> {
        self.str_field("summarize_wal")
    }
    /// Defaults to 16 MiB when absent (Python `Field` default).
    pub fn xlog_segment_size(&self) -> Result<Option<i64>> {
        self.int_field("xlog_segment_size")
    }
    pub fn begin_time(&self) -> Result<Option<DateTime<FixedOffset>>> {
        self.time_field("begin_time")
    }
    pub fn end_time(&self) -> Result<Option<DateTime<FixedOffset>>> {
        self.time_field("end_time")
    }
    pub fn backup_label(&self) -> Result<Option<String>> {
        Ok(match self.literal("backup_label")? {
            Some(PyValue::Str(s)) => Some(s),
            Some(PyValue::None) | None => None,
            Some(other) => {
                return Err(invalid(
                    "backup_label",
                    &pyliteral::repr(&other),
                    "not a string",
                ))
            }
        })
    }
    /// `load_backup_ids`: empty -> None.
    pub fn children_backup_ids(&self) -> Option<Vec<String>> {
        self.str_field("children_backup_ids")
            .filter(|s| !s.is_empty())
            .map(|s| s.split(',').map(str::to_string).collect())
    }
    /// `load_tablespace_list`: an empty list is None.
    pub fn tablespaces(&self) -> Result<Option<Vec<Tablespace>>> {
        let Some(raw) = self.fields.get("tablespaces").cloned().flatten() else {
            return Ok(None);
        };
        let items = tablespace_items(&raw)?;
        let Some(items) = items else { return Ok(None) };
        items
            .into_iter()
            .map(|t| match t.as_slice() {
                [PyValue::Str(name), PyValue::Int(oid), PyValue::Str(location)] => Ok(Tablespace {
                    name: name.clone(),
                    oid: *oid,
                    location: location.clone(),
                }),
                _ => Err(invalid("tablespaces", &raw, "unexpected tablespace item")),
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    /// `BackupInfo.to_json()`.
    pub fn to_show_json(&self) -> Value {
        let mut m = Map::new();
        let mut iso: Vec<(String, String)> = vec![];
        for (name, kind) in FIELDS {
            let raw = self.raw_or_default(name);
            if raw.is_none() && HIDE_IF_NULL.contains(name) {
                continue;
            }
            let v = match (raw, kind) {
                (None, _) => Value::Null,
                (Some(r), Kind::Str) => Value::String(r),
                (Some(r), Kind::Int) => parse_int(name, &r)
                    .map(|i| Value::Number(i.into()))
                    .unwrap_or(Value::Null),
                (Some(r), Kind::Time) => match parse_time(name, &r) {
                    Ok(t) => {
                        iso.push((format!("{name}_iso"), py_isoformat(&t)));
                        Value::String(py_ctime(&t))
                    }
                    Err(_) => Value::Null,
                },
                (Some(r), Kind::Tablespaces) => match tablespace_items(&r) {
                    Ok(Some(items)) => Value::Array(
                        items
                            .iter()
                            .map(|t| Value::Array(t.iter().map(py_to_json).collect()))
                            .collect(),
                    ),
                    _ => Value::Null,
                },
                (Some(r), Kind::LiteralTop | Kind::Snapshots) => parse_literal(name, &r)
                    .map(|v| py_to_json(&v))
                    .unwrap_or(Value::Null),
                (Some(r), Kind::LiteralDumped) => match parse_literal(name, &r) {
                    Ok(v) if py_truthy(&v) => Value::String(pyliteral::repr(&v)),
                    _ => Value::Null,
                },
                (Some(r), Kind::Ids) if r.is_empty() => Value::Null,
                (Some(r), Kind::Ids) => Value::String(r),
            };
            m.insert(name.to_string(), v);
        }
        m.insert("backup_id".into(), Value::String(self.backup_id.clone()));
        for (k, v) in iso {
            m.insert(k, Value::String(v));
        }
        Value::Object(m)
    }
}

// ------------------------------------------------------------- dump / load

fn dump(kind: Kind, v: SetValue) -> Option<String> {
    match (kind, v) {
        (_, SetValue::None) | (_, SetValue::Py(PyValue::None)) => None,
        (Kind::LiteralTop | Kind::LiteralDumped | Kind::Snapshots, SetValue::Str(s)) => {
            null_repr(&PyValue::Str(s))
        }
        (Kind::LiteralTop | Kind::LiteralDumped | Kind::Snapshots, SetValue::Py(v)) => {
            null_repr(&v)
        }
        (Kind::Tablespaces, SetValue::Py(PyValue::List(items))) => {
            let tuples = items
                .into_iter()
                .map(|i| match i {
                    PyValue::List(x) => PyValue::Tuple(x),
                    other => other,
                })
                .collect();
            null_repr(&PyValue::List(tuples))
        }
        (_, SetValue::Tablespaces(ts)) => null_repr(&PyValue::List(
            ts.into_iter()
                .map(|t| {
                    PyValue::Tuple(vec![
                        PyValue::Str(t.name),
                        PyValue::Int(t.oid),
                        PyValue::Str(t.location),
                    ])
                })
                .collect(),
        )),
        (_, SetValue::Ids(ids)) => (!ids.is_empty()).then(|| ids.join(",")),
        (Kind::Ids, SetValue::Py(PyValue::List(ids))) => {
            let ids: Vec<String> = ids.iter().map(py_str).collect();
            (!ids.is_empty()).then(|| ids.join(","))
        }
        (_, SetValue::Str(s)) => Some(s),
        (_, SetValue::Time(t)) => Some(py_str_datetime(&t)),
        (_, SetValue::Py(v)) => Some(py_str(&v)),
    }
}

/// Python `str()` of a literal value.
fn py_str(v: &PyValue) -> String {
    match v {
        PyValue::Str(s) => s.clone(),
        other => pyliteral::repr(other),
    }
}

fn py_truthy(v: &PyValue) -> bool {
    match v {
        PyValue::None => false,
        PyValue::Bool(b) => *b,
        PyValue::Int(i) => *i != 0,
        PyValue::Float(f) => *f != 0.0,
        PyValue::Str(s) => !s.is_empty(),
        PyValue::List(x) | PyValue::Tuple(x) => !x.is_empty(),
        PyValue::Dict(x) => !x.is_empty(),
    }
}

/// `null_repr`: `repr(obj) if obj else None`.
fn null_repr(v: &PyValue) -> Option<String> {
    py_truthy(v).then(|| pyliteral::repr(v))
}

fn invalid(field: &str, value: &str, msg: impl ToString) -> Error {
    Error::InvalidValue {
        field: field.to_string(),
        value: value.to_string(),
        msg: msg.to_string(),
    }
}

/// Runs the Python `load=` function of a field to reject what Python rejects.
fn validate(name: &str, kind: Kind, v: &str) -> Result<()> {
    match kind {
        Kind::Str | Kind::Ids => Ok(()),
        Kind::Int => parse_int(name, v).map(drop),
        Kind::Time => parse_time(name, v).map(drop),
        Kind::Tablespaces => tablespace_items(v).map(drop),
        Kind::LiteralTop | Kind::LiteralDumped | Kind::Snapshots => {
            parse_literal(name, v).map(drop)
        }
    }
}

fn parse_literal(name: &str, v: &str) -> Result<PyValue> {
    pyliteral::parse(v).map_err(|e| invalid(name, v, e))
}

/// `[Tablespace._make(item) for item in literal_eval(s)]`, None when falsy.
fn tablespace_items(v: &str) -> Result<Option<Vec<Vec<PyValue>>>> {
    let parsed = parse_literal("tablespaces", v)?;
    if !py_truthy(&parsed) {
        return Ok(None);
    }
    let items = match parsed {
        PyValue::List(x) | PyValue::Tuple(x) => x,
        _ => return Err(invalid("tablespaces", v, "not a list")),
    };
    items
        .into_iter()
        .map(|i| match i {
            PyValue::List(x) | PyValue::Tuple(x) if x.len() == 3 => Ok(x),
            _ => Err(invalid(
                "tablespaces",
                v,
                "tablespace item is not a 3-tuple",
            )),
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

/// Python `int(str)` for base-10 text (sign, digits, single underscores).
fn parse_int(name: &str, v: &str) -> Result<i64> {
    let err = || invalid(name, v, "invalid literal for int() with base 10");
    let s = py_strip(v);
    let (neg, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
        || !digits.chars().all(|c| c.is_ascii_digit() || c == '_')
    {
        return Err(err());
    }
    let clean: String = digits.chars().filter(|c| *c != '_').collect();
    let n: i64 = clean.parse().map_err(|_| err())?;
    Ok(if neg { -n } else { n })
}

// ------------------------------------------------------------- datetimes

/// `load_datetime_tz`: `YYYY-MM-DD[ T]HH:MM[:SS[.ffffff]][Z|±HH[:MM]|±HHMM]`;
/// naive values get the local timezone (dateutil `tzlocal()`).
pub fn parse_time(name: &str, v: &str) -> Result<DateTime<FixedOffset>> {
    let err = |m: &str| invalid(name, v, m);
    let s = py_strip(v);
    let b = s.as_bytes();
    let num = |from: usize, len: usize| -> Option<u32> {
        let t = s.get(from..from + len)?;
        t.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| t.parse().ok())
            .flatten()
    };
    let (y, mo, d) = match (num(0, 4), b.get(4), num(5, 2), b.get(7), num(8, 2)) {
        (Some(y), Some(b'-'), Some(mo), Some(b'-'), Some(d)) => (y, mo, d),
        _ => return Err(err("bad date")),
    };
    if !matches!(b.get(10), Some(b' ' | b'T')) {
        return Err(err("bad date/time separator"));
    }
    let (h, mi) = match (num(11, 2), b.get(13), num(14, 2)) {
        (Some(h), Some(b':'), Some(mi)) => (h, mi),
        _ => return Err(err("bad time")),
    };
    let mut i = 16;
    let mut sec = 0;
    let mut micro = 0;
    if b.get(i) == Some(&b':') {
        sec = num(i + 1, 2).ok_or_else(|| err("bad seconds"))?;
        i += 3;
        if b.get(i) == Some(&b'.') {
            let start = i + 1;
            let mut end = start;
            while b.get(end).is_some_and(u8::is_ascii_digit) {
                end += 1;
            }
            if end == start {
                return Err(err("bad fraction"));
            }
            // dateutil: ljust(6, "0")[:6]
            let mut frac: String = s[start..end].chars().take(6).collect();
            while frac.len() < 6 {
                frac.push('0');
            }
            micro = frac.parse().map_err(|_| err("bad fraction"))?;
            i = end;
        }
    }
    let naive = NaiveDate::from_ymd_opt(y as i32, mo, d)
        .and_then(|date| NaiveTime::from_hms_micro_opt(h, mi, sec, micro).map(|t| date.and_time(t)))
        .ok_or_else(|| err("date/time out of range"))?;
    let rest = &s[i..];
    let offset = match rest {
        "" => return Ok(local_datetime(naive)),
        "Z" => 0,
        _ => {
            let sign = match rest.as_bytes()[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return Err(err("bad timezone")),
            };
            let t = &rest[1..];
            let (hh, mm) = match t.len() {
                2 => (t, "00"),
                4 => (&t[..2], &t[2..]),
                5 if t.as_bytes()[2] == b':' => (&t[..2], &t[3..]),
                _ => return Err(err("bad timezone")),
            };
            let p = |x: &str| {
                x.bytes()
                    .all(|c| c.is_ascii_digit())
                    .then(|| x.parse::<i32>().ok())
                    .flatten()
            };
            let (hh, mm) = p(hh).zip(p(mm)).ok_or_else(|| err("bad timezone"))?;
            sign * (hh * 3600 + mm * 60)
        }
    };
    let tz = FixedOffset::east_opt(offset).ok_or_else(|| err("bad timezone"))?;
    tz.from_local_datetime(&naive)
        .single()
        .ok_or_else(|| err("bad timezone"))
}

fn local_datetime(naive: NaiveDateTime) -> DateTime<FixedOffset> {
    match Local.from_local_datetime(&naive).earliest() {
        Some(t) => t.fixed_offset(),
        // Nonexistent local time (DST gap): use the offset in effect at that UTC instant.
        None => {
            let off = Local.offset_from_utc_datetime(&naive);
            off.from_local_datetime(&naive)
                .single()
                .map(|t| t.fixed_offset())
                .unwrap_or_else(|| FixedOffset::east_opt(0).unwrap().from_utc_datetime(&naive))
        }
    }
}

fn py_offset(t: &DateTime<FixedOffset>) -> String {
    let secs = t.offset().local_minus_utc();
    let sign = if secs < 0 { '-' } else { '+' };
    let a = secs.unsigned_abs();
    let mut s = format!("{sign}{:02}:{:02}", a / 3600, a % 3600 / 60);
    if !a.is_multiple_of(60) {
        s.push_str(&format!(":{:02}", a % 60));
    }
    s
}

fn py_micro(t: &DateTime<FixedOffset>) -> u32 {
    (t.nanosecond() % 1_000_000_000) / 1000
}

fn py_datetime(t: &DateTime<FixedOffset>, sep: char) -> String {
    let mut s = format!(
        "{:04}-{:02}-{:02}{sep}{:02}:{:02}:{:02}",
        t.year(),
        t.month(),
        t.day(),
        t.hour(),
        t.minute(),
        t.second()
    );
    let us = py_micro(t);
    if us != 0 {
        s.push_str(&format!(".{us:06}"));
    }
    s.push_str(&py_offset(t));
    s
}

/// Python `str(datetime)` (the `backup.info` spelling).
pub fn py_str_datetime(t: &DateTime<FixedOffset>) -> String {
    py_datetime(t, ' ')
}

/// Python `datetime.isoformat()`.
pub fn py_isoformat(t: &DateTime<FixedOffset>) -> String {
    py_datetime(t, 'T')
}

/// Python `datetime.ctime()`: `"%s %s %2d %02d:%02d:%02d %04d"`, wall clock.
pub fn py_ctime(t: &DateTime<FixedOffset>) -> String {
    const DAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    format!(
        "{} {} {:2} {:02}:{:02}:{:02} {:04}",
        DAYS[t.weekday().num_days_from_monday() as usize],
        MONTHS[t.month0() as usize],
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        t.year()
    )
}

// ------------------------------------------------------------- json

/// `json.dumps` view of a literal value (dict keys converted like Python).
fn py_to_json(v: &PyValue) -> Value {
    match v {
        PyValue::None => Value::Null,
        PyValue::Bool(b) => Value::Bool(*b),
        PyValue::Int(i) => Value::Number((*i).into()),
        PyValue::Float(f) => Number::from_f64(*f).map_or(Value::Null, Value::Number),
        PyValue::Str(s) => Value::String(s.clone()),
        PyValue::List(x) | PyValue::Tuple(x) => Value::Array(x.iter().map(py_to_json).collect()),
        PyValue::Dict(pairs) => Value::Object(
            pairs
                .iter()
                .map(|(k, v)| {
                    let key = match k {
                        PyValue::Str(s) => s.clone(),
                        PyValue::None => "null".into(),
                        PyValue::Bool(b) => b.to_string(),
                        other => pyliteral::repr(other),
                    };
                    (key, py_to_json(v))
                })
                .collect(),
        ),
    }
}

// ------------------------------------------------------------- strings

/// Python `str.isspace()` for one character.
pub(crate) fn py_isspace(c: char) -> bool {
    c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

fn py_strip(s: &str) -> &str {
    s.trim_matches(py_isspace)
}

fn py_rstrip(s: &str) -> &str {
    s.trim_end_matches(py_isspace)
}
