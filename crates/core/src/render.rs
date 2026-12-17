//! Output of `barman-cloud-backup-list` / `barman-cloud-backup-show`
//! (ports of the printing code in `clients/cloud_backup_list.py` and of
//! `output.py::ConsoleOutputWriter.render_show_backup`).

use std::collections::BTreeMap;

use chrono::{DateTime, FixedOffset};
use serde_json::{Map, Value};

use crate::backup_info::{py_str_datetime, BackupInfo, STATUS_DONE};
use crate::pyjson;
use crate::pyliteral::PyValue;

const STATUS_WAITING_FOR_WALS: &str = "WAITING_FOR_WALS";

/// One line of the console list; `keep_target` is only consulted for DONE backups.
pub struct ListRow<'a> {
    pub info: &'a BackupInfo,
    pub keep_target: Option<String>,
}

/// `{"backups_list": [...]}` as `json.dumps` prints it, without the trailing newline.
pub fn list_json(backups: &BTreeMap<String, BackupInfo>) -> String {
    let items: Vec<Value> = backups.values().map(BackupInfo::to_show_json).collect();
    let mut m = Map::new();
    m.insert("backups_list".into(), Value::Array(items));
    pyjson::dumps(&Value::Object(m))
}

/// Console table, one `\n`-terminated line per row (header included).
pub fn list_console(rows: &[ListRow]) -> Result<String, String> {
    // COLUMNS = "{:<20}{:<25}{:<30}{:<17}{:<20}"
    let line = |a: &str, b: &str, c: &str, d: &str, e: &str| format!("{a:<20}{b:<25}{c:<30}{d:<17}{e:<20}\n");
    let mut out = line("Backup ID", "End Time", "Begin Wal", "Archival Status", "Name");
    for r in rows {
        let info = r.info;
        let end_time = match info.end_time().map_err(|e| e.to_string())? {
            Some(t) => t.format("%Y-%m-%d %H:%M:%S").to_string(),
            None => String::new(),
        };
        let status = info.status().unwrap_or("None");
        let archival = if info.status() == Some(STATUS_DONE) {
            match &r.keep_target {
                Some(t) if !t.is_empty() => format!("KEEP:{}", t.to_uppercase()),
                _ => String::new(),
            }
        } else {
            status.to_string()
        };
        out.push_str(&line(
            info.backup_id(),
            &end_time,
            info.begin_wal().filter(|s| !s.is_empty()).unwrap_or(""),
            &archival,
            info.backup_name().filter(|s| !s.is_empty()).unwrap_or(""),
        ));
    }
    Ok(out)
}

/// `{server_name: to_json()}` as `json.dumps` prints it, without the trailing newline.
pub fn show_json(info: &BackupInfo) -> String {
    let mut m = Map::new();
    m.insert(info.server_name().unwrap_or("null").to_string(), info.to_show_json());
    pyjson::dumps(&Value::Object(m))
}

// ------------------------------------------------------------ console show

/// `utils.pretty_size`.
pub fn pretty_size(size: f64) -> String {
    const SUFFIXES: [&str; 9] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB", "ZiB", "YiB"];
    let mut size = size;
    for (i, suffix) in SUFFIXES.iter().enumerate() {
        if size.abs() < 1024.0 || i == SUFFIXES.len() - 1 {
            return if i == 0 { format!("{} {suffix}", size as i64) } else { format!("{size:.1} {suffix}") };
        }
        size /= 1024.0;
    }
    unreachable!()
}

/// `utils.human_readable_timedelta(datetime.timedelta(seconds=seconds))`.
pub fn human_readable_seconds(seconds: f64) -> String {
    // timedelta(seconds=float): integral part exact, fraction rounded half-even to microseconds
    let ip = seconds.trunc();
    let us = ((seconds - ip) * 1e6).round_ties_even() as i128;
    let total_us = ip as i128 * 1_000_000 + us;
    let negative = total_us < 0;
    let delta = total_us.abs();
    let days = delta / 86_400_000_000;
    let secs = (delta % 86_400_000_000) / 1_000_000;
    let plural = |n: i128, unit: &str| if n == 1 { format!("{n} {unit}") } else { format!("{n} {unit}s") };
    let mut parts = vec![];
    if days > 0 {
        parts.push(plural(days, "day"));
    }
    if secs / 3600 > 0 {
        parts.push(plural(secs / 3600, "hour"));
    }
    if secs / 60 % 60 > 0 {
        parts.push(plural(secs / 60 % 60, "minute"));
    }
    if secs % 60 > 0 {
        parts.push(plural(secs % 60, "second"));
    }
    let mut human = parts.join(", ");
    if delta < 1_000_000 {
        human = "less than one second".into();
    }
    if negative {
        human.push_str(" ago");
    }
    human
}

fn none_or<T: ToString>(v: Option<T>) -> String {
    v.map_or_else(|| "None".to_string(), |v| v.to_string())
}

fn dt(v: Option<DateTime<FixedOffset>>) -> String {
    v.map_or_else(|| "None".to_string(), |t| py_str_datetime(&t))
}

fn num(v: &PyValue) -> Option<f64> {
    match v {
        PyValue::Int(i) => Some(*i as f64),
        PyValue::Float(f) => Some(*f),
        PyValue::Bool(b) => Some(f64::from(u8::from(*b))),
        _ => None,
    }
}

/// `ConsoleOutputWriter.render_show_backup(backup_info.to_dict(), print)`.
/// Snapshot backups (`snapshots_info`) are not supported here.
pub fn show_console(info: &BackupInfo) -> Result<String, String> {
    let e = |e: crate::backup_info::Error| e.to_string();
    let mut out = String::new();
    let mut put = |s: String| {
        out.push_str(&s);
        out.push('\n');
    };
    let row = |k: &str, v: &str| format!("  {k:<23}: {v}");
    let header = |k: &str| format!("  {k}:");
    let nested = |k: &str, v: &str| format!("    {k:<21}: {v}");

    put(format!("Backup {}:", info.backup_id()));

    // general
    if let Some(name) = info.backup_name().filter(|s| !s.is_empty()) {
        put(row("Backup Name", name));
    }
    put(row("Server Name", &none_or(info.server_name())));
    if let Some(id) = info.systemid().filter(|s| !s.is_empty()) {
        put(row("System Id", id));
    }
    let status = info.status();
    put(row("Status", &none_or(status)));
    let copy_done = matches!(status, Some(STATUS_WAITING_FOR_WALS | STATUS_DONE));
    if copy_done {
        put(row("PostgreSQL Version", &none_or(info.version().map_err(e)?)));
        put(row("PGDATA directory", &none_or(info.pgdata())));
        if let Some(size) = info.cluster_size().map_err(e)?.filter(|s| *s != 0) {
            put(row("Estimated Cluster Size", &pretty_size(size as f64)));
        }
    }
    put(String::new());

    // server
    let checksums = info.data_checksums().filter(|s| !s.is_empty());
    let summarize = info.summarize_wal().filter(|s| !s.is_empty());
    let whpg_dbid = info.whpg_dbid().map_err(e)?;
    let whpg_version = info.whpg_version().map_err(e)?;
    if checksums.is_some() || summarize.is_some() || whpg_dbid.is_some() {
        put(header("Server information"));
        if let Some(c) = checksums {
            put(nested("Checksums", c));
        }
        if let Some(s) = summarize {
            put(nested("WAL summarizer", s));
        }
        if let Some(d) = whpg_dbid {
            put(nested("WarehousePG dbid", &d.to_string()));
        }
        if let Some(v) = whpg_version {
            put(nested("WarehousePG version", &v.to_string()));
        }
        put(String::new());
    }

    if !copy_done {
        if let Some(err) = info.error().filter(|s| !s.is_empty()) {
            put(row("Error", err));
        }
        return Ok(out);
    }

    // snapshots
    if info.raw("snapshots_info").is_some() {
        return Err("console output of snapshot backups is not supported (use --format json)".into());
    }

    // tablespaces
    if let Some(ts) = info.tablespaces().map_err(e)? {
        put(header("Tablespaces"));
        for t in ts {
            put(nested(&t.name, &format!("{} (oid: {})", t.location, t.oid)));
        }
        put(String::new());
    }

    // base backup
    put(header("Base backup information"));
    let method = info.mode().filter(|s| !s.is_empty());
    if let Some(m) = method {
        put(nested("Backup Method", m));
    }
    if let Some(enc) = info.encryption().filter(|s| !s.is_empty()) {
        put(nested("Encryption", enc));
    }
    if let Some(size) = info.deduplicated_size().map_err(e)?.filter(|s| *s != 0) {
        put(nested("Backup Size", &pretty_size(size as f64)));
    }
    if let Some(c) = info.compression().filter(|c| !c.is_empty() && *c != "none") {
        put(nested("Backup Compression", c));
    }
    put(nested("Timeline", &none_or(info.timeline().map_err(e)?)));
    put(nested("Begin WAL", &none_or(info.begin_wal())));
    put(nested("End WAL", &none_or(info.end_wal())));
    put(nested("Begin time", &dt(info.begin_time().map_err(e)?)));
    put(nested("End time", &dt(info.end_time().map_err(e)?)));

    // copy statistics
    if let Some(stats) = info.literal("copy_stats").map_err(e)? {
        let truthy = match &stats {
            PyValue::Dict(d) => !d.is_empty(),
            PyValue::None => false,
            _ => return Err("copy_stats is not a dictionary".into()),
        };
        if let (true, PyValue::Dict(d)) = (truthy, &stats) {
            let get = |k: &str| d.iter().find(|(key, _)| matches!(key, PyValue::Str(s) if s == k)).map(|(_, v)| v);
            let copy_time = get("copy_time").map_or(Some(0.0), num).ok_or("copy_time is not a number")?;
            let analysis = get("analysis_time").map_or(Some(0.0), num).ok_or("analysis_time is not a number")?;
            if copy_time != 0.0 {
                let mut text = human_readable_seconds(copy_time);
                if analysis >= 1.0 {
                    text.push_str(&format!(" + {} startup", human_readable_seconds(analysis)));
                }
                put(nested("Copy time", &text));
            }
        }
    }
    put(nested("Begin Offset", &none_or(info.begin_offset().map_err(e)?)));
    put(nested("End Offset", &none_or(info.end_offset().map_err(e)?)));
    put(nested("Begin LSN", &none_or(info.begin_xlog())));
    put(nested("End LSN", &none_or(info.end_xlog())));
    put(String::new());

    // catalog information (only the part available for a bare backup.info)
    if method == Some("postgres") {
        // `to_dict()` carries the dumped (comma separated) value, not the list
        if let Some(children) = info.raw("children_backup_ids").filter(|s| !s.is_empty()) {
            put(nested("Children Backup(s)", &children));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pretty_size_like_python() {
        assert_eq!(pretty_size(0.0), "0 B");
        assert_eq!(pretty_size(1023.0), "1023 B");
        assert_eq!(pretty_size(1024.0), "1.0 KiB");
        assert_eq!(pretty_size(31012345.0), "29.6 MiB");
    }

    #[test]
    fn human_timedelta_like_python() {
        assert_eq!(human_readable_seconds(120.62), "2 minutes");
        assert_eq!(human_readable_seconds(0.5), "less than one second");
        assert_eq!(human_readable_seconds(90061.0), "1 day, 1 hour, 1 minute, 1 second");
        assert_eq!(human_readable_seconds(-5.0), "5 seconds ago");
    }
}
