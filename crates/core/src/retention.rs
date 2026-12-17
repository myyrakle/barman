//! Backup retention policies (port of `retention_policies.py`, BASE context
//! only, as used by `barman-cloud-backup-delete`).
//!
//! `REDUNDANCY N` keeps the newest N DONE backups. `RECOVERY WINDOW OF N
//! {DAYS|WEEKS|MONTHS}` keeps every DONE backup newer than the point of
//! recoverability plus the newest one older than it. Backups with a keep
//! annotation are never OBSOLETE.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use chrono::{DateTime, Datelike, Duration, FixedOffset, LocalResult, TimeZone};

use crate::backup_info::{py_isspace, py_str_datetime, BackupInfo, STATUS_DONE};
use crate::log;

/// `KeepManager.TARGET_STANDALONE`
pub const TARGET_STANDALONE: &str = "standalone";

/// Python `timedelta` limit on days.
const MAX_TIMEDELTA_DAYS: u128 = 999_999_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Days,
    Weeks,
    Months,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionPolicy {
    /// Python ints are unbounded; larger values saturate (same comparisons).
    Redundancy(u128),
    /// `days` is the window length (`weeks*7`, `months*31`).
    RecoveryWindow { value: u128, unit: Unit, days: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyError {
    /// `InvalidRetentionPolicy`: logged by the caller, exit 3.
    Invalid(String),
    /// Any other exception while building the policy: exit 4.
    Other(String),
}

/// `BackupInfo` retention statuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionStatus {
    Obsolete,
    Valid,
    PotentiallyObsolete,
    KeepFull,
    KeepStandalone,
    None,
}

impl RetentionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            RetentionStatus::Obsolete => "OBSOLETE",
            RetentionStatus::Valid => "VALID",
            RetentionStatus::PotentiallyObsolete => "OBSOLETE*",
            RetentionStatus::KeepFull => "KEEP:FULL",
            RetentionStatus::KeepStandalone => "KEEP:STANDALONE",
            RetentionStatus::None => "-",
        }
    }
}

/// Unsigned decimal of `\d+` (ASCII digits only), saturating.
fn parse_digits(s: &str) -> Option<u128> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(s.bytes().fold(0u128, |acc, b| acc.saturating_mul(10).saturating_add(u128::from(b - b'0'))))
}

impl RetentionPolicy {
    /// `RetentionPolicyFactory.create("retention_policy", value, ...)`.
    pub fn parse(value: &str) -> Result<Self, PolicyError> {
        let tokens: Vec<&str> = value.split(py_isspace).filter(|t| !t.is_empty()).collect();
        let lower: Vec<String> = tokens.iter().map(|t| t.to_ascii_lowercase()).collect();
        let lower: Vec<&str> = lower.iter().map(String::as_str).collect();
        match lower.as_slice() {
            // ^\s*redundancy\s+(\d+)\s*$
            ["redundancy", n] => {
                if let Some(v) = parse_digits(n) {
                    return Ok(RetentionPolicy::Redundancy(v));
                }
            }
            // ^\s*recovery\s+window\s+of\s+(\d+)\s+(day|month|week)s?\s*$
            ["recovery", "window", "of", n, unit] => {
                let unit = match *unit {
                    "day" | "days" => Some(Unit::Days),
                    "week" | "weeks" => Some(Unit::Weeks),
                    "month" | "months" => Some(Unit::Months),
                    _ => None,
                };
                if let (Some(v), Some(unit)) = (parse_digits(n), unit) {
                    let days = match unit {
                        Unit::Days => v,
                        Unit::Weeks => v.saturating_mul(7),
                        Unit::Months => v.saturating_mul(31),
                    };
                    if days > MAX_TIMEDELTA_DAYS {
                        // timedelta(...) raises OverflowError
                        return Err(PolicyError::Other(format!("days={days}; must have magnitude <= 999999999")));
                    }
                    return Ok(RetentionPolicy::RecoveryWindow { value: v, unit, days: days as i64 });
                }
            }
            // SimpleWALRetentionPolicy matches but has no BASE policy to refer to
            ["main"] => return Err(PolicyError::Other("'NoneType' object has no attribute 'unit'".into())),
            _ => {}
        }
        Err(PolicyError::Invalid(format!("Cannot parse option retention_policy: {value}")))
    }

    /// The report of the original's `_backup_report` for `backups` (all of
    /// the catalog). `keeps` holds `get_keep_target` of every DONE
    /// non-incremental backup (raw first line of the `keep` annotation).
    pub fn backup_report<Tz: TimeZone>(
        &self,
        backups: &BTreeMap<String, BackupInfo>,
        keeps: &HashMap<String, Option<String>>,
        minimum_redundancy: u128,
        server: &str,
        now: &DateTime<Tz>,
    ) -> Result<BTreeMap<String, RetentionStatus>, String> {
        match self {
            RetentionPolicy::Redundancy(v) => redundancy_report(*v, backups, keeps, minimum_redundancy),
            RetentionPolicy::RecoveryWindow { days, .. } => {
                window_report(*days, backups, keeps, minimum_redundancy, server, now)
            }
        }
    }
}

impl fmt::Display for RetentionPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RetentionPolicy::Redundancy(v) => write!(f, "REDUNDANCY {v}"),
            RetentionPolicy::RecoveryWindow { value, unit, .. } => {
                let u = match unit {
                    Unit::Days => "DAYS",
                    Unit::Weeks => "WEEKS",
                    Unit::Months => "MONTHS",
                };
                write!(f, "RECOVERY WINDOW OF {value} {u}")
            }
        }
    }
}

/// Keep annotation as a retention status (`elif keep_target:` is truthiness).
fn keep_status(keep: Option<&String>) -> Option<RetentionStatus> {
    match keep.map(String::as_str) {
        Some(TARGET_STANDALONE) => Some(RetentionStatus::KeepStandalone),
        // Any other recovery target is treated as KEEP_FULL for safety
        Some(t) if !t.is_empty() => Some(RetentionStatus::KeepFull),
        _ => None,
    }
}

/// `has_children` propagation calls `walk_backups_tree`, which the cloud
/// `BackupInfo` does not have.
fn no_children(b: &BackupInfo) -> Result<(), String> {
    if b.children_backup_ids().is_some() {
        return Err("'BackupInfo' object has no attribute 'walk_backups_tree'".into());
    }
    Ok(())
}

fn redundancy_report(
    value: u128,
    backups: &BTreeMap<String, BackupInfo>,
    keeps: &HashMap<String, Option<String>>,
    minimum_redundancy: u128,
) -> Result<BTreeMap<String, RetentionStatus>, String> {
    let mut report = BTreeMap::new();
    let mut redundancy = value;
    if redundancy < minimum_redundancy {
        log::warning(&format!(
            "Retention policy redundancy ({redundancy}) is lower than the required minimum redundancy \
             ({minimum_redundancy}). Enforce {minimum_redundancy}."
        ));
        redundancy = minimum_redundancy;
    }
    let mut i: u128 = 0;
    for (bid, b) in backups.iter().rev() {
        if b.parent_backup_id().is_some() {
            continue;
        }
        let status = if b.status() == Some(STATUS_DONE) {
            let s = match keep_status(keeps.get(bid).and_then(Option::as_ref)) {
                Some(k) => k,
                None if i < redundancy => RetentionStatus::Valid,
                None => RetentionStatus::Obsolete,
            };
            i += 1;
            s
        } else {
            RetentionStatus::None
        };
        report.insert(bid.clone(), status);
        no_children(b)?;
    }
    Ok(report)
}

/// `datetime.now(tzlocal()) - timedelta(days)`: wall-clock arithmetic in the
/// zone of `now` (dateutil resolves an ambiguous result to the DST
/// occurrence and a nonexistent one with the DST offset).
pub fn point_of_recoverability<Tz: TimeZone>(now: &DateTime<Tz>, days: i64) -> Result<DateTime<FixedOffset>, String> {
    let overflow = || "date value out of range".to_string();
    let naive =
        now.naive_local().checked_sub_signed(Duration::try_days(days).ok_or_else(overflow)?).ok_or_else(overflow)?;
    if naive.year() < 1 {
        return Err(overflow());
    }
    let tz = now.timezone();
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(t) => Ok(t.fixed_offset()),
        LocalResult::Ambiguous(a, b) => {
            let (a, b) = (a.fixed_offset(), b.fixed_offset());
            // the DST occurrence has the larger UTC offset
            Ok(if a.offset().local_minus_utc() >= b.offset().local_minus_utc() { a } else { b })
        }
        LocalResult::None => {
            // a gap: use the offset in effect after it
            let after =
                tz.from_local_datetime(&(naive + Duration::hours(3))).earliest().ok_or_else(overflow)?.fixed_offset();
            let off = *after.offset();
            Ok(off.from_utc_datetime(&(naive - Duration::seconds(i64::from(off.local_minus_utc())))))
        }
    }
}

fn window_report<Tz: TimeZone>(
    days: i64,
    backups: &BTreeMap<String, BackupInfo>,
    keeps: &HashMap<String, Option<String>>,
    minimum_redundancy: u128,
    server: &str,
    now: &DateTime<Tz>,
) -> Result<BTreeMap<String, RetentionStatus>, String> {
    let por = || point_of_recoverability(now, days);
    let mut report = BTreeMap::new();
    // "found the first backup outside the recovery window"
    let mut found = false;
    let mut valid: u128 = 0;
    for (bid, b) in backups.iter().rev() {
        if b.parent_backup_id().is_some() {
            continue;
        }
        let status = if b.status() == Some(STATUS_DONE) {
            let keep = keep_status(keeps.get(bid).and_then(Option::as_ref));
            if found {
                if valid < minimum_redundancy {
                    let s = match keep {
                        Some(k) => k,
                        None => {
                            log::warning(&format!(
                                "Keeping obsolete backup {bid} for server {server} (older than {}) \
                                 due to minimum redundancy requirements ({minimum_redundancy})",
                                py_str_datetime(&por()?)
                            ));
                            RetentionStatus::PotentiallyObsolete
                        }
                    };
                    valid += 1;
                    s
                } else {
                    match keep {
                        Some(k) => k,
                        None => {
                            log::info(&format!(
                                "Reporting backup {bid} for server {server} as OBSOLETE (older than {})",
                                py_str_datetime(&por()?)
                            ));
                            RetentionStatus::Obsolete
                        }
                    }
                }
            } else {
                // Backup within the recovery window
                valid += 1;
                let end_time = b.end_time().map_err(|e| e.to_string())?;
                let p = por()?;
                let end_time = end_time.ok_or_else(|| {
                    "'<' not supported between instances of 'NoneType' and 'datetime.datetime'".to_string()
                })?;
                if end_time < p {
                    found = true;
                }
                keep.unwrap_or(RetentionStatus::Valid)
            }
        } else {
            RetentionStatus::None
        };
        report.insert(bid.clone(), status);
        no_children(b)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn backup(id: &str, status: &str, end: &str) -> (String, BackupInfo) {
        let mut b = BackupInfo::new(id);
        b.set_raw("status", Some(status.into()));
        b.set_raw("end_time", Some(end.into()));
        (id.to_string(), b)
    }

    fn now() -> DateTime<FixedOffset> {
        DateTime::parse_from_rfc3339("2026-12-18T12:00:00+00:00").unwrap()
    }

    fn statuses(r: &BTreeMap<String, RetentionStatus>) -> Vec<(&str, &str)> {
        r.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()
    }

    #[test]
    fn parse_policies() {
        use RetentionPolicy::*;
        assert_eq!(RetentionPolicy::parse("REDUNDANCY 2"), Ok(Redundancy(2)));
        assert_eq!(RetentionPolicy::parse("  redundancy\t007 \n"), Ok(Redundancy(7)));
        assert_eq!(
            RetentionPolicy::parse("RECOVERY WINDOW OF 7 DAYS"),
            Ok(RecoveryWindow { value: 7, unit: Unit::Days, days: 7 })
        );
        assert_eq!(
            RetentionPolicy::parse("recovery window of 2 week"),
            Ok(RecoveryWindow { value: 2, unit: Unit::Weeks, days: 14 })
        );
        assert_eq!(
            RetentionPolicy::parse("Recovery Window Of 1 MONTHS"),
            Ok(RecoveryWindow { value: 1, unit: Unit::Months, days: 31 })
        );
        assert_eq!(
            RetentionPolicy::parse("RECOVERY WINDOW OF 14d").unwrap_err(),
            PolicyError::Invalid("Cannot parse option retention_policy: RECOVERY WINDOW OF 14d".into())
        );
        for bad in [
            "",
            "REDUNDANCY",
            "REDUNDANCY -1",
            "REDUNDANCY 1 2",
            "RECOVERY WINDOW OF 7 YEARS",
            "RECOVERY WINDOW 7 DAYS",
            "REDUNDANCY 1.5",
            "RECOVERY WINDOW OF 7 DAYSS",
        ] {
            assert!(matches!(RetentionPolicy::parse(bad), Err(PolicyError::Invalid(_))), "{bad}");
        }
        assert!(matches!(RetentionPolicy::parse("main"), Err(PolicyError::Other(_))));
        assert!(matches!(RetentionPolicy::parse("RECOVERY WINDOW OF 142857143 WEEKS"), Err(PolicyError::Other(_))));
        assert!(RetentionPolicy::parse("RECOVERY WINDOW OF 142857142 WEEKS").is_ok());
        assert_eq!(
            RetentionPolicy::parse("REDUNDANCY 99999999999999999999999999999999999999999"),
            Ok(Redundancy(u128::MAX))
        );
        assert_eq!(
            RetentionPolicy::parse("recovery window of 3 months").unwrap().to_string(),
            "RECOVERY WINDOW OF 3 MONTHS"
        );
    }

    #[test]
    fn window_report_like_python() {
        let backups: BTreeMap<_, _> = [
            backup("20261101T000000", STATUS_DONE, "2026-11-01 00:10:00+00:00"),
            backup("20261105T000000", STATUS_DONE, "2026-11-05 00:10:00+00:00"),
            backup("20261108T000000", "FAILED", "2026-11-08 00:10:00+00:00"),
            backup("20261110T000000", STATUS_DONE, "2026-11-10 00:10:00+00:00"),
            backup("20261210T000000", STATUS_DONE, "2026-12-10 00:10:00+00:00"),
            backup("20261215T000000", STATUS_DONE, "2026-12-15 00:10:00+00:00"),
        ]
        .into_iter()
        .collect();
        let mut keeps: HashMap<String, Option<String>> = backups.keys().map(|k| (k.clone(), None)).collect();
        keeps.insert("20261105T000000".into(), Some("full".into()));
        let p = RetentionPolicy::parse("RECOVERY WINDOW OF 7 DAYS").unwrap();
        let r = p.backup_report(&backups, &keeps, 0, "s", &now()).unwrap();
        assert_eq!(
            statuses(&r),
            vec![
                ("20261101T000000", "OBSOLETE"),
                ("20261105T000000", "KEEP:FULL"),
                ("20261108T000000", "-"),
                ("20261110T000000", "OBSOLETE"),
                ("20261210T000000", "VALID"),
                ("20261215T000000", "VALID"),
            ]
        );
        // minimum redundancy 3: the newest obsolete one is only potentially obsolete
        let r = p.backup_report(&backups, &keeps, 3, "s", &now()).unwrap();
        assert_eq!(r["20261110T000000"], RetentionStatus::PotentiallyObsolete);
        assert_eq!(r["20261101T000000"], RetentionStatus::Obsolete);
        // and the keep counts towards it: with 4 everything older is kept
        let r = p.backup_report(&backups, &keeps, 4, "s", &now()).unwrap();
        assert_eq!(r["20261105T000000"], RetentionStatus::KeepFull);
        assert_eq!(r["20261101T000000"], RetentionStatus::Obsolete);
        let r = p.backup_report(&backups, &keeps, 5, "s", &now()).unwrap();
        assert_eq!(r["20261101T000000"], RetentionStatus::PotentiallyObsolete);
    }

    #[test]
    fn redundancy_report_like_python() {
        let backups: BTreeMap<_, _> = [
            backup("20261101T000000", STATUS_DONE, "2026-11-01 00:10:00+00:00"),
            backup("20261105T000000", STATUS_DONE, "2026-11-05 00:10:00+00:00"),
            backup("20261108T000000", "STARTED", "2026-11-08 00:10:00+00:00"),
            backup("20261110T000000", STATUS_DONE, "2026-11-10 00:10:00+00:00"),
        ]
        .into_iter()
        .collect();
        let mut keeps: HashMap<String, Option<String>> = HashMap::new();
        keeps.insert("20261110T000000".into(), Some("standalone".into()));
        let r = RetentionPolicy::Redundancy(1).backup_report(&backups, &keeps, 0, "s", &now()).unwrap();
        // the keep counts as one of the redundancy
        assert_eq!(
            statuses(&r),
            vec![
                ("20261101T000000", "OBSOLETE"),
                ("20261105T000000", "OBSOLETE"),
                ("20261108T000000", "-"),
                ("20261110T000000", "KEEP:STANDALONE")
            ]
        );
        let r = RetentionPolicy::Redundancy(0).backup_report(&backups, &keeps, 2, "s", &now()).unwrap();
        assert_eq!(r["20261105T000000"], RetentionStatus::Valid);
        assert_eq!(r["20261101T000000"], RetentionStatus::Obsolete);
        // "standalone\n" (annotation with a newline) is not standalone: KEEP:FULL
        keeps.insert("20261110T000000".into(), Some("standalone\n".into()));
        let r = RetentionPolicy::Redundancy(1).backup_report(&backups, &keeps, 0, "s", &now()).unwrap();
        assert_eq!(r["20261110T000000"], RetentionStatus::KeepFull);
        // an empty annotation is not a keep for retention
        keeps.insert("20261110T000000".into(), Some(String::new()));
        let r = RetentionPolicy::Redundancy(1).backup_report(&backups, &keeps, 0, "s", &now()).unwrap();
        assert_eq!(r["20261110T000000"], RetentionStatus::Valid);
    }

    #[test]
    fn report_errors_like_python() {
        let mut backups: BTreeMap<_, _> =
            [backup("20261101T000000", STATUS_DONE, "2026-11-01 00:10:00+00:00")].into_iter().collect();
        let keeps = HashMap::new();
        let p = RetentionPolicy::parse("RECOVERY WINDOW OF 7 DAYS").unwrap();
        // incremental backups are skipped
        let mut inc = BackupInfo::new("20261102T000000");
        inc.set_raw("status", Some(STATUS_DONE.into()));
        inc.set_raw("parent_backup_id", Some("20261101T000000".into()));
        backups.insert("20261102T000000".into(), inc);
        let r = p.backup_report(&backups, &keeps, 0, "s", &now()).unwrap();
        assert!(!r.contains_key("20261102T000000"));
        // a DONE backup without end_time
        backups.get_mut("20261101T000000").unwrap().set_raw("end_time", None);
        assert!(p.backup_report(&backups, &keeps, 0, "s", &now()).is_err());
        // children
        let (id, mut b) = backup("20261101T000000", STATUS_DONE, "2026-11-01 00:10:00+00:00");
        b.set_raw("children_backup_ids", Some("20261102T000000".into()));
        backups.insert(id, b);
        assert!(p.backup_report(&backups, &keeps, 0, "s", &now()).is_err());
        assert!(RetentionPolicy::Redundancy(1).backup_report(&backups, &keeps, 0, "s", &now()).is_err());
    }

    #[test]
    fn point_of_recoverability_wall_clock() {
        let p = point_of_recoverability(&now(), 7).unwrap();
        assert_eq!(p.to_rfc3339(), "2026-12-11T12:00:00+00:00");
        assert!(point_of_recoverability(&now(), 999_999_999).is_err());
        let u = Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap();
        assert_eq!(point_of_recoverability(&u, 31).unwrap().to_rfc3339(), "2026-01-29T00:00:00+00:00");
    }
}
