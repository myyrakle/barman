//! barman-cloud-backup (port of `clients/cloud_backup.py`, uploader mode only).

use std::ffi::OsString;

use barman_cloud_core::backup::{run_backup, BackupConfig};
use barman_cloud_core::catalog::is_backup_id;
use barman_cloud_core::cloud_args::{add_cloud_args, parse_args_or_exit, parse_cloud_args};
use barman_cloud_core::compression::{zstd_level_from_env, zstd_threads_from_env, Compression};
use barman_cloud_core::exit::ExitCode;
use barman_cloud_core::log;
use barman_cloud_core::pg::build_conninfo;
use barman_cloud_core::s3::{max_attempts_from_env, S3Target};
use clap::parser::ValueSource;
use clap::{Arg, ArgAction, ArgGroup, ArgMatches, Command};

use super::{appended_tags, run_with_store};

const NAME: &str = "barman-cloud-backup";
const WHAT: &str = "Barman cloud backup";

/// `utils.RESERVED_BACKUP_IDS`.
const RESERVED_BACKUP_IDS: &[&str] =
    &["latest", "last", "oldest", "first", "last-failed", "latest-full", "last-full", "auto"];

/// Python `int(str)` for the option checkers (whitespace, sign, underscores).
fn py_int(v: &str) -> Option<i64> {
    let s = v.trim();
    let (neg, d) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if d.is_empty()
        || d.starts_with('_')
        || d.ends_with('_')
        || d.contains("__")
        || !d.chars().all(|c| c.is_ascii_digit() || c == '_')
    {
        return None;
    }
    let n: i64 = d.replace('_', "").parse().ok()?;
    Some(if neg { -n } else { n })
}

/// `utils.check_positive`.
pub(crate) fn check_positive(v: &str) -> Result<i64, String> {
    let n = py_int(v).ok_or_else(|| format!("'{v}' is not a valid input"))?;
    if n < 1 {
        return Err(format!("'{v}' is not a valid positive integer"));
    }
    Ok(n)
}

/// `utils.check_non_negative`.
fn check_non_negative(v: &str) -> Result<i64, String> {
    let n = py_int(v).ok_or_else(|| format!("'{v}' is not a valid non negative integer"))?;
    if n < 0 {
        return Err(format!("'{v}' is not a valid non negative integer"));
    }
    Ok(n)
}

/// `utils.check_size`: `100GB` = 100 * 1024^3 (`iB` suffix: base 1000).
fn check_size(v: &str) -> Result<u64, String> {
    let value = v.to_uppercase();
    let err = || format!("'{value}' is not a valid size string");
    let c: Vec<char> = value.chars().collect();
    let n: i128 = if c.last() == Some(&'B') {
        if c.len() < 2 {
            return Err(err());
        }
        let (base, idx): (f64, usize) = if c[c.len() - 2] == 'I' { (1000.0, 3) } else { (1024.0, 2) };
        if c.len() < idx {
            return Err(err());
        }
        let mut mult = base;
        let mut found = None;
        for p in "KMGTPEZY".chars() {
            if c[c.len() - idx] == p {
                let num: String = c[..c.len() - idx].iter().collect();
                let f: f64 = num.trim().parse().map_err(|_| err())?;
                if !(f * mult).is_finite() {
                    return Err(err());
                }
                found = Some((f * mult).trunc() as i128);
                break;
            }
            mult *= base;
        }
        match found {
            Some(n) => n,
            None => {
                let num: String = c[..c.len() - idx + 1].iter().collect();
                py_int(&num).ok_or_else(err)? as i128
            }
        }
    } else {
        py_int(&value).ok_or_else(err)? as i128
    };
    if n < 1 || n > u64::MAX as i128 {
        return Err(err());
    }
    Ok(n as u64)
}

/// `utils.check_backup_name`.
fn check_backup_name(v: &str) -> Result<String, String> {
    if v.is_empty() {
        return Err("Backup name cannot be empty".into());
    }
    if is_backup_id(v) {
        return Err(format!("Backup name '{v}' is not allowed: backup ID"));
    }
    if RESERVED_BACKUP_IDS.contains(&v) {
        return Err(format!("Backup name '{v}' is not allowed: reserved word"));
    }
    Ok(v.to_string())
}

/// Options of the original parser that this implementation does not support
/// (snapshot backups, Azure, GCS, server-side encryption).
const UNSUPPORTED: &[(&str, &str, &str)] = &[
    ("snapshot_instance", "snapshot-instance", "Instance where the disks to be backed up as snapshots are attached"),
    ("snapshot_disk", "snapshot-disk", "Name of a disk from which snapshots should be taken"),
    ("snapshot_zone", "snapshot-zone", "Zone of the disks from which snapshots should be taken"),
    ("snapshot_gcp_project", "snapshot-gcp-project", "GCP project for disk snapshots"),
    ("gcp_project", "gcp-project", "GCP project under which disk snapshots should be stored"),
    ("kms_key_name", "kms-key-name", "GCP KMS key name"),
    ("gcp_zone", "gcp-zone", "Zone of the disks from which snapshots should be taken"),
    ("sse_kms_key_id", "sse-kms-key-id", "AWS KMS key ID"),
    ("sse_customer_key", "sse-customer-key", "SSE-C key file"),
    ("aws_region", "aws-region", "AWS region of the snapshot instance"),
    ("aws_await_snapshots_timeout", "aws-await-snapshots-timeout", "Snapshot creation timeout"),
    ("aws_snapshot_lock_mode", "aws-snapshot-lock-mode", "Snapshot lock mode"),
    ("aws_snapshot_lock_cool_off_period", "aws-snapshot-lock-cool-off-period", "Snapshot lock cool-off period"),
    ("aws_snapshot_lock_expiration_date", "aws-snapshot-lock-expiration-date", "Snapshot lock expiration date"),
    ("aws_snapshot_lock_duration", "aws-snapshot-lock-duration", "Snapshot lock duration"),
    ("encryption_scope", "encryption-scope", "Azure encryption scope"),
    ("azure_subscription_id", "azure-subscription-id", "Azure subscription ID"),
    ("azure_resource_group", "azure-resource-group", "Azure resource group"),
    ("max_bandwidth", "max-bandwidth", "maximum upload bandwidth"),
];

fn command() -> Command {
    let mut cmd = add_cloud_args(
        Command::new(NAME)
            .about(
                "This script can be used to perform a backup of a local PostgreSQL instance and ship the \
                 resulting tarball(s) to the Cloud. Currently AWS S3 is supported.",
            )
            .disable_help_flag(true),
    )
    .arg(Arg::new("help").long("help").action(ArgAction::Help).help("show this help message and exit"));
    for (id, short, help) in [
        ("gzip", Some('z'), "gzip-compress the backup while uploading to the cloud"),
        ("bzip2", Some('j'), "bzip2-compress the backup while uploading to the cloud (not supported)"),
        ("snappy", None, "snappy-compress the backup while uploading to the cloud (not supported)"),
        ("lz4", None, "lz4-compress the backup while uploading to the cloud (not supported)"),
        ("zstd", None, "zstd-compress the backup while uploading to the cloud"),
    ] {
        let mut a = Arg::new(id).long(id).action(ArgAction::SetTrue).help(help);
        if let Some(s) = short {
            a = a.short(s);
        }
        cmd = cmd.arg(a);
    }
    cmd = cmd
        .group(ArgGroup::new("compression").args(["gzip", "bzip2", "snappy", "lz4", "zstd"]).multiple(false))
        .arg(
            Arg::new("host")
                .short('h')
                .long("host")
                .help("host or Unix socket for PostgreSQL connection (default: libpq settings)"),
        )
        .arg(Arg::new("port").short('p').long("port").help("port for PostgreSQL connection (default: libpq settings)"))
        .arg(
            Arg::new("user")
                .short('U')
                .long("user")
                .help("user name for PostgreSQL connection (default: libpq settings)"),
        )
        .arg(
            Arg::new("immediate_checkpoint")
                .long("immediate-checkpoint")
                .action(ArgAction::SetTrue)
                .help("forces the initial checkpoint to be done as quickly as possible"),
        )
        .arg(
            Arg::new("jobs")
                .short('J')
                .long("jobs")
                .default_value("2")
                .value_parser(|v: &str| check_positive(v))
                .help("number of parallel uploads to cloud storage (default: 2)"),
        )
        .arg(
            Arg::new("keepalive_interval")
                .long("keepalive-interval")
                .default_value("60")
                .value_parser(|v: &str| check_non_negative(v))
                .help(
                    "an interval, in seconds, at which a heartbeat query is sent to the PostgreSQL server to keep \
                   the connection alive during the upload phase (default: 60)",
                ),
        )
        .arg(
            Arg::new("max_archive_size")
                .short('S')
                .long("max-archive-size")
                .default_value("100GB")
                .value_parser(|v: &str| check_size(v))
                .help("maximum size of an archive when uploading to cloud storage (default: 100GB)"),
        )
        .arg(
            Arg::new("min_chunk_size")
                .long("min-chunk-size")
                .value_parser(|v: &str| check_size(v))
                .help("minimum size of an individual chunk when uploading to cloud storage (default: 5MB)"),
        )
        .arg(
            Arg::new("dbname")
                .short('d')
                .long("dbname")
                .default_value("postgres")
                .help("Database name or conninfo string for Postgres connection (default: postgres)"),
        )
        .arg(Arg::new("name").short('n').long("name").value_parser(|v: &str| check_backup_name(v)).help(
            "a name which can be used to reference this backup in commands such as barman-cloud-restore \
                   and barman-cloud-backup-delete",
        ))
        .arg(
            Arg::new("tag")
                .long("tag")
                .action(ArgAction::Append)
                .conflicts_with("tags")
                .help("Tag to be added to all uploaded files in cloud storage"),
        )
        .arg(
            Arg::new("encryption")
                .short('e')
                .long("encryption")
                .value_parser(["AES256", "aws:kms"])
                .help("S3 server-side encryption (not supported)"),
        );
    for (id, long, help) in UNSUPPORTED {
        let mut a = Arg::new(*id).long(*long).help(format!("{help} (not supported)"));
        if *id == "snapshot_disk" {
            a = a.action(ArgAction::Append);
        }
        cmd = cmd.arg(a);
    }
    cmd
}

fn given(m: &ArgMatches, id: &str) -> bool {
    m.value_source(id) == Some(ValueSource::CommandLine)
}

/// `__is_hook_script`: hook script mode is not supported.
fn check_hook_script() -> Result<(), String> {
    match (std::env::var("BARMAN_HOOK"), std::env::var("BARMAN_PHASE")) {
        (Ok(hook), Ok(phase)) => {
            if (hook == "backup_script" || hook == "backup_retry_script") && phase == "post" {
                Err("barman-cloud-backup hook script mode is not supported".into())
            } else {
                Err(format!("barman-cloud-backup called as unsupported hook script: {phase}_{hook}"))
            }
        }
        _ => Ok(()),
    }
}

/// `_validate_config` tag rules (a `ValueError` in the original: exit 4).
fn validate_tags(tags: &[(String, String)]) -> Result<(), String> {
    if tags.len() > 10 {
        return Err("Maximum number of tags per object exceeded. S3 allows no more than 10 tags per object.".into());
    }
    let mut seen = std::collections::HashSet::new();
    for (k, _) in tags {
        if !seen.insert(k) {
            return Err(format!("Duplicate tag keys found: {k}. Tag keys must be unique."));
        }
    }
    Ok(())
}

pub fn run(args: Vec<OsString>) -> i32 {
    let mut argv = vec![OsString::from(NAME)];
    argv.extend(args);
    let m = parse_args_or_exit(command(), argv);
    let cli_err = |msg: String| {
        eprintln!("{NAME}: error: {msg}");
        ExitCode::Cli.code()
    };
    let mut ca = match parse_cloud_args(&m) {
        Ok(c) => c,
        Err(e) => return cli_err(e.to_string()),
    };
    log::configure(ca.verbose);
    if let Err(e) = S3Target::parse(&ca.destination) {
        return cli_err(e.to_string());
    }
    if let Some((_, long, _)) = UNSUPPORTED.iter().find(|(id, _, _)| given(&m, id)) {
        return cli_err(format!("--{long} is not supported"));
    }
    if m.get_one::<String>("encryption").is_some() {
        return cli_err("S3 server-side encryption (-e/--encryption) is not supported".into());
    }
    let compression = match ["gzip", "bzip2", "snappy", "lz4", "zstd"].into_iter().find(|c| m.get_flag(c)) {
        None => Compression::None,
        Some(c) => match Compression::from_cli(c) {
            Ok(c) => c,
            Err(e) => return cli_err(e.to_string()),
        },
    };
    // Environment tuning knobs: fail before touching PostgreSQL or S3.
    if let Err(e) = max_attempts_from_env() {
        return cli_err(e.to_string());
    }
    if compression == Compression::Zstd {
        if let Err(e) = zstd_level_from_env().and_then(|_| zstd_threads_from_env()) {
            return cli_err(e.to_string());
        }
    }
    match appended_tags(&m, "tag") {
        Ok(t) if !t.is_empty() => ca.tags = t,
        Ok(_) => {}
        Err(e) => return cli_err(e),
    }

    // main(): everything below is inside `except Exception` (exit 4).
    if let Err(e) = validate_tags(&ca.tags) {
        log::error(&format!("{WHAT} exception: {e}"));
        return ExitCode::General.code();
    }
    if ca.test {
        return run_with_store(WHAT, ca, |_| async { Ok(()) });
    }
    if let Err(e) = check_hook_script() {
        log::error(&format!("{WHAT} exception: {e}"));
        return ExitCode::General.code();
    }

    let s = |id: &str| m.get_one::<String>(id).map(String::as_str);
    let cfg = BackupConfig {
        conninfo: build_conninfo(s("host"), s("port"), s("user"), s("dbname")),
        immediate_checkpoint: m.get_flag("immediate_checkpoint"),
        jobs: *m.get_one::<i64>("jobs").unwrap() as usize,
        compression,
        name: m.get_one::<String>("name").cloned(),
        max_archive_size: *m.get_one::<u64>("max_archive_size").unwrap(),
        min_chunk_size: m.get_one::<u64>("min_chunk_size").copied(),
        keepalive_interval: *m.get_one::<i64>("keepalive_interval").unwrap() as u64,
        cloud: ca,
    };
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            log::error(&format!("{WHAT} exception: {e}"));
            return ExitCode::General.code();
        }
    };
    match rt.block_on(run_backup(cfg)) {
        Ok(id) => {
            log::debug(&format!("Backup {id} completed"));
            0
        }
        Err(e) => {
            match &e {
                barman_cloud_core::backup::BackupError::Connect(msg) => {
                    log::error(&format!("Cannot connect to postgres: {msg}"))
                }
                barman_cloud_core::backup::BackupError::General(msg) => log::error(&format!("{WHAT} exception: {msg}")),
                // already logged as "Backup failed ..."
                barman_cloud_core::backup::BackupError::Failed(_) => {}
            }
            e.exit_code()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_like_check_size() {
        assert_eq!(check_size("100GB"), Ok(100 << 30));
        assert_eq!(check_size("1MB"), Ok(1 << 20));
        assert_eq!(check_size("1mb"), Ok(1 << 20));
        assert_eq!(check_size("1.5KB"), Ok(1536));
        assert_eq!(check_size("1234"), Ok(1234));
        assert_eq!(check_size("1234B"), Ok(1234));
        assert_eq!(check_size("2KiB"), Ok(2000));
        assert_eq!(check_size("0"), Err("'0' is not a valid size string".into()));
        assert_eq!(check_size("abc"), Err("'ABC' is not a valid size string".into()));
        assert!(check_size("B").is_err());
        assert!(check_size("1XB").is_err());
    }

    #[test]
    fn option_checkers() {
        assert_eq!(check_positive("2"), Ok(2));
        assert!(check_positive("0").is_err());
        assert!(check_positive("x").is_err());
        assert_eq!(check_non_negative("0"), Ok(0));
        assert!(check_non_negative("-1").is_err());
        assert!(check_backup_name("20261217T000000").is_err());
        assert!(check_backup_name("latest").is_err());
        assert!(check_backup_name("").is_err());
        assert_eq!(check_backup_name("nightly"), Ok("nightly".into()));
    }

    #[test]
    fn tag_rules() {
        let t = |k: &str| (k.to_string(), "v".to_string());
        assert!(validate_tags(&[t("a"), t("b")]).is_ok());
        assert!(validate_tags(&[t("a"), t("a")]).unwrap_err().starts_with("Duplicate tag keys found: a."));
        assert!(validate_tags(&(0..11).map(|i| t(&i.to_string())).collect::<Vec<_>>()).is_err());
    }

    #[test]
    fn parses_cnpg_style_args() {
        let m = command()
            .try_get_matches_from([
                NAME,
                "--user",
                "postgres",
                "--name",
                "backup-1",
                "--zstd",
                "--jobs",
                "4",
                "--endpoint-url",
                "http://m:9000",
                "--cloud-provider",
                "aws-s3",
                "s3://b/p",
                "srv",
            ])
            .unwrap();
        assert!(m.get_flag("zstd"));
        assert_eq!(*m.get_one::<i64>("jobs").unwrap(), 4);
        assert_eq!(*m.get_one::<u64>("max_archive_size").unwrap(), 100 << 30);
        assert!(command().try_get_matches_from([NAME, "--gzip", "--zstd", "s3://b/p", "srv"]).is_err());
        assert!(command().try_get_matches_from([NAME, "-h", "/run/pg", "s3://b/p", "srv"]).is_ok());
    }
}
