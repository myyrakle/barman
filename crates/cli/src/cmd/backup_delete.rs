//! barman-cloud-backup-delete (port of `clients/cloud_backup_delete.py`;
//! the algorithm is in `barman_cloud_core::delete`).

use std::ffi::OsString;

use barman_cloud_core::delete::{self, Fail, Options, Request, S3Backend};
use clap::{Arg, ArgAction, ArgGroup};

use super::{catalog_command, parse, run_with_store, Abort};

const NAME: &str = "barman-cloud-backup-delete";

/// Python `int(value)` for the accepted subset: optional sign, ASCII digits
/// with single underscores between them, surrounding whitespace. Saturates.
fn py_int(value: &str) -> Option<i128> {
    let t = value.trim();
    let (neg, digits) = match t.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    if digits.is_empty() || digits.starts_with('_') || digits.ends_with('_') || digits.contains("__") {
        return None;
    }
    let mut v: i128 = 0;
    for c in digits.chars().filter(|c| *c != '_') {
        v = v.saturating_mul(10).saturating_add(i128::from(c.to_digit(10).filter(|_| c.is_ascii_digit())? as u8));
    }
    Some(if neg { -v } else { v })
}

/// `utils.check_non_negative`
fn check_non_negative(value: &str) -> Result<i128, String> {
    match py_int(value) {
        Some(v) if v >= 0 => Ok(v),
        _ => Err(format!("'{value}' is not a valid non negative integer")),
    }
}

fn check_int(value: &str) -> Result<i128, String> {
    py_int(value).ok_or_else(|| format!("invalid int value: '{value}'"))
}

/// barman-cloud-backup-delete.
pub fn run(args: Vec<OsString>) -> i32 {
    let cmd = catalog_command(
        NAME,
        "This script can be used to delete backups made with barman-cloud-backup command. \
         Currently AWS S3 is supported.",
    )
    .arg(Arg::new("backup_id").short('b').long("backup-id").help("Backup ID or name of the backup to be deleted"))
    .arg(
        Arg::new("minimum_redundancy")
            .short('m')
            .long("minimum-redundancy")
            .value_parser(check_non_negative)
            .allow_negative_numbers(true)
            .help("The minimum number of backups that should always be available."),
    )
    .arg(Arg::new("retention_policy").short('r').long("retention-policy").help(
        "If specified, delete all backups eligible for deletion according to the supplied retention policy. \
         Syntax: REDUNDANCY value | RECOVERY WINDOW OF value {DAYS | WEEKS | MONTHS}",
    ))
    .group(ArgGroup::new("delete").args(["backup_id", "retention_policy"]).required(true).multiple(false))
    .arg(
        Arg::new("dry_run")
            .long("dry-run")
            .action(ArgAction::SetTrue)
            .help("Find the objects which need to be deleted but do not delete them"),
    )
    .arg(Arg::new("batch_size").long("batch-size").value_parser(check_int).allow_negative_numbers(true).help(
        "The maximum number of objects to be deleted in a single request to the cloud provider. \
         If unset then the maximum allowed batch size (1000 for aws-s3) is used.",
    ))
    .arg(
        Arg::new("check_object_lock")
            .long("check-object-lock")
            .action(ArgAction::SetTrue)
            .help("Check for S3 Object Lock before deleting to skip deletion of locked objects."),
    );
    let (m, ca) = match parse(cmd, NAME, args) {
        Ok(v) => v,
        Err(code) => return code,
    };
    let request = match (m.get_one::<String>("backup_id"), m.get_one::<String>("retention_policy")) {
        (Some(id), _) => Request::BackupId(id.clone()),
        (None, Some(p)) => Request::RetentionPolicy(p.clone()),
        (None, None) => unreachable!("required group"),
    };
    let opts = Options {
        request,
        minimum_redundancy: m.get_one::<i128>("minimum_redundancy").map_or(0, |v| *v as u128),
        dry_run: m.get_flag("dry_run"),
        check_object_lock: m.get_flag("check_object_lock"),
    };
    let batch_size = m.get_one::<i128>("batch_size").copied();
    let server = ca.server_name.clone();
    run_with_store("Barman cloud backup delete", ca, |store| async move {
        let mut be = S3Backend::new(store, &server, batch_size).await;
        delete::run(&mut be, &opts, &chrono::Local::now()).await.map_err(|f| match f {
            Fail::General(m) => Abort::General(m),
            Fail::Exit(c) => Abort::Exit(c),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ints_like_python() {
        assert_eq!(py_int(" 5 "), Some(5));
        assert_eq!(py_int("+1_000"), Some(1000));
        assert_eq!(py_int("-3"), Some(-3));
        assert_eq!(py_int("1__0"), None);
        assert_eq!(py_int("1.0"), None);
        assert_eq!(py_int(""), None);
        assert!(check_non_negative("-1").is_err());
        assert_eq!(check_non_negative("0"), Ok(0));
    }
}
