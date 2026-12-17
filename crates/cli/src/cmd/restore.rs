//! barman-cloud-restore (port of `clients/cloud_restore.py`, object store
//! backups only: snapshot backups are rejected).

use std::ffi::OsString;
use std::path::Path;

use barman_cloud_core::backup_info::STATUS_STARTED;
use barman_cloud_core::catalog::{Catalog, CatalogError};
use barman_cloud_core::exit::ExitCode;
use barman_cloud_core::log;
use barman_cloud_core::restore::{self, RestoreError};
use barman_cloud_core::xlog::parse_lsn;
use clap::{Arg, ArgAction, ArgGroup};

use super::{catalog_command, parse, run_with_store, Abort};

const NAME: &str = "barman-cloud-restore";
const WHAT: &str = "Barman cloud restore";

/// `utils.check_tli`: `current`, `latest` or a positive integer.
fn check_tli(v: &str) -> Result<String, String> {
    if v == "current" || v == "latest" {
        return Ok(v.to_string());
    }
    barman_cloud_core::argcheck::check_positive(v).map(|n| n.to_string())
}

fn catalog_err(e: CatalogError) -> Abort {
    match e {
        // already logged; `SystemExit(1)` in the original
        CatalogError::MissingFiles => Abort::Exit(ExitCode::Operation.code()),
        e => Abort::General(e.to_string()),
    }
}

fn restore_err(e: RestoreError) -> Abort {
    match e {
        RestoreError::Operation(_) => Abort::Exit(ExitCode::Operation.code()),
        RestoreError::General(m) => Abort::General(m),
    }
}

struct Targets {
    tli: Option<String>,
    lsn: Option<String>,
    time: Option<String>,
}

/// `backup_id == "auto"`: the last usable backup, optionally limited by
/// `--target-tli` / `--target-lsn` (`--target-time` and `--target-tli
/// latest` are not supported).
async fn auto_backup_id(catalog: &mut Catalog, t: &Targets) -> Result<Option<String>, Abort> {
    if t.time.is_some() {
        return Err(Abort::General("--target-time with backup_id 'auto' is not supported".into()));
    }
    let tli: Option<i64> = match t.tli.as_deref() {
        None => None,
        Some("current") => {
            return Err(Abort::General(
                "'current' is not a valid timeline keyword when recovering without a backup_id".into(),
            ))
        }
        Some("latest") => {
            return Err(Abort::General("--target-tli latest with backup_id 'auto' is not supported".into()))
        }
        Some(n) => Some(n.parse().map_err(|e| Abort::General(format!("{e}")))?),
    };
    let target_lsn = t.lsn.as_deref().map(parse_lsn).transpose().map_err(|e| Abort::General(e.to_string()))?;
    let backups = catalog.backups().await.map_err(catalog_err)?;
    // ids sort like the original's `sorted(key=backup_id)`; newest first
    let mut found = None;
    for (id, b) in backups.iter().rev().filter(|(_, b)| b.status() != Some(STATUS_STARTED)) {
        if let Some(target) = target_lsn {
            let end = b.end_xlog().ok_or_else(|| Abort::General(format!("backup {id} has no end_xlog")))?;
            if parse_lsn(end).map_err(|e| Abort::General(e.to_string()))? > target {
                continue;
            }
        }
        if let Some(tli) = tli {
            if b.timeline().map_err(|e| Abort::General(e.to_string()))? != Some(tli) {
                continue;
            }
        }
        found = Some(id.clone());
        break;
    }
    Ok(found)
}

pub fn run(args: Vec<OsString>) -> i32 {
    let cmd = catalog_command(
        NAME,
        "This script can be used to download a backup previously made with barman-cloud-backup command. \
         Currently AWS S3 is supported.",
    )
    .arg(Arg::new("backup_id").value_name("BACKUP_ID").help("the backup ID or name"))
    .arg(Arg::new("recovery_dir").value_name("RECOVERY_DIR").help("the path to a directory for recovery."))
    .arg(
        Arg::new("tablespace")
            .long("tablespace")
            .value_name("NAME:LOCATION")
            .action(ArgAction::Append)
            .help("tablespace relocation rule"),
    )
    .arg(Arg::new("snapshot_recovery_instance").long("snapshot-recovery-instance").help("not supported"))
    .arg(Arg::new("gcp_zone").long("snapshot-recovery-zone").help("not supported"))
    .arg(Arg::new("gcp_zone2").long("gcp-zone").help("not supported"))
    .arg(Arg::new("aws_region").long("aws-region").help("not supported"))
    .arg(Arg::new("azure_resource_group").long("azure-resource-group").help("not supported"))
    .arg(Arg::new("target_tli").long("target-tli").value_parser(check_tli).help("target timeline"))
    .arg(Arg::new("target_lsn").long("target-lsn").help("target LSN (Log Sequence Number)"))
    .arg(Arg::new("target_time").long("target-time").help("target time"))
    .group(ArgGroup::new("target").args(["target_lsn", "target_time"]).multiple(false));

    let (m, ca) = match parse(cmd, NAME, args) {
        Ok(v) => v,
        Err(code) => return code,
    };
    let (Some(backup_id), Some(recovery_dir)) =
        (m.get_one::<String>("backup_id").cloned(), m.get_one::<String>("recovery_dir").cloned())
    else {
        eprintln!("{NAME}: error: the following arguments are required: backup_id, recovery_dir");
        return ExitCode::Cli.code();
    };
    let rules: Vec<String> = m.get_many::<String>("tablespace").map(|v| v.cloned().collect()).unwrap_or_default();
    let targets = Targets {
        tli: m.get_one::<String>("target_tli").cloned(),
        lsn: m.get_one::<String>("target_lsn").cloned(),
        time: m.get_one::<String>("target_time").cloned(),
    };
    let server = ca.server_name.clone();

    run_with_store(WHAT, ca, |store| async move {
        let mut catalog = Catalog::new(store, &server).await;
        let backup_id = if backup_id == "auto" {
            match auto_backup_id(&mut catalog, &targets).await? {
                Some(id) => id,
                None => {
                    log::error("Cannot find any candidate backup for recovery.");
                    return Err(Abort::Exit(ExitCode::Operation.code()));
                }
            }
        } else {
            catalog.resolve(&backup_id).await.map_err(catalog_err)?
        };
        let info = catalog.backup_info(&backup_id).await.map_err(catalog_err)?;
        log::info(&format!("Restoring from backup_id: {backup_id}"));
        let Some(info) = info else {
            log::error(&format!("Backup {backup_id} for server {server} does not exists"));
            return Err(Abort::Exit(ExitCode::Operation.code()));
        };

        if info.raw("snapshots_info").is_some() {
            if !rules.is_empty() {
                return Err(Abort::General(format!(
                    "Backup {backup_id} is a snapshot backup therefore tablespace relocation rules cannot be used."
                )));
            }
            return Err(Abort::General(format!(
                "Backup {backup_id} is a snapshot backup: snapshot recovery is not supported"
            )));
        }

        let tablespaces = match restore::tablespace_map(&rules) {
            Ok(t) => t,
            Err(rule) => {
                log::error(&format!(
                    "Invalid tablespace relocation rule '{rule}'\n\
                     HINT: The valid syntax for a relocation rule is NAME:LOCATION"
                ));
                return Err(Abort::Exit(ExitCode::Cli.code()));
            }
        };

        // Validate the destination directory before starting recovery
        restore::check_destination(Path::new(&recovery_dir)).map_err(restore_err)?;
        let files = catalog.backup_files(&info, false).await.map_err(catalog_err)?;
        let plan = restore::plan(&info, &files, &recovery_dir, &tablespaces).map_err(restore_err)?;
        restore::execute(catalog.store(), &plan).await.map_err(restore_err)
    })
}

#[cfg(test)]
mod tests {
    use super::check_tli;

    #[test]
    fn tli() {
        assert_eq!(check_tli("latest").unwrap(), "latest");
        assert_eq!(check_tli("3").unwrap(), "3");
        assert!(check_tli("0").is_err());
        assert!(check_tli("x").is_err());
    }
}
