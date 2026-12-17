use std::ffi::OsString;

use barman_cloud_core::backup_info::STATUS_DONE;
use barman_cloud_core::catalog::Catalog;
use barman_cloud_core::render::{list_console, list_json, ListRow};
use clap::Arg;

use super::{catalog_command, parse, print_out, run_with_store, Abort};

const NAME: &str = "barman-cloud-backup-list";

/// barman-cloud-backup-list.
pub fn run(args: Vec<OsString>) -> i32 {
    let cmd = catalog_command(
        NAME,
        "This script can be used to list backups made with barman-cloud-backup command. \
         Currently AWS S3 is supported.",
    )
    .arg(
        Arg::new("format")
            .long("format")
            .default_value("console")
            .help("Output format (console or json). Default console."),
    );
    let (m, ca) = match parse(cmd, NAME, args) {
        Ok(v) => v,
        Err(code) => return code,
    };
    let format = m.get_one::<String>("format").cloned().unwrap_or_else(|| "console".into());
    let server = ca.server_name.clone();
    run_with_store("Barman cloud backup list", ca, |store| async move {
        let mut catalog = Catalog::new(store, &server).await;
        let backups = catalog.backups().await?.clone();
        if format == "console" {
            let mut keeps = Vec::with_capacity(backups.len());
            for (id, info) in &backups {
                keeps.push(if info.status() == Some(STATUS_DONE) { catalog.keep_target(id).await? } else { None });
            }
            let rows: Vec<ListRow> = backups
                .values()
                .zip(keeps)
                .map(|(info, keep_target)| ListRow { info, keep_target })
                .collect();
            print_out(&list_console(&rows).map_err(Abort::General)?);
        } else {
            print_out(&format!("{}\n", list_json(&backups)));
        }
        Ok(())
    })
}
