use std::ffi::OsString;

use barman_cloud_core::catalog::Catalog;
use barman_cloud_core::log;
use barman_cloud_core::render::{show_console, show_json};
use clap::Arg;

use super::{catalog_command, parse, print_out, run_with_store, Abort};

const NAME: &str = "barman-cloud-backup-show";

/// barman-cloud-backup-show.
pub fn run(args: Vec<OsString>) -> i32 {
    let cmd = catalog_command(
        NAME,
        "This script can be used to show metadata for backups made with barman-cloud-backup \
         command. Currently AWS S3 is supported.",
    )
    .arg(Arg::new("backup_id").value_name("BACKUP_ID").help("the backup ID or name"))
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
    let Some(backup_id) = m.get_one::<String>("backup_id").cloned() else {
        eprintln!("{NAME}: error: the following arguments are required: backup_id");
        return 3;
    };
    let format = m.get_one::<String>("format").cloned().unwrap_or_else(|| "console".into());
    let server = ca.server_name.clone();
    run_with_store("Barman cloud backup show", ca, |store| async move {
        let mut catalog = Catalog::new(store, &server).await;
        let id = catalog.resolve(&backup_id).await?;
        let Some(info) = catalog.backup_info(&id).await? else {
            log::error(&format!("Backup {id} for server {server} does not exist"));
            return Err(Abort::Exit(1));
        };
        if format == "console" {
            print_out(&show_console(&info).map_err(Abort::General)?);
        } else {
            print_out(&format!("{}\n", show_json(&info)));
        }
        Ok(())
    })
}
