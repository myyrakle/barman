//! barman-cloud-wal-restore (port of `clients/cloud_walrestore.py`).

use std::ffi::OsString;
use std::path::PathBuf;

use barman_cloud_core::exit::ExitCode;
use barman_cloud_core::log;
use barman_cloud_core::s3::CloudError;
use barman_cloud_core::wal::{WalDownloader, WalError, DEFAULT_SPOOL_DIR};
use barman_cloud_core::xlog::is_any_xlog_file;
use clap::{Arg, ArgAction};

use super::{catalog_command, parse, run_with_store, Abort};

const NAME: &str = "barman-cloud-wal-restore";
const WHAT: &str = "Barman cloud WAL restore";

pub fn run(args: Vec<OsString>) -> i32 {
    let cmd = catalog_command(
        NAME,
        "This script can be used as a `restore_command` to download WAL files previously archived \
         with barman-cloud-wal-archive command. Currently AWS S3 is supported.",
    )
    .arg(Arg::new("no_partial").long("no-partial").action(ArgAction::SetTrue).help("Do not download partial WAL files"))
    .arg(
        Arg::new("parallel")
            .short('p')
            .long("parallel")
            .value_parser(clap::value_parser!(i64))
            .default_value("0")
            .help("Specifies the number of files to peek and download in parallel. Default is 0 (disabled)"),
    )
    .arg(
        Arg::new("spool_dir")
            .long("spool-dir")
            .value_name("SPOOL_DIR")
            .default_value(DEFAULT_SPOOL_DIR)
            .help("Specifies a spool directory for extra WAL files that are downloaded in parallel."),
    )
    .arg(
        Arg::new("wal_name")
            .value_name("WAL_NAME")
            .help("The value of the '%f' keyword (according to 'restore_command')."),
    )
    .arg(
        Arg::new("wal_dest")
            .value_name("WAL_DEST")
            .help("The value of the '%p' keyword (according to 'restore_command')."),
    );

    let (m, ca) = match parse(cmd, NAME, args) {
        Ok(v) => v,
        Err(code) => return code,
    };
    let (Some(wal_name), Some(wal_dest)) =
        (m.get_one::<String>("wal_name").cloned(), m.get_one::<String>("wal_dest").cloned())
    else {
        eprintln!("{NAME}: error: the following arguments are required: wal_name, wal_dest");
        return ExitCode::Cli.code();
    };
    if !is_any_xlog_file(&wal_name) {
        log::error(&format!("{wal_name} is an invalid name for a WAL file"));
        return ExitCode::Cli.code();
    }
    let no_partial = m.get_flag("no_partial");
    let parallel = *m.get_one::<i64>("parallel").unwrap_or(&0);
    let spool = PathBuf::from(m.get_one::<String>("spool_dir").cloned().unwrap_or_else(|| DEFAULT_SPOOL_DIR.into()));
    let server = ca.server_name.clone();

    run_with_store(WHAT, ca, |store| async move {
        let d = WalDownloader::new(store, &server, Some(&spool));
        match d.download_wal(&wal_name, &PathBuf::from(&wal_dest), no_partial, parallel).await {
            Ok(()) => Ok(()),
            Err(WalError::NotFound(_)) => Err(Abort::Exit(ExitCode::Operation.code())),
            Err(WalError::Spool(_)) => Err(Abort::Exit(ExitCode::Network.code())),
            Err(WalError::Cloud(e @ CloudError::Network(_))) => {
                // connectivity loss is surfaced as a dedicated network error
                log::error(&format!("{WHAT} exception: {e}"));
                Err(Abort::Exit(ExitCode::Network.code()))
            }
            Err(e) => Err(Abort::General(e.to_string())),
        }
    })
}
