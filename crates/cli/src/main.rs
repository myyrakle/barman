mod cmd;

use clap::Parser;
use std::ffi::OsString;
use std::path::Path;

/// Dispatcher-level parser for stub commands: only provides --help until implemented.
#[derive(Parser)]
#[command(disable_version_flag = true)]
struct Stub {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    _rest: Vec<OsString>,
}

pub(crate) fn run_stub(name: &'static str, args: Vec<OsString>) -> i32 {
    let mut argv = vec![OsString::from(name)];
    argv.extend(args);
    // clap prints help and exits 0 on --help, and exits 2 on parse errors.
    let _ = Stub::command_for(name).try_get_matches_from(argv).map_err(|e| e.exit());
    eprintln!("{name}: not implemented");
    4
}

trait CommandFor {
    fn command_for(name: &'static str) -> clap::Command;
}
impl CommandFor for Stub {
    fn command_for(name: &'static str) -> clap::Command {
        <Stub as clap::CommandFactory>::command().name(name).bin_name(name)
    }
}

fn dispatch(name: &str, args: Vec<OsString>) -> Option<i32> {
    Some(match name {
        "barman-cloud-backup" => cmd::backup::run(args),
        "barman-cloud-backup-list" => cmd::backup_list::run(args),
        "barman-cloud-backup-show" => cmd::backup_show::run(args),
        "barman-cloud-backup-delete" => cmd::backup_delete::run(args),
        "barman-cloud-restore" => cmd::restore::run(args),
        "barman-cloud-wal-archive" => cmd::wal_archive::run(args),
        "barman-cloud-wal-restore" => cmd::wal_restore::run(args),
        "barman-cloud-check-wal-archive" => cmd::check_wal_archive::run(args),
        _ => return None,
    })
}

fn main() {
    let mut argv: Vec<OsString> = std::env::args_os().collect();
    let prog = argv
        .first()
        .and_then(|a| Path::new(a).file_name())
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let rest = argv.split_off(1.min(argv.len()));

    let code = if let Some(c) = dispatch(&prog, rest.clone()) {
        c
    } else {
        // `barman-cloud <command> ...`; accept both `backup-list` and `barman-cloud-backup-list`.
        match rest.first().map(|s| s.to_string_lossy().into_owned()) {
            Some(first) => {
                let full = if first.starts_with("barman-cloud-") {
                    first
                } else {
                    format!("barman-cloud-{first}")
                };
                dispatch(&full, rest[1..].to_vec()).unwrap_or_else(|| {
                    eprintln!("barman-cloud: unknown command: {}", rest[0].to_string_lossy());
                    3
                })
            }
            None => {
                eprintln!("usage: barman-cloud <command> [args...]");
                3
            }
        }
    };
    std::process::exit(code);
}
