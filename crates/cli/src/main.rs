mod cmd;

/// musl's allocator is slow under many threads (tokio workers, zstd
/// workers, 1 MiB chunks and 20 MiB part buffers); mimalloc is not.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::ffi::OsString;
use std::path::Path;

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
            // Only the multi-call entry point has this; the 8 commands keep the original CLI.
            Some(first) if first == "--version" || first == "-V" => {
                println!("barman-cloud (rust) {}", env!("CARGO_PKG_VERSION"));
                0
            }
            Some(first) => {
                let full = if first.starts_with("barman-cloud-") { first } else { format!("barman-cloud-{first}") };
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
