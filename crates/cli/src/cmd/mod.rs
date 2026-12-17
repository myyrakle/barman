pub mod backup;
pub mod backup_delete;
pub mod backup_list;
pub mod backup_show;
pub mod check_wal_archive;
pub mod restore;
pub mod wal_archive;
pub mod wal_restore;

use std::ffi::OsString;

use barman_cloud_core::cloud_args::{add_cloud_args, parse_args_or_exit, parse_cloud_args, CloudArgs};
use barman_cloud_core::exit::ExitCode;
use barman_cloud_core::log;
use barman_cloud_core::s3::{max_attempts_from_env, CloudError, S3Target, Store};
use clap::{Arg, ArgMatches, Command};

/// How a command body ends early.
pub(crate) enum Abort {
    /// `except Exception`: logged as `<what> exception: <msg>`, exit 4.
    General(String),
    /// A `SystemExit(code)` (not caught by the original `except Exception`).
    Exit(i32),
}

impl<E: std::fmt::Display> From<E> for Abort {
    fn from(e: E) -> Self {
        Abort::General(e.to_string())
    }
}

/// `utils.check_tag`: `key,value` split on the first comma, AWS constraints.
pub(crate) fn check_tag(value: &str) -> Result<(String, String), String> {
    let (k, v) = value.split_once(',').ok_or("Invalid tag format. Expected 'key,value'.")?;
    let (k, v) = (k.trim(), v.trim());
    let ok = |s: &str| s.chars().all(|c| c.is_ascii_alphanumeric() || c.is_whitespace() || "_.:/=+-@".contains(c));
    let klen = k.chars().count();
    if !(1..=128).contains(&klen) {
        return Err("Tag key must be between 1 and 128 characters.".into());
    }
    if k.to_lowercase().starts_with("aws:") {
        return Err("Tag key cannot start with the reserved prefix 'aws:'.".into());
    }
    if !ok(k) {
        return Err("Tag key contains invalid characters. Allowed are letters, numbers, spaces, and _.:/=+-@".into());
    }
    if v.chars().count() > 256 {
        return Err("Tag value must be 256 characters or less.".into());
    }
    if !ok(v) {
        return Err("Tag value contains invalid characters. Allowed are letters, numbers, spaces, and _.:/=+-@".into());
    }
    Ok((k.to_string(), v.to_string()))
}

pub(crate) fn appended_tags(m: &ArgMatches, id: &str) -> Result<Vec<(String, String)>, String> {
    m.get_many::<String>(id)
        .map(|vals| {
            vals.filter(|v| !v.is_empty())
                .map(|v| check_tag(v).map_err(|e| format!("argument --{}: {e}", id.replace('_', "-"))))
                .collect()
        })
        .unwrap_or(Ok(vec![]))
}

/// Command line shared by the read-only catalog commands.
pub(crate) fn catalog_command(name: &'static str, about: &'static str) -> Command {
    add_cloud_args(Command::new(name).about(about)).arg(
        Arg::new("sse_customer_key")
            .long("sse-customer-key")
            .help("Path to a file containing the customer-provided encryption key (SSE-C) (not supported)"),
    )
}

/// Parses argv (exit 3 on usage errors) and configures logging.
pub(crate) fn parse(
    cmd: Command,
    name: &'static str,
    args: Vec<OsString>,
) -> Result<(clap::ArgMatches, CloudArgs), i32> {
    let mut argv = vec![OsString::from(name)];
    argv.extend(args);
    let m = parse_args_or_exit(cmd, argv);
    let ca = match parse_cloud_args(&m) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{name}: error: {e}");
            return Err(ExitCode::Cli.code());
        }
    };
    log::configure(ca.verbose);
    if let Err(e) = S3Target::parse(&ca.destination) {
        eprintln!("{name}: error: {e}");
        return Err(ExitCode::Cli.code());
    }
    if m.get_one::<String>("sse_customer_key").is_some() {
        eprintln!("{name}: error: --sse-customer-key is not supported");
        return Err(ExitCode::Cli.code());
    }
    if let Err(e) = max_attempts_from_env() {
        eprintln!("{name}: error: {e}");
        return Err(ExitCode::Cli.code());
    }
    Ok((m, ca))
}

/// Runs `body` on a fresh runtime with the connected store and applies the
/// original's `--test` handling and exception mapping.
pub(crate) fn run_with_store<F, Fut>(what: &str, ca: CloudArgs, body: F) -> i32
where
    F: FnOnce(Store) -> Fut,
    Fut: std::future::Future<Output = Result<(), Abort>>,
{
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            log::error(&format!("{what} exception: {e}"));
            return ExitCode::General.code();
        }
    };
    let res = rt.block_on(async {
        let store = Store::new(&ca, 1).await?;
        if ca.test {
            // verify_cloud_connectivity_and_bucket_existence, then SystemExit(0)
            return match store.bucket_exists().await {
                Err(CloudError::Network(m)) => {
                    log::error(&format!("Can't connect to cloud provider: {m}"));
                    Err(Abort::Exit(ExitCode::Network.code()))
                }
                Err(e) => Err(Abort::General(e.to_string())),
                Ok(false) => {
                    log::error(&format!("Bucket {} does not exist", store.target.bucket));
                    Err(Abort::Exit(ExitCode::Operation.code()))
                }
                Ok(true) => Err(Abort::Exit(0)),
            };
        }
        body(store).await
    });
    match res {
        Ok(()) => 0,
        Err(Abort::Exit(c)) => c,
        Err(Abort::General(msg)) => {
            log::error(&format!("{what} exception: {msg}"));
            ExitCode::General.code()
        }
    }
}

pub(crate) fn print_out(s: &str) {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(s.as_bytes());
    let _ = out.flush();
}

#[cfg(test)]
mod tests {
    use super::check_tag;

    #[test]
    fn tags() {
        assert_eq!(check_tag(" k , v w ").unwrap(), ("k".into(), "v w".into()));
        assert!(check_tag("novalue").is_err());
        assert!(check_tag(",v").is_err());
        assert!(check_tag("AWS:x,v").is_err());
        assert!(check_tag("k,v!").is_err());
        assert!(check_tag("k,v,w").is_err(), "comma is not an allowed value char");
        assert_eq!(check_tag("k,").unwrap(), ("k".into(), "".into()));
    }
}
