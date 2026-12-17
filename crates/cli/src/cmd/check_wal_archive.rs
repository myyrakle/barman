//! barman-cloud-check-wal-archive (port of `clients/cloud_check_wal_archive.py`).

use std::ffi::OsString;

use barman_cloud_core::catalog::Catalog;
use barman_cloud_core::exit::ExitCode;
use barman_cloud_core::log;
use barman_cloud_core::s3::{CloudError, Store};
use barman_cloud_core::xlog::{check_archive_usable, XlogError};
use clap::Arg;

use super::{catalog_command, parse};

const NAME: &str = "barman-cloud-check-wal-archive";
const WHAT: &str = "Barman cloud WAL archive check";

/// `utils.check_positive`.
fn check_positive(v: &str) -> Result<i64, String> {
    let n: i64 = v.trim().parse().map_err(|_| format!("'{v}' is not a valid input"))?;
    if n < 1 {
        return Err(format!("'{v}' is not a valid positive integer"));
    }
    Ok(n)
}

enum Fail {
    Exit(i32),
    General(String),
}

pub fn run(args: Vec<OsString>) -> i32 {
    let cmd = catalog_command(
        NAME,
        "Checks that the WAL archive on the specified cloud storage can be safely used for a new \
         PostgreSQL server.",
    )
    .arg(
        Arg::new("timeline")
            .long("timeline")
            .value_parser(check_positive)
            .help("The earliest timeline whose WALs should cause the check to fail"),
    );
    let (m, ca) = match parse(cmd, NAME, args) {
        Ok(v) => v,
        Err(code) => return code,
    };
    let timeline = m.get_one::<i64>("timeline").copied();
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            log::error(&format!("{WHAT} exception: {e}"));
            return ExitCode::General.code();
        }
    };
    let server = ca.server_name.clone();
    let res: Result<(), Fail> = rt.block_on(async {
        let store = Store::new(&ca, 1).await.map_err(|e| Fail::General(e.to_string()))?;
        let exists = match store.bucket_exists().await {
            Ok(b) => b,
            Err(CloudError::Network(m)) => {
                log::error(&format!("Can't connect to cloud provider: {m}"));
                return Err(Fail::Exit(ExitCode::Network.code()));
            }
            Err(e) => return Err(Fail::General(e.to_string())),
        };
        if ca.test {
            return Ok(());
        }
        // setup_bucket
        if !exists {
            store.create_bucket().await.map_err(|e| Fail::General(e.to_string()))?;
        }
        let mut catalog = Catalog::new(store, &server).await;
        let wals: Vec<String> =
            catalog.wal_paths().await.map_err(|e| Fail::General(e.to_string()))?.keys().cloned().collect();
        match check_archive_usable(&wals, timeline) {
            Ok(()) => Ok(()),
            Err(XlogError::WalArchiveContent(msg)) => {
                log::error(&format!("WAL archive check failed for server {server}: {msg}"));
                Err(Fail::Exit(ExitCode::Operation.code()))
            }
            Err(e) => Err(Fail::General(e.to_string())),
        }
    });
    match res {
        Ok(()) => 0,
        Err(Fail::Exit(c)) => c,
        Err(Fail::General(msg)) => {
            log::error(&format!("{WHAT} exception: {msg}"));
            ExitCode::General.code()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::check_positive;

    #[test]
    fn positive() {
        assert_eq!(check_positive("3"), Ok(3));
        assert!(check_positive("0").is_err());
        assert!(check_positive("-1").is_err());
        assert!(check_positive("x").is_err());
    }
}
