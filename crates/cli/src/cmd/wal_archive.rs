//! barman-cloud-wal-archive (port of `clients/cloud_walarchive.py`).

use std::ffi::OsString;

use barman_cloud_core::cloud_args::tag_arg;
use barman_cloud_core::compression::{Compression, CompressionLevel};
use barman_cloud_core::exit::ExitCode;
use barman_cloud_core::log;
use barman_cloud_core::wal::archive_wal;
use barman_cloud_core::xlog::{is_any_xlog_file, is_history_file};
use clap::{Arg, ArgAction, ArgGroup, ArgMatches};

use super::{catalog_command, parse, run_with_store, Abort};

const NAME: &str = "barman-cloud-wal-archive";

const COMPRESSIONS: &[(&str, Option<char>, &str)] = &[
    ("gzip", Some('z'), "gzip-compress the WAL while uploading to the cloud"),
    ("bzip2", Some('j'), "bzip2-compress the WAL while uploading to the cloud (not supported)"),
    ("xz", None, "xz-compress the WAL while uploading to the cloud (not supported)"),
    ("snappy", None, "snappy-compress the WAL while uploading to the cloud (not supported)"),
    ("zstd", None, "zstd-compress the WAL while uploading to the cloud"),
    ("lz4", None, "lz4-compress the WAL while uploading to the cloud (not supported)"),
];

/// `utils.check_tag`: `key,value` split on the first comma, AWS constraints.
fn check_tag(value: &str) -> Result<(String, String), String> {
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

fn appended_tags(m: &ArgMatches, id: &str) -> Result<Vec<(String, String)>, String> {
    m.get_many::<String>(id)
        .map(|vals| vals.filter(|v| !v.is_empty()).map(|v| check_tag(v).map_err(|e| format!("argument --{}: {e}", id.replace('_', "-")))).collect())
        .unwrap_or(Ok(vec![]))
}

/// `__is_hook_script`: `Ok(true)` when run as a pre archive hook script.
fn is_hook_script() -> Result<bool, String> {
    match (std::env::var("BARMAN_HOOK"), std::env::var("BARMAN_PHASE")) {
        (Ok(hook), Ok(phase)) => {
            if (hook == "archive_script" || hook == "archive_retry_script") && phase == "pre" {
                Ok(true)
            } else {
                Err(format!("barman-cloud-wal-archive called as unsupported hook script: {phase}_{hook}"))
            }
        }
        _ => Ok(false),
    }
}

pub fn run(args: Vec<OsString>) -> i32 {
    let mut cmd = catalog_command(
        NAME,
        "This script can be used in the `archive_command` of a PostgreSQL server to ship WAL files \
         to the Cloud. Currently AWS S3 is supported.",
    )
    .arg(Arg::new("wal_path").value_name("WAL_PATH").help("the value of the '%p' keyword (according to 'archive_command')."));
    for (name, short, help) in COMPRESSIONS {
        let mut a = Arg::new(*name).long(*name).action(ArgAction::SetTrue).help(*help);
        if let Some(s) = short {
            a = a.short(*s);
        }
        cmd = cmd.arg(a);
    }
    cmd = cmd
        .group(ArgGroup::new("compression").args(COMPRESSIONS.iter().map(|c| c.0)).multiple(false))
        .arg(Arg::new("compression_level").long("compression-level")
            .help("A compression level for the specified compression algorithm"))
        .arg(Arg::new("tag").long("tag").action(ArgAction::Append).conflicts_with("tags")
            .help("Tags to be added to archived WAL files in cloud storage"))
        .arg(tag_arg("history-tags", "Tags to be added to archived history files in cloud storage"))
        .arg(Arg::new("history_tag").long("history-tag").action(ArgAction::Append).conflicts_with("history_tags")
            .help("Tags to be added to archived history files in cloud storage"))
        .arg(Arg::new("kms_key_name").long("kms-key-name").help("GCS KMS key name (ignored for aws-s3)"))
        .arg(Arg::new("encryption").short('e').long("encryption").value_name("ENCRYPTION")
            .value_parser(["AES256", "aws:kms"]).help("S3 server-side encryption (not supported)"))
        .arg(Arg::new("sse_kms_key_id").long("sse-kms-key-id").help("AWS KMS key ID (not supported)"))
        .arg(Arg::new("encryption_scope").long("encryption-scope").help("Azure encryption scope (ignored for aws-s3)"))
        .arg(Arg::new("max_block_size").long("max-block-size").help("Azure only (ignored for aws-s3)"))
        .arg(Arg::new("max_concurrency").long("max-concurrency").help("Azure only (ignored for aws-s3)"))
        .arg(Arg::new("max_single_put_size").long("max-single-put-size").help("Azure only (ignored for aws-s3)"));

    let (m, mut ca) = match parse(cmd, NAME, args) {
        Ok(v) => v,
        Err(code) => return code,
    };
    let cli_err = |msg: String| {
        eprintln!("{NAME}: error: {msg}");
        ExitCode::Cli.code()
    };
    let level = match m.get_one::<String>("compression_level").map(|v| CompressionLevel::parse(v)).transpose() {
        Ok(l) => l,
        Err(e) => return cli_err(format!("argument --compression-level: {e}")),
    };
    let compression = match COMPRESSIONS.iter().find(|c| m.get_flag(c.0)) {
        None => Compression::None,
        Some(c) => match Compression::from_cli(c.0) {
            Ok(c) => c,
            Err(e) => return cli_err(e.to_string()),
        },
    };
    if m.get_one::<String>("encryption").is_some() || m.get_one::<String>("sse_kms_key_id").is_some() {
        return cli_err("S3 server-side encryption options (-e/--encryption, --sse-kms-key-id) are not supported".into());
    }
    match (appended_tags(&m, "tag"), appended_tags(&m, "history_tag")) {
        (Ok(t), Ok(h)) => {
            if !t.is_empty() {
                ca.tags = t;
            }
            if !h.is_empty() {
                ca.history_tags = h;
            }
        }
        (Err(e), _) | (_, Err(e)) => return cli_err(e),
    }

    // Read wal_path from the environment if we are a hook script. Errors here
    // are uncaught exceptions in the original (exit 1).
    let wal_path = match is_hook_script() {
        Err(e) => {
            log::error(&e);
            return 1;
        }
        Ok(true) => match std::env::var("BARMAN_FILE") {
            Ok(f) => f,
            Err(_) => {
                log::error("Expected environment variable BARMAN_FILE not set");
                return 1;
            }
        },
        Ok(false) => match m.get_one::<String>("wal_path") {
            Some(p) => p.clone(),
            None => {
                log::error("the following arguments are required: wal_path");
                return 1;
            }
        },
    };
    if !is_any_xlog_file(&wal_path) {
        log::error(&format!("{wal_path} is an invalid name for a WAL file"));
        return ExitCode::Cli.code();
    }

    let server = ca.server_name.clone();
    let history_tags = ca.history_tags.clone();
    run_with_store("Barman cloud WAL archiver", ca, |store| async move {
        let tags = if is_history_file(&wal_path) { Some(&history_tags[..]) } else { None };
        let key = archive_wal(&store, &server, &wal_path, compression, level, tags)
            .await
            .map_err(|e| Abort::General(e.to_string()))?;
        log::debug(&format!("Uploaded {wal_path} to {key}"));
        Ok(())
    })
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
