//! Common CLI arguments of the barman-cloud commands
//! (port of `clients/cloud_cli.py::create_argument_parser`).

use crate::exit::CliError;
use clap::{Arg, ArgAction, ArgMatches, Command};

#[derive(Debug, Clone, Default)]
pub struct CloudArgs {
    pub endpoint_url: Option<String>,
    pub cloud_provider: String,
    pub addressing_style: Option<String>,
    /// The `source_url` / `destination_url` positional.
    pub destination: String,
    pub server_name: String,
    pub tags: Vec<(String, String)>,
    pub history_tags: Vec<(String, String)>,
    /// `-v` count minus `-q` count.
    pub verbose: i8,
    pub aws_profile: Option<String>,
    pub read_timeout: Option<u64>,
    pub test: bool,
}

/// Parses one `key,value` tag like Python's csv reader (supports quoting).
pub fn parse_tag(tag: &str) -> Result<(String, String), String> {
    let mut fields: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut in_q = false;
    let mut chars = tag.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if in_q && chars.peek() == Some(&'"') => {
                cur.push('"');
                chars.next();
            }
            '"' => in_q = !in_q,
            ',' if !in_q => fields.push(std::mem::take(&mut cur)),
            c => cur.push(c),
        }
    }
    if in_q {
        return Err(format!("Error parsing tag {tag}: unterminated quote"));
    }
    fields.push(cur);
    if fields.len() != 2 {
        return Err(format!("Invalid tag format: {tag}"));
    }
    let v = fields.pop().unwrap();
    let k = fields.pop().unwrap();
    Ok((k, v))
}

/// Adds the common arguments. `--tags`/`--history-tags` are greedy (as with
/// argparse `nargs="*"`), so positionals are required only after tag
/// recovery in [`parse_cloud_args`].
pub fn add_cloud_args(cmd: Command) -> Command {
    cmd.arg(Arg::new("url").value_name("URL").help("URL of the cloud source/destination, e.g. s3://bucket/path"))
        .arg(Arg::new("server_name").value_name("SERVER_NAME").help("the name of the server as configured in Barman."))
        .arg(
            Arg::new("verbose")
                .short('v')
                .long("verbose")
                .action(ArgAction::Count)
                .conflicts_with("quiet")
                .help("increase output verbosity (e.g., -vv is more than -v)"),
        )
        .arg(
            Arg::new("quiet")
                .short('q')
                .long("quiet")
                .action(ArgAction::Count)
                .help("decrease output verbosity (e.g., -qq is less than -q)"),
        )
        .arg(
            Arg::new("test")
                .short('t')
                .long("test")
                .action(ArgAction::SetTrue)
                .help("Test cloud connectivity and exit"),
        )
        .arg(
            Arg::new("cloud_provider")
                .long("cloud-provider")
                .value_parser(["aws-s3", "azure-blob-storage", "google-cloud-storage"])
                .default_value("aws-s3")
                .help("The cloud provider to use as a storage backend"),
        )
        .arg(Arg::new("endpoint_url").long("endpoint-url").help("Override default S3 endpoint URL with the given one"))
        .arg(Arg::new("aws_profile").short('P').long("aws-profile").visible_alias("profile").help("profile name"))
        .arg(
            Arg::new("read_timeout")
                .long("read-timeout")
                .value_parser(clap::value_parser!(u64))
                .help("the time in seconds until a timeout is raised when waiting to read from a connection"),
        )
        .arg(
            Arg::new("addressing_style")
                .long("addressing-style")
                .value_parser(["auto", "virtual", "path"])
                .help("the addressing style to use for S3 requests"),
        )
        .arg(
            Arg::new("azure_credential")
                .long("azure-credential")
                .visible_alias("credential")
                .value_parser(["azure-cli", "managed-identity", "default"])
                .help("Azure credential type (unsupported)"),
        )
        .arg(tag_arg("tags", "Tags to be added to all uploaded files in cloud storage"))
}

/// Adds a `--<name> k,v [k,v ...]` argument (original `add_tag_argument`).
pub fn tag_arg(name: &'static str, help: &'static str) -> Arg {
    Arg::new(name.replace('-', "_")).long(name).num_args(0..).help(help)
}

/// Parses argv; on `--help`/`--version` prints and exits 0, on any other
/// parse error prints it and exits 3 (CLI error) instead of clap's 2.
pub fn parse_args_or_exit(cmd: Command, argv: impl IntoIterator<Item = std::ffi::OsString>) -> ArgMatches {
    use clap::error::ErrorKind;
    match cmd.try_get_matches_from(argv) {
        Ok(m) => m,
        Err(e) => {
            let _ = e.print();
            match e.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => std::process::exit(0),
                _ => std::process::exit(crate::exit::ExitCode::Cli.code()),
            }
        }
    }
}

fn last_index(m: &ArgMatches, id: &str) -> Option<usize> {
    m.indices_of(id).and_then(|i| i.max())
}

fn strings(m: &ArgMatches, id: &str) -> Vec<String> {
    m.try_get_many::<String>(id).ok().flatten().map(|v| v.cloned().collect()).unwrap_or_default()
}

/// Reads a tag option registered with [`tag_arg`]; `raw` are its raw values.
pub fn convert_tags(raw: &[String]) -> Result<Vec<(String, String)>, CliError> {
    raw.iter().map(|t| parse_tag(t).map_err(CliError::new)).collect()
}

pub fn parse_cloud_args(m: &ArgMatches) -> Result<CloudArgs, CliError> {
    let mut url = m.get_one::<String>("url").cloned();
    let mut server = m.get_one::<String>("server_name").cloned();
    let mut tags_raw = strings(m, "tags");
    let mut hist_raw =
        if m.try_contains_id("history_tags").unwrap_or(false) { strings(m, "history_tags") } else { vec![] };

    // The greedy tag options may have swallowed the trailing positionals
    // (`--tags a,b s3://bkt/p srv`); give them back from the option seen last.
    let missing = usize::from(url.is_none()) + usize::from(server.is_none());
    if missing > 0 {
        let hist_last = if hist_raw.is_empty() { None } else { last_index(m, "history_tags") };
        let tags_last = if tags_raw.is_empty() { None } else { last_index(m, "tags") };
        let src = if hist_last > tags_last { &mut hist_raw } else { &mut tags_raw };
        if src.len() < missing || src[src.len() - missing..].iter().any(|v| v.contains(',')) {
            return Err(CliError::new("the following arguments are required: URL, SERVER_NAME"));
        }
        let mut tail = src.split_off(src.len() - missing);
        if server.is_none() {
            server = tail.pop();
        }
        if url.is_none() {
            url = tail.pop();
        }
    }
    let destination = url.ok_or_else(|| CliError::new("missing URL"))?;
    let server_name = server.ok_or_else(|| CliError::new("missing SERVER_NAME"))?;

    let cloud_provider = m.get_one::<String>("cloud_provider").cloned().unwrap_or_else(|| "aws-s3".into());
    if cloud_provider != "aws-s3" {
        return Err(CliError::new(format!("cloud provider '{cloud_provider}' is not supported, only aws-s3")));
    }
    let v = *m.get_one::<u8>("verbose").unwrap_or(&0) as i16;
    let q = *m.get_one::<u8>("quiet").unwrap_or(&0) as i16;
    Ok(CloudArgs {
        endpoint_url: m.get_one::<String>("endpoint_url").cloned(),
        cloud_provider,
        addressing_style: m.get_one::<String>("addressing_style").cloned(),
        destination,
        server_name,
        tags: convert_tags(&tags_raw)?,
        history_tags: convert_tags(&hist_raw)?,
        verbose: (v - q).clamp(i8::MIN as i16, i8::MAX as i16) as i8,
        aws_profile: m.get_one::<String>("aws_profile").cloned(),
        read_timeout: m.get_one::<u64>("read_timeout").copied(),
        test: m.get_flag("test"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::S3Target;

    fn cmd() -> clap::Command {
        add_cloud_args(clap::Command::new("t"))
    }

    #[test]
    fn parses_cnpg_backup_args() {
        let argv = [
            "t",
            "--endpoint-url",
            "http://m:9000",
            "--cloud-provider",
            "aws-s3",
            "--tags",
            "a,b",
            "c,d",
            "s3://bkt/dev",
            "pg-dev",
        ];
        let m = cmd().try_get_matches_from(argv).unwrap();
        let a = parse_cloud_args(&m).unwrap();
        assert_eq!(a.endpoint_url.as_deref(), Some("http://m:9000"));
        assert_eq!(a.tags, vec![("a".into(), "b".into()), ("c".into(), "d".into())]);
        assert_eq!(S3Target::parse(&a.destination).unwrap(), S3Target { bucket: "bkt".into(), prefix: "dev".into() });
        assert_eq!(a.server_name, "pg-dev");
    }

    #[test]
    fn rejects_azure() {
        let m = cmd().try_get_matches_from(["t", "--cloud-provider", "azure-blob-storage", "s3://b/p", "s"]).unwrap();
        assert!(parse_cloud_args(&m).is_err());
    }
}
