#![allow(dead_code)]
use std::path::PathBuf;
use std::process::{Command, Output};

/// MinIO connection settings for integration tests (see tests/compat/env.sh).
#[derive(Debug, Clone)]
pub struct MinioEnv {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
}

/// `true` when `BARMAN_RS_IT=1`; otherwise prints a loud one-line
/// `SKIPPED` notice for the current test straight to stderr (not through
/// `eprintln!`, which the test harness captures for passing tests).
pub fn it_enabled() -> bool {
    if std::env::var("BARMAN_RS_IT").ok().as_deref() == Some("1") {
        return true;
    }
    use std::io::Write;
    let name = std::thread::current().name().unwrap_or("?").to_string();
    let _ = writeln!(std::io::stderr(), "SKIPPED (BARMAN_RS_IT unset): {name}");
    false
}

/// Returns Some only when `BARMAN_RS_IT=1`; otherwise tests should skip.
pub fn minio() -> Option<MinioEnv> {
    if !it_enabled() {
        return None;
    }
    let get = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    Some(MinioEnv {
        endpoint: get("S3_ENDPOINT", "http://127.0.0.1:59000"),
        bucket: get("S3_BUCKET", "test"),
        access_key: get("AWS_ACCESS_KEY_ID", "minioadmin"),
        secret_key: get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region: get("AWS_DEFAULT_REGION", "us-east-1"),
    })
}

/// Runs a command from the oracle venv (original Python barman) and returns its output.
pub fn oracle(cmd: &str, args: &[&str]) -> Output {
    let bin: PathBuf = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/compat/oracle/venv/bin").join(cmd);
    Command::new(&bin).args(args).output().unwrap_or_else(|e| panic!("failed to run oracle {}: {e}", bin.display()))
}

/// Gate for oracle (original Python barman) tests: `false` (skip) when
/// `BARMAN_RS_IT` is unset; when it is `1`, panics loudly if the oracle venv
/// cannot run `python -c <imports>` (run `make oracle-venv`).
pub fn oracle_ready(imports: &str) -> bool {
    if !it_enabled() {
        return false;
    }
    let out = oracle("python", &["-c", imports]);
    assert!(
        out.status.success(),
        "oracle python missing or broken (make oracle-venv): {}",
        String::from_utf8_lossy(&out.stderr)
    );
    true
}

/// Path of a helper script in tests/compat/oracle.
pub fn oracle_script(name: &str) -> String {
    format!("{}/../../tests/compat/oracle/{name}", env!("CARGO_MANIFEST_DIR"))
}
