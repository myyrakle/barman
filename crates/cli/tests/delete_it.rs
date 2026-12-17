//! barman-cloud-backup-delete against the original Python command on
//! synthetic catalogs in MinIO (`BARMAN_RS_IT=1`, see tests/compat/env.sh).
//!
//! `backup.info` files are written by the real Python `BackupInfo`
//! (tests/compat/oracle/gen_delete_catalog.py) with end times relative to
//! the current time. Both commands compute the recovery window from their
//! own "now"; every backup is at least 12 hours away from any window
//! boundary, so the seconds between the two runs cannot change a decision.

#[path = "../../core/tests/common/mod.rs"]
mod common;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};

use barman_cloud_core::cloud_args::CloudArgs;
use barman_cloud_core::s3::Store;
use bytes::Bytes;
use chrono::{Duration, SecondsFormat, Utc};
use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_barman-cloud");
const CMD: &str = "barman-cloud-backup-delete";
const SERVER: &str = "srv";

fn uniq(name: &str) -> String {
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("it-del-{name}-{n}")
}

fn wal(tli: u32, log: u32, seg: u32) -> String {
    format!("{tli:08X}{log:08X}{seg:08X}")
}

#[derive(Clone)]
struct B {
    /// End time, hours before now.
    age_h: i64,
    status: &'static str,
    tli: u32,
    /// begin/end WAL are segments 0x10/0x11 of this log.
    log: u32,
    name: Option<&'static str>,
    keep: Option<&'static str>,
    tablespace: bool,
}

fn b(age_days: i64, status: &'static str, tli: u32, log: u32) -> B {
    B { age_h: age_days * 24, status, tli, log, name: None, keep: None, tablespace: false }
}

impl B {
    fn name(mut self, n: &'static str) -> B {
        self.name = Some(n);
        self
    }
    fn keep(mut self, k: &'static str) -> B {
        self.keep = Some(k);
        self
    }
    fn tablespace(mut self) -> B {
        self.tablespace = true;
        self
    }
}

struct Catalog {
    backups: Vec<B>,
    /// (tli, logs) whose segments 0x0E..=0x13 exist.
    wals: Vec<(u32, std::ops::RangeInclusive<u32>)>,
    /// Extra keys under `wals/`.
    extra_wals: Vec<String>,
}

/// Objects (relative to the prefix) of a catalog, `backup.info` from Python.
fn objects(cat: &Catalog) -> Vec<(String, Vec<u8>)> {
    let now = Utc::now();
    let mut spec = vec![];
    let mut out: Vec<(String, Vec<u8>)> = vec![];
    for x in &cat.backups {
        let end = now - Duration::hours(x.age_h);
        let begin = end - Duration::minutes(10);
        let id = begin.format("%Y%m%dT%H%M%S").to_string();
        let started = x.status == "STARTED";
        spec.push(json!({
            "id": id,
            "status": x.status,
            "timeline": if started { Value::Null } else { json!(x.tli) },
            "begin_time": begin.to_rfc3339_opts(SecondsFormat::Micros, false),
            "end_time": if started { Value::Null } else { json!(end.to_rfc3339_opts(SecondsFormat::Micros, false)) },
            "begin_wal": wal(x.tli, x.log, 0x10),
            "end_wal": if started { Value::Null } else { json!(wal(x.tli, x.log, 0x11)) },
            "backup_name": x.name,
            "tablespaces": if x.tablespace { json!([["ts", 16400, "/mnt/ts"]]) } else { json!([]) },
        }));
        let base = format!("{SERVER}/base/{id}");
        let mut files = vec!["data.tar.gz", "data_0001.tar.gz", "data_0002.tar.gz", "data.weird"];
        if x.tablespace {
            files.extend(["16400.tar", "16400_0001.tar"]);
        }
        if x.status == "FAILED" {
            files = vec!["data.tar.gz"];
        }
        for f in files {
            out.push((format!("{base}/{f}"), b"x".to_vec()));
        }
        if let Some(k) = x.keep {
            out.push((format!("{base}/annotations/keep"), k.as_bytes().to_vec()));
        }
    }
    let mut child = common_oracle_cmd("python")
        .arg(common::oracle_script("gen_delete_catalog.py"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(Value::Array(spec).to_string().as_bytes()).unwrap();
    let res = child.wait_with_output().unwrap();
    assert!(res.status.success());
    let infos: serde_json::Map<String, Value> = serde_json::from_slice(&res.stdout).unwrap();
    for (id, text) in infos {
        out.push((format!("{SERVER}/base/{id}/backup.info"), text.as_str().unwrap().as_bytes().to_vec()));
    }
    for (tli, logs) in &cat.wals {
        for log in logs.clone() {
            for seg in 0x0E..=0x13u32 {
                let ext = ["", ".gz", ".zst", ".bz2"][(seg % 4) as usize];
                out.push((format!("{SERVER}/wals/{tli:08X}{log:08X}/{}{ext}", wal(*tli, log, seg)), b"w".to_vec()));
            }
            out.push((
                format!("{SERVER}/wals/{tli:08X}{log:08X}/{}.00000028.backup", wal(*tli, log, 0x10)),
                b"w".to_vec(),
            ));
        }
    }
    for k in &cat.extra_wals {
        out.push((format!("{SERVER}/wals/{k}"), b"w".to_vec()));
    }
    out
}

fn common_oracle_cmd(cmd: &str) -> Command {
    let bin = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/compat/oracle/venv/bin").join(cmd);
    Command::new(bin)
}

fn cloud_args(env: &common::MinioEnv, prefix: &str) -> CloudArgs {
    CloudArgs {
        endpoint_url: Some(env.endpoint.clone()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}/{}", env.bucket, prefix),
        server_name: SERVER.into(),
        ..Default::default()
    }
}

async fn seed(env: &common::MinioEnv, prefix: &str, objs: &[(String, Vec<u8>)]) {
    let store = Store::new(&cloud_args(env, prefix), 1).await.unwrap();
    let mut set = tokio::task::JoinSet::new();
    for (k, v) in objs {
        if set.len() >= 32 {
            set.join_next().await.unwrap().unwrap();
        }
        let (s, k, v) = (store.clone(), format!("{prefix}/{k}"), Bytes::from(v.clone()));
        set.spawn(async move { s.put(&k, v, None).await.unwrap() });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
}

async fn remaining(env: &common::MinioEnv, prefix: &str) -> BTreeSet<String> {
    let store = Store::new(&cloud_args(env, prefix), 1).await.unwrap();
    store
        .list(&format!("{prefix}/"), None)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.key[prefix.len() + 1..].to_string())
        .collect()
}

fn url(env: &common::MinioEnv, prefix: &str) -> String {
    format!("s3://{}/{}", env.bucket, prefix)
}

fn rust(args: &[String]) -> Output {
    Command::new(BIN).arg(CMD).args(args).output().unwrap()
}

fn python(args: &[String]) -> Output {
    let a: Vec<&str> = args.iter().map(String::as_str).collect();
    common::oracle(CMD, &a)
}

fn code(o: &Output) -> i32 {
    o.status.code().unwrap_or(-1)
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

fn args(endpoint: &str, u: &str, extra: &[&str]) -> Vec<String> {
    let mut a: Vec<String> = vec!["--endpoint-url".into(), endpoint.into()];
    a.extend(extra.iter().map(|s| s.to_string()));
    a.push(u.into());
    a.push(SERVER.into());
    a
}

/// Catalog A: keep:full, keep:standalone, FAILED, STARTED, a tablespace and
/// a timeline switch.
fn catalog_a() -> Catalog {
    Catalog {
        backups: vec![
            b(40, "DONE", 1, 1).name("first"),
            b(35, "DONE", 1, 2).keep("full"),
            b(30, "FAILED", 1, 3),
            b(25, "DONE", 1, 4).keep("standalone"),
            b(20, "DONE", 1, 5),
            b(16, "DONE", 1, 6).tablespace(),
            b(12, "STARTED", 1, 7),
            b(9, "DONE", 1, 8).name("nine"),
            b(6, "DONE", 1, 9),
            b(3, "DONE", 2, 0xA),
            b(1, "DONE", 2, 0xB),
        ],
        wals: vec![(1, 0..=0xA), (2, 0xA..=0xC)],
        extra_wals: vec![
            "00000002.history".into(),
            "00000002.history.gz".into(),
            "00000001.history".into(),
            "0000000100000001/junk.txt".into(),
            format!("0000000100000005/{}.partial", wal(1, 5, 0x14)),
            "not-a-dir-object".into(),
            "badprefix/000000010000000000000001".into(),
        ],
    }
}

/// Catalog B: no keep:full; the oldest backup is keep:standalone, so the
/// next deletions clean WALs while protecting its range.
fn catalog_b() -> Catalog {
    Catalog {
        backups: vec![
            b(30, "DONE", 1, 1).keep("standalone"),
            b(20, "DONE", 1, 3).name("second"),
            b(10, "DONE", 1, 5),
            b(5, "FAILED", 1, 6),
            b(2, "DONE", 1, 7),
        ],
        wals: vec![(1, 0..=8)],
        extra_wals: vec![
            "00000001.history".into(),
            format!("0000000100000001/{}.partial", wal(1, 1, 0x11)),
            format!("0000000100000004/{}.partial", wal(1, 4, 0x11)),
        ],
    }
}

/// Catalog C: only plain DONE backups, several obsolete at once (prefix and
/// WAL cache behaviour across consecutive deletions).
fn catalog_c() -> Catalog {
    Catalog {
        backups: vec![
            b(50, "DONE", 1, 1),
            b(40, "DONE", 1, 2),
            b(30, "DONE", 1, 4),
            b(20, "DONE", 1, 6),
            b(1, "DONE", 1, 8),
        ],
        wals: vec![(1, 0..=9)],
        extra_wals: vec!["00000001.history".into()],
    }
}

/// Catalog D: the oldest backup is the only one on timeline 1. The
/// original protects timeline 1 anyway (it skips the deleted backup by
/// object identity, which never matches the re-read `backup.info`).
fn catalog_d() -> Catalog {
    Catalog {
        backups: vec![b(30, "DONE", 1, 1), b(20, "DONE", 2, 3), b(10, "DONE", 2, 5), b(2, "DONE", 3, 7)],
        wals: vec![(1, 0..=3), (2, 2..=6), (3, 6..=8)],
        extra_wals: vec!["00000002.history".into(), "00000003.history".into()],
    }
}

const CASES: &[&[&str]] = &[
    &["-r", "RECOVERY WINDOW OF 7 DAYS"],
    &["-r", "RECOVERY WINDOW OF 2 WEEKS"],
    &["-r", "RECOVERY WINDOW OF 1 MONTHS"],
    &["-r", "recovery window of 1 month"],
    &["-r", "REDUNDANCY 2"],
    &["-r", "REDUNDANCY 1"],
    &["-r", "REDUNDANCY 0"],
    &["-r", "REDUNDANCY 2", "-m", "4"],
    &["-r", "RECOVERY WINDOW OF 7 DAYS", "-m", "6"],
    &["-r", "RECOVERY WINDOW OF 7 DAYS", "--minimum-redundancy", "1"],
    &["-b", "first"],
    &["-b", "nine"],
    &["-b", "oldest"],
    &["-b", "latest"],
    &["-b", "last-failed"],
    &["-r", "RECOVERY WINDOW OF 14d"],
    &["-r", "main"],
    &["-b", "nope"],
    &["-b", "20200101T000000"],
    &["-b", "first", "-m", "20"],
    &["-b", "first", "-m", "1"],
];

/// `--dry-run` stdout and exit code equal Python's for every case.
fn dry_run_parity(cat: Catalog, name: &str, extra_cases: &[Vec<String>]) {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    let prefix = uniq(name);
    let objs = objects(&cat);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(seed(&env, &prefix, &objs));
    let u = url(&env, &prefix);
    let ids: Vec<String> = objs
        .iter()
        .filter_map(|(k, _)| k.strip_suffix("/backup.info").map(|k| k.rsplit('/').next().unwrap().to_string()))
        .collect();
    let mut cases: Vec<Vec<String>> = CASES.iter().map(|c| c.iter().map(|s| s.to_string()).collect()).collect();
    cases.extend(ids.iter().map(|id| vec!["-b".to_string(), id.clone()]));
    cases.extend(extra_cases.iter().cloned());
    let mut deleting = 0;
    for c in &cases {
        let mut extra: Vec<&str> = c.iter().map(String::as_str).collect();
        extra.push("--dry-run");
        let a = args(&env.endpoint, &u, &extra);
        let (r, p) = (rust(&a), python(&a));
        assert_eq!(code(&r), code(&p), "{name} {c:?}: exit code\nrust: {}\npython: {}", stderr(&r), stderr(&p));
        assert_eq!(
            String::from_utf8_lossy(&r.stdout),
            String::from_utf8_lossy(&p.stdout),
            "{name} {c:?}: stdout\nrust stderr: {}",
            stderr(&r)
        );
        if !p.stdout.is_empty() {
            deleting += 1;
        }
        println!("{name} {c:?}: exit {} lines {}", code(&r), p.stdout.split(|b| *b == b'\n').count() - 1);
    }
    assert!(deleting >= 5, "the cases must actually delete something");
    // dry run deleted nothing
    let left = rt.block_on(remaining(&env, &prefix));
    assert_eq!(left, objs.iter().map(|(k, _)| k.clone()).collect::<BTreeSet<_>>());
}

#[test]
fn dry_run_matches_python_catalog_a() {
    dry_run_parity(catalog_a(), "a", &[]);
}

#[test]
fn dry_run_matches_python_catalog_b() {
    dry_run_parity(catalog_b(), "b", &[]);
}

#[test]
fn dry_run_matches_python_catalog_d() {
    dry_run_parity(catalog_d(), "d", &[]);
}

#[test]
fn dry_run_matches_python_catalog_c() {
    let small: Vec<Vec<String>> = ["1", "2", "3"]
        .iter()
        .map(|n| vec!["-r".into(), "REDUNDANCY 1".into(), "--batch-size".into(), n.to_string()])
        .collect();
    dry_run_parity(catalog_c(), "c", &small);
}

/// Runs the same command for real on two copies of `cat`: Rust on one,
/// Python on the other; the remaining objects must be identical.
fn real_parity(cat: &Catalog, name: &str, extra: &[&str]) -> BTreeSet<String> {
    let env = common::minio().unwrap();
    let objs = objects(cat);
    let (pr, pp) = (uniq(&format!("{name}-rs")), uniq(&format!("{name}-py")));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(seed(&env, &pr, &objs));
    rt.block_on(seed(&env, &pp, &objs));
    let r = rust(&args(&env.endpoint, &url(&env, &pr), extra));
    let p = python(&args(&env.endpoint, &url(&env, &pp), extra));
    assert_eq!(code(&r), code(&p), "{name} {extra:?}: exit code\nrust: {}\npython: {}", stderr(&r), stderr(&p));
    let (lr, lp) = (rt.block_on(remaining(&env, &pr)), rt.block_on(remaining(&env, &pp)));
    assert_eq!(lr, lp, "{name} {extra:?}: remaining objects differ");
    assert!(lr.len() < objs.len(), "{name} {extra:?}: something must be deleted");
    // the Python view of both catalogs is the same after the deletion
    for fmt in ["json", "console"] {
        let la = python_list(&env.endpoint, &url(&env, &pr), fmt);
        let lb = python_list(&env.endpoint, &url(&env, &pp), fmt);
        assert_eq!(la, lb, "{name}: list --format {fmt}");
        let rl = rust_list(&env.endpoint, &url(&env, &pr), fmt);
        assert_eq!(rl, la, "{name}: rust list --format {fmt}");
    }
    lr
}

fn python_list(endpoint: &str, u: &str, fmt: &str) -> String {
    let o = common::oracle("barman-cloud-backup-list", &["--endpoint-url", endpoint, "--format", fmt, u, SERVER]);
    assert_eq!(code(&o), 0, "{}", stderr(&o));
    String::from_utf8(o.stdout).unwrap()
}

fn rust_list(endpoint: &str, u: &str, fmt: &str) -> String {
    let o = Command::new(BIN)
        .args(["barman-cloud-backup-list", "--endpoint-url", endpoint, "--format", fmt, u, SERVER])
        .output()
        .unwrap();
    assert_eq!(code(&o), 0, "{}", stderr(&o));
    String::from_utf8(o.stdout).unwrap()
}

#[test]
fn delete_by_id_then_python_list_consistent() {
    let Some(_) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    let left = real_parity(&catalog_a(), "byname", &["-b", "first"]);
    // the oldest backup and the WALs before the next one are gone, history files stay
    assert!(!left.iter().any(|k| k.starts_with("srv/wals/0000000100000001/")));
    assert!(left.contains("srv/wals/00000001.history"));
    real_parity(&catalog_a(), "byid9", &["-b", "nine"]);
    // previous backup is keep:standalone: no WAL cleanup by id
    real_parity(&catalog_b(), "b-byname", &["-b", "second", "--batch-size", "2"]);
    real_parity(&catalog_b(), "b-latest", &["-b", "latest"]);
}

#[test]
fn retention_delete_matches_python() {
    let Some(_) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    let left = real_parity(&catalog_a(), "a-win7", &["-r", "RECOVERY WINDOW OF 7 DAYS"]);
    // history files are never deleted, the WALs of timeline 2 are kept
    assert!(left.contains("srv/wals/00000002.history") && left.contains("srv/wals/00000001.history"));
    assert!(left.iter().any(|k| k.starts_with("srv/wals/000000020000000A/")));
    real_parity(&catalog_a(), "a-red2", &["-r", "REDUNDANCY 2"]);
    let left = real_parity(&catalog_b(), "b-red1", &["-r", "REDUNDANCY 1"]);
    // the standalone backup's WAL range survives
    assert!(left.contains(&format!("srv/wals/0000000100000001/{}.gz", wal(1, 1, 0x11))));
    assert!(left.contains(&format!("srv/wals/0000000100000001/{}.00000028.backup", wal(1, 1, 0x10))));
    real_parity(&catalog_c(), "c-red1", &["-r", "REDUNDANCY 1", "--batch-size", "3"]);
    real_parity(&catalog_d(), "d-red1", &["-r", "REDUNDANCY 1"]);
    let left = real_parity(&catalog_d(), "d-red3", &["-r", "REDUNDANCY 3"]);
    // timeline 1 WALs survive although no backup is left on it
    assert!(left.iter().any(|k| k.starts_with("srv/wals/0000000100000000/")));
    real_parity(&catalog_c(), "c-win", &["-r", "RECOVERY WINDOW OF 3 WEEKS", "-m", "2"]);
    real_parity(&catalog_c(), "c-lockcheck", &["-r", "REDUNDANCY 2", "--check-object-lock", "--batch-size", "2"]);
}

/// More than 1000 keys (ListObjectsV2 and DeleteObjects page at 1000):
/// the WAL listing equals Python's `get_wal_paths`, and a whole WAL prefix
/// holding 1100 objects is deleted like Python does.
#[test]
fn over_1000_keys_list_and_prefix_delete_match_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    // 1100 WALs that survive (logs 0x20..=0x24, after the newest backup) and
    // 1100 objects under the log-0 prefix, which is deleted as a whole.
    let live: Vec<String> = (0x20..=0x24u32)
        .flat_map(|log| (0..220u32).map(move |seg| format!("{:08X}{log:08X}/{}", 1, wal(1, log, seg))))
        .collect();
    let junk: Vec<String> = (0..1100).map(|i| format!("0000000100000000/junk-{i:05}")).collect();
    let cat = Catalog {
        backups: vec![b(30, "DONE", 1, 2), b(10, "DONE", 1, 0x10)],
        wals: vec![(1, 0..=3)],
        extra_wals: live.iter().chain(&junk).cloned().collect(),
    };

    // listing: Rust catalog vs Python CloudBackupCatalog on the same objects
    let objs = objects(&cat);
    let p = uniq("page-list");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(seed(&env, &p, &objs));
    let u = url(&env, &p);
    let script = common::oracle_script("catalog_dump.py");
    let py = common::oracle("python", &[script.as_str(), env.endpoint.as_str(), u.as_str(), SERVER]);
    assert!(py.status.success(), "{}", String::from_utf8_lossy(&py.stderr));
    let py: Value = serde_json::from_slice(&py.stdout).unwrap();
    let rs = rt.block_on(async {
        let store = Store::new(&cloud_args(&env, &p), 1).await.unwrap();
        let mut c = barman_cloud_core::catalog::Catalog::new(store, SERVER).await;
        c.wal_paths().await.unwrap().clone()
    });
    assert!(rs.len() > 1100, "only {} WALs listed", rs.len());
    assert_eq!(serde_json::to_value(&rs).unwrap(), py["wals"], "WAL listing differs from Python");

    // prefix delete: same remaining objects as Python, every junk key gone
    let left = real_parity(&cat, "page-del", &["-r", "REDUNDANCY 1"]);
    assert!(!left.iter().any(|k| k.contains("/junk-")), "prefix not fully deleted");
    for k in &live {
        assert!(left.contains(&format!("{SERVER}/wals/{k}")), "{k} must survive");
    }
}

// ------------------------------------------------------- failure injection

/// HTTP proxy in front of MinIO. Answers 403 AccessDenied to a
/// `DeleteObjects` (or single `DeleteObject`) request mentioning the
/// marker; with `md5` set, every `DeleteObjects` gets the 400
/// `MissingContentMD5` some S3-compatible stores send. `DeleteObjects`
/// requests are recorded as (headers, body).
/// Requests seen by the proxy: (header lines, body).
type Seen = Arc<Mutex<Vec<(Vec<String>, Vec<u8>)>>>;

struct FailProxy {
    endpoint: String,
    marker: Arc<Mutex<Option<String>>>,
    md5: Arc<std::sync::atomic::AtomicBool>,
    seen: Seen,
}

#[derive(Clone)]
struct ProxyState {
    marker: Arc<Mutex<Option<String>>>,
    md5: Arc<std::sync::atomic::AtomicBool>,
    seen: Seen,
}

fn start_proxy(upstream: &str) -> FailProxy {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let up = upstream.trim_start_matches("http://").trim_end_matches('/').to_string();
    let st = ProxyState { marker: Arc::default(), md5: Arc::default(), seen: Arc::default() };
    let st2 = st.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let (up, st) = (up.clone(), st2.clone());
            std::thread::spawn(move || {
                let _ = proxy_one(conn, &up, &st);
            });
        }
    });
    FailProxy { endpoint, marker: st.marker, md5: st.md5, seen: st.seen }
}

fn error_response(client: &mut TcpStream, status: &str, code: &str, message: &str) -> std::io::Result<()> {
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message></Error>"
    );
    write!(
        client,
        "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    )
}

fn proxy_one(client: TcpStream, up: &str, st: &ProxyState) -> std::io::Result<()> {
    let mut reader = BufReader::new(client.try_clone()?);
    let mut client = client;
    let mut head: Vec<String> = vec![];
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Ok(());
        }
        if line == "\r\n" {
            break;
        }
        head.push(line);
    }
    let header = |name: &str| {
        head.iter().skip(1).find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
        })
    };
    if header("expect").is_some_and(|v| v.eq_ignore_ascii_case("100-continue")) {
        client.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let len: usize = header("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    let mut body = vec![0; len];
    reader.read_exact(&mut body)?;
    let is_bulk = head[0].starts_with("POST ") && head[0].contains("?delete");
    let is_single = head[0].starts_with("DELETE ");
    if is_bulk {
        st.seen.lock().unwrap().push((head.clone(), body.clone()));
        if st.md5.load(std::sync::atomic::Ordering::SeqCst) {
            return error_response(
                &mut client,
                "400 Bad Request",
                "MissingContentMD5",
                "Missing required header for this request: Content-Md5.",
            );
        }
    }
    let marker = st.marker.lock().unwrap().clone();
    let hit = marker
        .as_deref()
        .is_some_and(|m| (is_bulk && String::from_utf8_lossy(&body).contains(m)) || (is_single && head[0].contains(m)));
    if hit {
        return error_response(&mut client, "403 Forbidden", "AccessDenied", "Access Denied.");
    }
    let mut upstream = TcpStream::connect(up)?;
    let mut req = head[0].clone();
    for l in &head[1..] {
        let k = l.split(':').next().unwrap_or("").trim().to_ascii_lowercase();
        if k == "connection" || k == "expect" {
            continue;
        }
        req.push_str(l);
    }
    req.push_str("Connection: close\r\n\r\n");
    upstream.write_all(req.as_bytes())?;
    upstream.write_all(&body)?;
    let mut resp = vec![];
    upstream.read_to_end(&mut resp)?;
    client.write_all(&resp)?;
    Ok(())
}

/// A failing delete midway: same exit code and the same objects left as
/// Python; a backup whose data could not be deleted keeps its backup.info.
#[test]
fn failure_midway_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    let proxy = start_proxy(&env.endpoint);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let cat = catalog_c();
    let objs = objects(&cat);
    let ids: Vec<String> = objs
        .iter()
        .filter_map(|(k, _)| k.strip_suffix("/backup.info").map(|k| k.rsplit('/').next().unwrap().to_string()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    // (what, marker, args, expected exit)
    let cases: Vec<(&str, String, Vec<&str>, i32)> = vec![
        // the second obsolete backup's data part fails: exit 1 after the first one is fully gone
        ("data part", format!("{}/data_0001", ids[1]), vec!["-r", "REDUNDANCY 1", "--batch-size", "1"], 1),
        ("data batch", format!("{}/data_0001", ids[1]), vec!["-r", "REDUNDANCY 1"], 1),
        // backup.info of the first one cannot be deleted
        ("backup.info", format!("{}/backup.info", ids[0]), vec!["-r", "REDUNDANCY 1"], 1),
        // an individual WAL (log 2, the first backup's range): logged, exit 0
        ("wal", wal(1, 2, 0x0E), vec!["-r", "REDUNDANCY 4"], 0),
        // a whole prefix: exit 4
        ("prefix", wal(1, 0, 0x0E), vec!["-r", "REDUNDANCY 4"], 4),
    ];
    for (what, marker, extra, expected) in cases {
        *proxy.marker.lock().unwrap() = Some(marker.clone());
        let (pr, pp) = (uniq("fail-rs"), uniq("fail-py"));
        rt.block_on(seed(&env, &pr, &objs));
        rt.block_on(seed(&env, &pp, &objs));
        let r = rust(&args(&proxy.endpoint, &url(&env, &pr), &extra));
        let p = python(&args(&proxy.endpoint, &url(&env, &pp), &extra));
        assert_eq!(code(&p), expected, "{what}: python exit\n{}", stderr(&p));
        assert_eq!(code(&r), expected, "{what}: rust exit\n{}", stderr(&r));
        let (lr, lp) = (rt.block_on(remaining(&env, &pr)), rt.block_on(remaining(&env, &pp)));
        assert_eq!(lr, lp, "{what}: remaining objects differ\nrust: {}\npython: {}", stderr(&r), stderr(&p));
        // never a listed backup with missing data
        for id in &ids {
            if lr.contains(&format!("srv/base/{id}/backup.info")) {
                assert!(
                    lr.contains(&format!("srv/base/{id}/data.tar.gz"))
                        || what.starts_with("data")
                        || what == "backup.info",
                    "{what}: {id}"
                );
            }
        }
        if what.starts_with("data") {
            assert!(lr.contains(&format!("srv/base/{}/backup.info", ids[1])));
            assert!(lr.contains(&format!("srv/base/{}/data_0001.tar.gz", ids[1])));
            assert!(!lr.contains(&format!("srv/base/{}/backup.info", ids[0])));
        }
        if what == "backup.info" {
            assert!(lr.contains(&format!("srv/base/{}/backup.info", ids[0])));
            assert!(!lr.contains(&format!("srv/base/{}/data.tar.gz", ids[0])));
        }
        println!("{what}: exit {} | left {}", code(&r), lr.len());
    }
}

/// `--check-object-lock` on a bucket with Object Lock: a legal hold on one
/// data part of the second obsolete backup stops it like in the original.
#[test]
fn object_lock_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    use aws_sdk_s3::types::{ObjectLockLegalHold, ObjectLockLegalHoldStatus};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let bucket = format!("lock-{}", uniq("b").replace('_', "-").to_lowercase());
    let bucket = &bucket[..bucket.len().min(60)];
    let lenv = common::MinioEnv { bucket: bucket.to_string(), ..env.clone() };
    let objs = objects(&catalog_c());
    let ids: Vec<String> = objs
        .iter()
        .filter_map(|(k, _)| k.strip_suffix("/backup.info").map(|k| k.rsplit('/').next().unwrap().to_string()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let (pr, pp) = ("rs".to_string(), "py".to_string());
    let hold = |on: bool| {
        let lenv = lenv.clone();
        let ids = ids.clone();
        async move {
            let store = Store::new(&cloud_args(&lenv, "x"), 1).await.unwrap();
            for p in ["rs", "py"] {
                let status = if on { ObjectLockLegalHoldStatus::On } else { ObjectLockLegalHoldStatus::Off };
                store
                    .client()
                    .put_object_legal_hold()
                    .bucket(&lenv.bucket)
                    .key(format!("{p}/srv/base/{}/data_0001.tar.gz", ids[1]))
                    .legal_hold(ObjectLockLegalHold::builder().status(status).build())
                    .send()
                    .await
                    .unwrap();
            }
        }
    };
    rt.block_on(async {
        let store = Store::new(&cloud_args(&lenv, "x"), 1).await.unwrap();
        store.client().create_bucket().bucket(&lenv.bucket).object_lock_enabled_for_bucket(true).send().await.unwrap();
        seed(&lenv, &pr, &objs).await;
        seed(&lenv, &pp, &objs).await;
    });
    rt.block_on(hold(true));
    let extra = ["-r", "REDUNDANCY 1", "--check-object-lock"];
    let r = rust(&args(&env.endpoint, &url(&lenv, &pr), &extra));
    let p = python(&args(&env.endpoint, &url(&lenv, &pp), &extra));
    rt.block_on(hold(false));
    assert_eq!(code(&p), 1, "python: {}", stderr(&p));
    assert_eq!(code(&r), 1, "rust: {}", stderr(&r));
    assert!(stderr(&r).contains("Cannot delete locked object"), "{}", stderr(&r));
    let (lr, lp) = (rt.block_on(remaining(&lenv, &pr)), rt.block_on(remaining(&lenv, &pp)));
    assert_eq!(lr, lp, "rust: {}\npython: {}", stderr(&r), stderr(&p));
    assert!(lr.contains(&format!("srv/base/{}/backup.info", ids[1])));
    assert!(!lr.contains(&format!("srv/base/{}/backup.info", ids[0])));
}

/// Stores that reject `DeleteObjects` with `MissingContentMD5`: both fall
/// back to one `DeleteObject` per key, with the same outcome (including a
/// failing single delete and a failing prefix).
#[test]
fn missing_content_md5_fallback_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready("import barman.clients.cloud_backup_delete"));
    let proxy = start_proxy(&env.endpoint);
    proxy.md5.store(true, std::sync::atomic::Ordering::SeqCst);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let objs = objects(&catalog_c());
    let ids: Vec<String> = objs
        .iter()
        .filter_map(|(k, _)| k.strip_suffix("/backup.info").map(|k| k.rsplit('/').next().unwrap().to_string()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let cases: Vec<(&str, Option<String>, Vec<&str>, i32)> = vec![
        ("all ok", None, vec!["-r", "REDUNDANCY 1", "--batch-size", "2"], 0),
        (
            "single data delete fails",
            Some(format!("{}/data_0001", ids[1])),
            vec!["-r", "REDUNDANCY 1", "--batch-size", "2"],
            1,
        ),
        ("single wal delete fails", Some(wal(1, 2, 0x0E)), vec!["-r", "REDUNDANCY 4"], 0),
        ("prefix delete fails", Some(wal(1, 0, 0x0F)), vec!["-r", "REDUNDANCY 4"], 4),
    ];
    for (what, marker, extra, expected) in cases {
        *proxy.marker.lock().unwrap() = marker;
        let (pr, pp) = (uniq("md5-rs"), uniq("md5-py"));
        rt.block_on(seed(&env, &pr, &objs));
        rt.block_on(seed(&env, &pp, &objs));
        let r = rust(&args(&proxy.endpoint, &url(&env, &pr), &extra));
        let p = python(&args(&proxy.endpoint, &url(&env, &pp), &extra));
        assert_eq!(code(&p), expected, "{what}: python exit\n{}", stderr(&p));
        assert_eq!(code(&r), expected, "{what}: rust exit\n{}", stderr(&r));
        assert!(stderr(&r).contains("Falling back to deleting this file individually"), "{what}: {}", stderr(&r));
        let (lr, lp) = (rt.block_on(remaining(&env, &pr)), rt.block_on(remaining(&env, &pp)));
        assert_eq!(lr, lp, "{what}: remaining objects differ\nrust: {}\npython: {}", stderr(&r), stderr(&p));
        assert!(lr.len() < objs.len(), "{what}: the fallback deleted nothing");
        if what == "all ok" {
            for id in &ids[..4] {
                assert!(
                    !lr.contains(&format!("srv/base/{id}/backup.info"))
                        && !lr.contains(&format!("srv/base/{id}/data.tar.gz")),
                    "{id}"
                );
            }
        }
        println!("{what}: exit {} | left {}", code(&r), lr.len());
    }
}

/// Every `DeleteObjects` request carries a valid `Content-MD5`.
#[test]
fn delete_objects_sends_content_md5() {
    let Some(env) = common::minio() else { return };
    use md5::Digest;
    let proxy = start_proxy(&env.endpoint);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let objs = objects(&catalog_c());
    let pr = uniq("md5hdr");
    rt.block_on(seed(&env, &pr, &objs));
    let r = rust(&args(&proxy.endpoint, &url(&env, &pr), &["-r", "REDUNDANCY 1", "--batch-size", "3"]));
    assert_eq!(code(&r), 0, "{}", stderr(&r));
    let seen = proxy.seen.lock().unwrap().clone();
    assert!(seen.len() >= 3, "{}", seen.len());
    for (head, body) in &seen {
        let md5 = head.iter().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim().eq_ignore_ascii_case("content-md5").then(|| v.trim().to_string())
        });
        assert_eq!(md5, Some(aws_smithy_types::base64::encode(md5::Md5::digest(body))), "{head:?}");
    }
}

#[test]
fn usage_errors_exit_3() {
    for a in [
        vec!["s3://b/p", "srv"],
        vec!["-b", "x", "-r", "REDUNDANCY 1", "s3://b/p", "srv"],
        vec!["-b", "x", "-m", "-1", "s3://b/p", "srv"],
        vec!["-b", "x", "--batch-size", "x", "s3://b/p", "srv"],
    ] {
        let o = Command::new(BIN).arg(CMD).args(&a).output().unwrap();
        assert_eq!(code(&o), 3, "{a:?}");
    }
}
