//! backup-list / backup-show / Catalog against the original Python commands
//! on a synthetic catalog in MinIO (`BARMAN_RS_IT=1`, see tests/compat/env.sh).
//! Fixtures: `tests/fixtures/catalog/<id>/backup.info`, written by the real
//! `barman.infofile.BackupInfo` (tests/compat/oracle/gen_catalog.py).

#[path = "../../core/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, Output};

use barman_cloud_core::catalog::{BackupKey, Catalog};
use barman_cloud_core::cloud_args::CloudArgs;
use barman_cloud_core::compression::{Compression, CompressionError};
use barman_cloud_core::s3::Store;
use bytes::Bytes;
use serde_json::{json, Map, Value};

const BIN: &str = env!("CARGO_BIN_EXE_barman-cloud");
const IMPORTS: &str = "import barman.clients.cloud_backup_list, barman.clients.cloud_backup_show";
const SERVER: &str = "srv";

fn uniq(name: &str) -> String {
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("it-{name}-{n}")
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/catalog")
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

/// Extra objects of each backup besides `backup.info`.
const DATA: &[(&str, &[&str])] = &[
    ("20261201T000000", &["data.tar.gz", "data_0001.tar.gz", "data_0002.tar.gz"]),
    ("20261202T000000", &["data.tar.zst"]),
    ("20261203T000000", &["data.tar"]),
    ("20261204T000000", &["data.tar", "16400.tar.gz", "16400_0001.tar.gz", "164001.tar", "data.weird"]),
    ("20261205T090005", &["data.tar.gz"]),
    ("20261206T000000", &["data.tar.gz"]),
    ("20261207T000000", &["data.tar.gz"]),
    ("20261208T000000", &["data.tar.gz"]),
    ("20261210T000000", &["data.tar"]), // no backup.info at all
    // unsupported compressions are still enumerated; a second main file replaces the first
    (
        "20261211T000000",
        &["data.tar.bz2", "data.tar.gz", "data_0001.tar.bz2", "16500.tar.lz4", "16500_0001.tar.snappy"],
    ),
    ("20261217T180001", &["data.tar.gz", "16390.tar", "16391.tar.zst"]),
    ("20261217T210000", &["data.tar"]),
];

const WALS: &[&str] = &[
    "0000000100000000/000000010000000000000001",
    "0000000100000000/000000010000000000000002.gz",
    "0000000100000000/000000010000000000000003.zst",
    "0000000100000000/000000010000000000000004.partial",
    "0000000100000000/000000010000000000000005.bz2",
    "0000000100000000/000000010000000000000006",
    "0000000100000000/000000010000000000000006.gz",
    "0000000100000000/junk.txt",
    "0000000100000000/000000010000000000000007.gz.tmp",
    "00000002.history",
    "00000002.history.gz",
    "0000000200000000/000000020000000000000001",
];

async fn seed(env: &common::MinioEnv, prefix: &str) -> Store {
    let store = Store::new(&cloud_args(env, prefix), 1).await.unwrap();
    let put = |key: String, body: &'static [u8]| {
        let store = store.clone();
        async move { store.put(&key, Bytes::from_static(body), None).await.unwrap() }
    };
    let base = format!("{prefix}/{SERVER}/base");
    for entry in std::fs::read_dir(fixtures()).unwrap() {
        let dir = entry.unwrap().path();
        let id = dir.file_name().unwrap().to_string_lossy().into_owned();
        let info = std::fs::read(dir.join("backup.info")).unwrap();
        store.put(&format!("{base}/{id}/backup.info"), Bytes::from(info), None).await.unwrap();
    }
    for (id, files) in DATA {
        for f in *files {
            put(format!("{base}/{id}/{f}"), b"x").await;
        }
    }
    // an unreadable backup.info is skipped with a warning
    put(format!("{base}/20261209T000000/backup.info"), b"this is not a backup info\n").await;
    // annotations: `keep` is read with readline(), so the trailing newline is kept
    put(format!("{base}/20261201T000000/annotations/keep"), b"full").await;
    put(format!("{base}/20261202T000000/annotations/keep"), b"standalone\nignored").await;
    // not a backup directory
    put(format!("{base}/stray-file"), b"x").await;
    for w in WALS {
        put(format!("{prefix}/{SERVER}/wals/{w}"), b"w").await;
    }
    store
}

fn url(env: &common::MinioEnv, prefix: &str) -> String {
    format!("s3://{}/{}", env.bucket, prefix)
}

fn rust(name: &str, args: &[&str]) -> Output {
    Command::new(BIN).arg(name).args(args).output().unwrap()
}

fn python(name: &str, args: &[&str]) -> Output {
    common::oracle(name, args)
}

fn code(o: &Output) -> i32 {
    o.status.code().unwrap_or(-1)
}

/// `ERROR: ...` message of the last stderr line that has one (timestamp/pid stripped).
fn error_message(o: &Output) -> Option<String> {
    String::from_utf8_lossy(&o.stderr).lines().rev().find_map(|l| l.find("ERROR: ").map(|i| l[i..].to_string()))
}

fn same_output(what: &str, r: &Output, p: &Output) {
    assert_eq!(code(r), code(p), "{what}: exit code (rust stderr: {})", String::from_utf8_lossy(&r.stderr));
    assert_eq!(String::from_utf8_lossy(&r.stdout), String::from_utf8_lossy(&p.stdout), "{what}: stdout differs");
    assert_eq!(r.stdout, p.stdout, "{what}: stdout bytes differ");
}

fn backup_ids() -> Vec<String> {
    let mut ids: Vec<String> =
        std::fs::read_dir(fixtures()).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
    ids.sort();
    ids
}

#[test]
fn list_equals_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("list");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(seed(&env, &prefix));
    let u = url(&env, &prefix);
    let a = ["--endpoint-url", env.endpoint.as_str(), u.as_str(), SERVER];

    for fmt in ["json", "console"] {
        let mut args = a.to_vec();
        args.extend(["--format", fmt]);
        let r = rust("barman-cloud-backup-list", &args);
        let p = python("barman-cloud-backup-list", &args);
        assert_eq!(code(&p), 0, "oracle failed: {}", String::from_utf8_lossy(&p.stderr));
        assert!(!p.stdout.is_empty());
        same_output(&format!("list --format {fmt}"), &r, &p);
        // both warn about the unreadable backup.info
        assert!(String::from_utf8_lossy(&r.stderr).contains("Unable to open backup.info file for 20261209T000000"));
    }
    // default format is console
    let r = rust("barman-cloud-backup-list", &a);
    let p = python("barman-cloud-backup-list", &a);
    same_output("list default", &r, &p);
    // the unicode name and the keep annotation are in the json
    let mut args = a.to_vec();
    args.extend(["--format", "json"]);
    let out = String::from_utf8(rust("barman-cloud-backup-list", &args).stdout).unwrap();
    assert!(out.contains("\\ud83d\\ude00"), "non-ASCII must be \\u escaped like ensure_ascii");
    assert!(out.is_ascii());
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["backups_list"].as_array().unwrap().len(), 13);
}

#[test]
fn show_equals_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("show");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(seed(&env, &prefix));
    let u = url(&env, &prefix);

    let mut refs: Vec<String> =
        ["nightly", "latest", "last", "first", "oldest", "last-failed"].iter().map(|s| s.to_string()).collect();
    refs.extend(backup_ids());
    refs.push("야간 백업 \u{1F600} \"q\"".into());
    for r in &refs {
        for fmt in ["json", "console"] {
            let args = ["--endpoint-url", env.endpoint.as_str(), u.as_str(), SERVER, r.as_str(), "--format", fmt];
            let rr = rust("barman-cloud-backup-show", &args);
            let pp = python("barman-cloud-backup-show", &args);
            same_output(&format!("show {r} --format {fmt}"), &rr, &pp);
            if code(&pp) == 0 {
                assert!(!pp.stdout.is_empty());
            }
        }
    }
    // the three cases of the task: name, latest, real id
    let args = |r: &'static str| {
        ["--endpoint-url", env.endpoint.as_str(), u.as_str(), SERVER, r, "--format", "json"].map(String::from)
    };
    for r in ["nightly", "latest", "20261217T180001"] {
        let a = args(r);
        let a: Vec<&str> = a.iter().map(String::as_str).collect();
        let out = rust("barman-cloud-backup-show", &a);
        assert_eq!(code(&out), 0, "{r}");
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(v["cloud"]["backup_id"].is_string(), "{r}: top level key is the server_name field");
    }
}

#[test]
fn show_missing_backup_exit_code_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("missing");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(seed(&env, &prefix));
    let u = url(&env, &prefix);
    let ep = env.endpoint.as_str();

    // (what, args) each run with --format json
    let mut cases: Vec<(&str, Vec<String>)> = vec![];
    for (what, id) in [
        ("id without backup.info", "20200101T000000"),
        ("unknown name", "nope"),
        ("ambiguous name", "dup"),
        ("no backup.info dir", "20261210T000000"),
        ("unreadable backup.info", "20261209T000000"),
    ] {
        cases.push((
            what,
            vec![
                "--endpoint-url".into(),
                ep.into(),
                u.clone(),
                SERVER.into(),
                id.into(),
                "--format".into(),
                "json".into(),
            ],
        ));
    }
    cases.push((
        "missing bucket",
        vec![
            "--endpoint-url".into(),
            ep.into(),
            format!("s3://no-such-bucket-{}/p", uniq("b")),
            SERVER.into(),
            "latest".into(),
            "--format".into(),
            "json".into(),
        ],
    ));
    cases.push((
        "unreachable endpoint",
        vec![
            "--endpoint-url".into(),
            "http://127.0.0.1:1".into(),
            u.clone(),
            SERVER.into(),
            "20261217T180001".into(),
            "--format".into(),
            "json".into(),
        ],
    ));
    cases.push((
        "empty server",
        vec![
            "--endpoint-url".into(),
            ep.into(),
            u.clone(),
            "other".into(),
            "latest".into(),
            "--format".into(),
            "json".into(),
        ],
    ));
    for (what, args) in &cases {
        let a: Vec<&str> = args.iter().map(String::as_str).collect();
        let r = rust("barman-cloud-backup-show", &a);
        let p = python("barman-cloud-backup-show", &a);
        assert_eq!(
            code(&r),
            code(&p),
            "{what}: exit code; rust: {:?} python: {:?}",
            error_message(&r),
            error_message(&p)
        );
        assert_eq!(r.stdout, p.stdout, "{what}: stdout");
        println!("{what}: exit {} | {:?}", code(&r), error_message(&r));
    }
    // exact stderr for the id-without-backup.info case
    let a = ["--endpoint-url", ep, u.as_str(), SERVER, "20200101T000000"];
    let (r, p) = (rust("barman-cloud-backup-show", &a), python("barman-cloud-backup-show", &a));
    assert_eq!(code(&r), 1);
    assert_eq!(error_message(&r), error_message(&p));
    assert_eq!(error_message(&r).unwrap(), "ERROR: Backup 20200101T000000 for server srv does not exist");
    // unknown name: same message after the common prefix
    let a = ["--endpoint-url", ep, u.as_str(), SERVER, "nope"];
    let (r, p) = (rust("barman-cloud-backup-show", &a), python("barman-cloud-backup-show", &a));
    assert_eq!(code(&r), 4);
    assert_eq!(error_message(&r), error_message(&p));

    // list on a missing bucket / unreachable endpoint
    let nb = format!("s3://no-such-bucket-{}/p", uniq("b"));
    for (what, a) in [
        ("list missing bucket", ["--endpoint-url", ep, nb.as_str(), SERVER]),
        ("list unreachable", ["--endpoint-url", "http://127.0.0.1:1", u.as_str(), SERVER]),
    ] {
        let (r, p) = (rust("barman-cloud-backup-list", &a), python("barman-cloud-backup-list", &a));
        assert_eq!(code(&r), code(&p), "{what}: rust {:?} python {:?}", error_message(&r), error_message(&p));
        assert_eq!(r.stdout, p.stdout);
        println!("{what}: exit {}", code(&r));
    }

    // --test: ok / missing bucket / unreachable
    for (what, cmd) in [("list", "barman-cloud-backup-list"), ("show", "barman-cloud-backup-show")] {
        let extra: Vec<&str> = if what == "show" { vec!["latest"] } else { vec![] };
        for (case, ep2, u2) in
            [("ok", ep, u.clone()), ("no bucket", ep, nb.clone()), ("unreachable", "http://127.0.0.1:1", u.clone())]
        {
            let mut a = vec!["--test", "--endpoint-url", ep2, u2.as_str(), SERVER];
            a.extend(&extra);
            let (r, p) = (rust(cmd, &a), python(cmd, &a));
            assert_eq!(code(&r), code(&p), "{cmd} --test {case}");
            println!("{cmd} --test {case}: exit {}", code(&r));
        }
    }
}

#[test]
fn usage_errors_exit_3() {
    let o = rust("barman-cloud-backup-list", &["only-one-arg"]);
    assert_eq!(code(&o), 3);
    let o = rust("barman-cloud-backup-show", &["s3://b/p", "srv"]);
    assert_eq!(code(&o), 3);
    let o = rust("barman-cloud-backup-list", &["http://not-s3/x", "srv"]);
    assert_eq!(code(&o), 3);
}

/// Compression of a file like Python's `BackupFileInfo.compression` (the first object's).
fn comp_name(keys: &[BackupKey]) -> Value {
    match keys.first().map(|k| &k.compression) {
        None | Some(Ok(Compression::None)) => Value::Null,
        Some(Ok(Compression::Gzip)) => json!("gzip"),
        Some(Ok(Compression::Zstd)) => json!("zstd"),
        Some(Err(CompressionError::Unsupported(n))) => json!(n),
    }
}

#[test]
fn catalog_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("catalog");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let store = rt.block_on(seed(&env, &prefix));
    let u = url(&env, &prefix);

    let names = [
        "latest",
        "last",
        "first",
        "oldest",
        "last-failed",
        "nightly",
        "dup",
        "nope",
        "20261217T180001",
        "20200101T000000",
    ];
    let script = common::oracle_script("catalog_dump.py");
    let mut args: Vec<&str> = vec![script.as_str(), env.endpoint.as_str(), u.as_str(), SERVER];
    args.extend(names);
    let py = common::oracle("python", &args);
    assert!(py.status.success(), "{}", String::from_utf8_lossy(&py.stderr));
    let expected: Value = serde_json::from_slice(&py.stdout).unwrap();

    let got = rt.block_on(async {
        let mut cat = Catalog::new(store, SERVER).await;
        let backups = cat.backups().await.unwrap().clone();
        let mut resolve = Map::new();
        let mut all: Vec<String> = names.iter().map(|s| s.to_string()).collect();
        all.extend(backups.keys().cloned());
        for n in &all {
            resolve.insert(
                n.clone(),
                match cat.resolve(n).await {
                    Ok(id) => json!(id),
                    Err(e) => json!(format!("ERR: {e}")),
                },
            );
        }
        let mut files = Map::new();
        let mut keep = Map::new();
        for (id, info) in &backups {
            let mut one = Map::new();
            for (oid, keys) in cat.backup_files(info, true).await.unwrap().data {
                let comp = comp_name(&keys);
                let names: Vec<&str> = keys.iter().map(|k| k.key.as_str()).collect();
                one.insert(oid, json!({"keys": names, "compression": comp}));
            }
            files.insert(id.clone(), Value::Object(one));
            keep.insert(id.clone(), cat.keep_target(id).await.unwrap().map_or(Value::Null, Value::String));
        }
        // the uncached read path agrees with the cached one
        for id in backups.keys() {
            assert_eq!(cat.keep_target(id).await.unwrap(), cat.keep_target_with(id, false).await.unwrap());
        }
        let wals: BTreeMap<String, String> = cat.wal_paths().await.unwrap().clone();
        json!({
            "resolve": resolve,
            "files": files,
            "wals": wals,
            "keep": keep,
            "unreadable": cat.unreadable_backups(),
        })
    });
    assert_eq!(got, expected, "rust:\n{got:#}\npython:\n{expected:#}");
    // sanity: the interesting cases are really present
    assert_eq!(got["resolve"]["latest"], "20261217T210000");
    assert_eq!(got["resolve"]["last-failed"], "20261217T190000");
    assert_eq!(got["files"]["20261204T000000"]["16400"]["keys"].as_array().unwrap().len(), 2);
    // bzip2/lz4/snappy objects are enumerated (not an error), with the main file replaced by the last one
    let f = &got["files"]["20261211T000000"];
    assert_eq!(f["data"]["keys"].as_array().unwrap().len(), 2);
    assert!(f["data"]["keys"][0].as_str().unwrap().ends_with("data.tar.gz"));
    assert_eq!(f["16500"]["compression"], "lz4");
    assert_eq!(f["16500"]["keys"].as_array().unwrap().len(), 2);
    assert_eq!(
        got["wals"]["000000010000000000000006"],
        format!("{prefix}/srv/wals/0000000100000000/000000010000000000000006.gz")
    );
}

#[test]
fn missing_files_is_an_error_unless_allowed() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("missingfiles");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let store = rt.block_on(seed(&env, &prefix));
    rt.block_on(async {
        let mut cat = Catalog::new(store, SERVER).await;
        // the FAILED fixture has no data file
        let info = cat.backups().await.unwrap().get("20261217T190000").unwrap().clone();
        assert!(cat.backup_files(&info, false).await.is_err());
        let files = cat.backup_files(&info, true).await.unwrap();
        assert_eq!(files.data.len(), 1);
        assert!(files.data[0].1.is_empty());
        // unsupported compression is recorded per object instead of failing the enumeration
        let info = cat.backups().await.unwrap().get("20261211T000000").unwrap().clone();
        let files = cat.backup_files(&info, false).await.unwrap();
        let lz4 = &files.data[1].1[0];
        assert!(lz4.key.ends_with("16500.tar.lz4"));
        assert_eq!(lz4.compression, Err(CompressionError::Unsupported("lz4".into())));
        assert_eq!(files.data[0].1[1].compression, Err(CompressionError::Unsupported("bzip2".into())));
    });
}
