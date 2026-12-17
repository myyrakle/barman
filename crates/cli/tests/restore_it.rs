//! barman-cloud-restore against a live PostgreSQL 17 (see tests/pgit/mod.rs):
//! backups written by the original Python barman (gzip, zstd) and by the Rust
//! backup are restored with the Rust command and started; plus error paths
//! and a file-level comparison with the original on a synthetic backup.

#[path = "../../core/tests/common/mod.rs"]
mod common;
mod pgit;

use barman_cloud_core::cloud_args::CloudArgs;
use barman_cloud_core::s3::Store;
use bytes::Bytes;
use pgit::*;

const SERVER: &str = "srv";

fn only_backup_id(prefix: &str) -> String {
    let ids = backup_ids(prefix, SERVER);
    assert_eq!(ids.len(), 1, "expected one backup, got {ids:?}");
    ids[0].clone()
}

/// Rust barman-cloud-restore in the container, mapping the tablespace.
fn rust_restore(prefix: &str, id: &str, r: &Restored) -> std::process::Output {
    let ts = format!("{TABLESPACE}:{}", r.ts_dir);
    rust("barman-cloud-restore", &["--endpoint-url", ENDPOINT, "--tablespace", &ts, &url(prefix), SERVER, id, &r.dir])
}

fn python_backup(prefix: &str, compression: &str) {
    let u = url(prefix);
    ok(&python(
        "barman-cloud-backup",
        &[compression, "--user", "postgres", "--immediate-checkpoint", "--endpoint-url", ENDPOINT, &u, SERVER],
    ));
}

fn with_write_load<T>(f: impl FnOnce() -> T) -> T {
    let mut load = spawn(&["pgbench", "-n", "-c", "2", "-T", "600", LOAD_DB]);
    let r = f();
    let _ = exec_root(&["pkill", "-INT", "-f", "pgbench -n -c 2 -T 600"]);
    let _ = load.wait();
    r
}

fn assert_tablespace_at(r: &Restored) {
    let loc = psql_ok(
        RESTORE_PORT,
        "postgres",
        &format!("SELECT pg_tablespace_location(oid) FROM pg_tablespace WHERE spcname = '{TABLESPACE}'"),
    );
    assert_eq!(loc.trim(), r.ts_dir);
}

/// Review focus: existing production backups are gzip backups written by
/// the original. Restored while a write load ran, replayed to the end of WAL.
#[test]
fn python_gzip_backup_rust_restore_checksums_equal() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-gz");
    let before = checksums(5432);
    with_write_load(|| python_backup(&prefix, "--gzip"));
    let id = only_backup_id(&prefix);
    assert!(list(&prefix).iter().any(|(k, _)| k.ends_with("/data.tar.gz")));

    let mut r = Restored::new("rgz");
    ok(&rust_restore(&prefix, &id, &r));
    r.start();
    r.assert_backup_label_used(&field(&backup_info(&prefix, SERVER, &id), "begin_xlog"));
    assert_eq!(checksums(RESTORE_PORT), before);
    assert_tablespace_at(&r);
}

#[test]
fn python_zstd_backup_rust_restore() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-zst");
    let before = checksums(5432);
    python_backup(&prefix, "--zstd");
    let id = only_backup_id(&prefix);
    assert!(list(&prefix).iter().any(|(k, _)| k.ends_with("/data.tar.zst")));

    let mut r = Restored::new("rzst");
    ok(&rust_restore(&prefix, &id, &r));
    r.start_immediate();
    r.assert_backup_label_used(&field(&backup_info(&prefix, SERVER, &id), "begin_xlog"));
    assert_eq!(checksums(RESTORE_PORT), before);
    assert_tablespace_at(&r);
}

/// Rust backup split in many parts, restored with the tablespace remapped;
/// the restore name is resolved (`latest`).
#[test]
fn rust_backup_rust_restore_with_tablespace_remap() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-rs");
    let before = checksums(5432);
    let u = url(&prefix);
    ok(&rust(
        "barman-cloud-backup",
        &[
            "--user",
            "postgres",
            "--immediate-checkpoint",
            "--endpoint-url",
            ENDPOINT,
            "--zstd",
            "--max-archive-size",
            "2MB",
            &u,
            SERVER,
        ],
    ));
    let id = only_backup_id(&prefix);
    let keys: Vec<String> = list(&prefix).into_iter().map(|(k, _)| k).collect();
    assert!(keys.iter().any(|k| k.ends_with("/data_0002.tar.zst")), "expected split archives: {keys:?}");

    let mut r = Restored::new("rrs");
    ok(&rust_restore(&prefix, "latest", &r));
    // the original layout: pg_tblspc/<oid> -> mapped location, pg_wal present
    let oid = psql_ok(5432, "postgres", &format!("SELECT oid FROM pg_tablespace WHERE spcname = '{TABLESPACE}'"));
    let link = ok(&exec(&["readlink", &format!("{}/pg_tblspc/{}", r.dir, oid.trim())]));
    assert_eq!(link.trim(), r.ts_dir);
    ok(&exec(&["test", "-d", &format!("{}/pg_wal", r.dir)]));
    r.start();
    r.assert_backup_label_used(&field(&backup_info(&prefix, SERVER, &id), "begin_xlog"));
    assert_eq!(checksums(RESTORE_PORT), before);
    assert_tablespace_at(&r);
}

// ---- synthetic backup (fixture backup.info + small archives) ----

const FIXTURE_ID: &str = "20261217T180001";

fn tar_of(entries: &[(&str, &[u8])], dirs: &[&str], links: &[(&str, &str)]) -> Vec<u8> {
    let mut b = tar::Builder::new(Vec::new());
    for d in dirs {
        let mut h = tar::Header::new_ustar();
        h.set_entry_type(tar::EntryType::Directory);
        h.set_mode(0o700);
        h.set_size(0);
        h.set_mtime(1_700_000_000);
        h.set_uid(0);
        h.set_gid(0);
        h.set_cksum();
        b.append_data(&mut h, d, std::io::empty()).unwrap();
    }
    for (name, data) in entries {
        let mut h = tar::Header::new_ustar();
        h.set_mode(0o600);
        h.set_size(data.len() as u64);
        h.set_mtime(1_700_000_123);
        h.set_uid(0);
        h.set_gid(0);
        h.set_cksum();
        b.append_data(&mut h, name, *data).unwrap();
    }
    for (name, target) in links {
        let mut h = tar::Header::new_ustar();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_mode(0o777);
        h.set_size(0);
        h.set_mtime(1_700_000_000);
        h.set_uid(0);
        h.set_gid(0);
        b.append_link(&mut h, name, target).unwrap();
    }
    b.into_inner().unwrap()
}

fn gz(b: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
    std::io::Write::write_all(&mut e, b).unwrap();
    e.finish().unwrap()
}

/// Seeds `<prefix>/srv/base/20261217T180001` (tablespaces `tbs1` 16390 and
/// `tbs 2` 16391) with the given archives, from the host side of MinIO.
fn seed(prefix: &str, objects: Vec<(&str, Vec<u8>)>) {
    let m = common::minio().expect("BARMAN_RS_IT env");
    let args = CloudArgs {
        endpoint_url: Some(m.endpoint.clone()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}/{prefix}", m.bucket),
        server_name: SERVER.into(),
        ..Default::default()
    };
    let info = std::fs::read(format!("{}/tests/fixtures/catalog/{FIXTURE_ID}/backup.info", env!("CARGO_MANIFEST_DIR")))
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let store = Store::new(&args, 1).await.unwrap();
        let base = format!("{prefix}/{SERVER}/base/{FIXTURE_ID}");
        store.put(&format!("{base}/backup.info"), Bytes::from(info), None).await.unwrap();
        for (name, body) in objects {
            store.put(&format!("{base}/{name}"), Bytes::from(body), None).await.unwrap();
        }
    });
}

fn synthetic_objects() -> Vec<(&'static str, Vec<u8>)> {
    let big: Vec<u8> = (0..3_000_000u32).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect();
    vec![
        (
            "data.tar.gz",
            gz(&tar_of(
                &[("PG_VERSION", b"17\n"), ("global/pg_control", b"control")],
                &["global", "pg_tblspc", "base", "base/1"],
                &[],
            )),
        ),
        (
            "data_0001.tar.gz",
            gz(&tar_of(&[("base/1/16384", &big), ("backup_label", b"label")], &["base/1"], &[("base/1/lnk", "16384")])),
        ),
        ("16390.tar", tar_of(&[("PG_17_202406281/1/16500", b"ts1")], &["PG_17_202406281", "PG_17_202406281/1"], &[])),
        (
            "16391.tar.zst",
            zstd::encode_all(
                &tar_of(&[("PG_17_202406281/1/16600", &big[..100_000])], &["PG_17_202406281"], &[])[..],
                3,
            )
            .unwrap(),
        ),
    ]
}

struct Dirs {
    root: String,
}

impl Dirs {
    fn new(tag: &str) -> Self {
        let root = format!("/var/lib/postgresql/{}", uniq(tag));
        ok(&exec(&["mkdir", "-p", &root]));
        Dirs { root }
    }
    fn p(&self, s: &str) -> String {
        format!("{}/{s}", self.root)
    }
}

impl Drop for Dirs {
    fn drop(&mut self) {
        let _ = exec(&["rm", "-rf", &self.root]);
    }
}

fn restore_args<'a>(prefix_url: &'a str, dest: &'a str, ts1: &'a str, ts2: &'a str) -> Vec<&'a str> {
    vec!["--endpoint-url", ENDPOINT, "--tablespace", ts1, "--tablespace", ts2, prefix_url, SERVER, FIXTURE_ID, dest]
}

/// `type mode size link` of every entry plus file contents and mtimes.
fn tree(dir: &str) -> String {
    ok(&exec(&[
        "sh",
        "-c",
        "cd \"$0\" && find . ! -type l -printf '%P|%y|%m|%s\\n' | sort && find . -type l -printf '%P|%m|%l\\n' | sort && find . -type f -printf '%P %T@ ' -exec md5sum {} \\; | sort",
        dir,
    ]))
}

/// Rust and Python restore the same synthetic backup (split gzip data,
/// plain and zstd tablespaces, remapped) into identical trees.
#[test]
fn synthetic_backup_same_tree_as_python() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-syn");
    seed(&prefix, synthetic_objects());
    let d = Dirs::new("syn");
    let u = url(&prefix);
    let mut trees = Vec::new();
    for (who, f) in [("rust", rust as fn(&str, &[&str]) -> std::process::Output), ("python", python)] {
        let dest = d.p(&format!("{who}/pgdata"));
        let ts1 = format!("tbs1:{}", d.p(&format!("{who}/t1")));
        let ts2 = format!("tbs 2:{}", d.p(&format!("{who}/x/../t2")));
        ok(&f("barman-cloud-restore", &restore_args(&u, &dest, &ts1, &ts2)));
        trees.push(tree(&d.p(who)).replace(&d.p(who), "<root>"));
    }
    assert_eq!(trees[0], trees[1], "\nrust:\n{}\npython:\n{}", trees[0], trees[1]);
    assert!(trees[0].contains("pgdata/pg_tblspc/16390|777|<root>/t1"), "{}", trees[0]);
    assert!(trees[0].contains("<root>/t2"), "realpath'ed remap: {}", trees[0]);
    assert!(trees[0].contains("pgdata/pg_wal|d|755|"), "{}", trees[0]);
}

#[test]
fn restore_into_nonempty_dir_fails() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-nonempty");
    seed(&prefix, synthetic_objects());
    let d = Dirs::new("nonempty");
    let u = url(&prefix);
    let dest = d.p("pgdata");
    ok(&exec(&["sh", "-c", "mkdir -p \"$0\" && echo x > \"$0/keep\"", &dest]));
    let (ts1, ts2) = (format!("tbs1:{}", d.p("t1")), format!("tbs 2:{}", d.p("t2")));
    let r = rust("barman-cloud-restore", &restore_args(&u, &dest, &ts1, &ts2));
    let p = python("barman-cloud-restore", &restore_args(&u, &dest, &ts1, &ts2));
    assert_eq!(code(&r), code(&p), "rust: {}\npython: {}", text(&r), text(&p));
    assert_eq!(code(&r), 1);
    assert!(text(&r).contains(&format!("Destination {dest} already exists and it is not empty")), "{}", text(&r));
    assert_eq!(ok(&exec(&["ls", "-A", &dest])).trim(), "keep");

    // a non-empty tablespace location fails before anything is extracted
    let dest2 = d.p("pgdata2");
    ok(&exec(&["sh", "-c", "mkdir -p \"$0\" && echo x > \"$0/keep\"", &d.p("t2")]));
    let r = rust("barman-cloud-restore", &restore_args(&u, &dest2, &ts1, &ts2));
    let p = python("barman-cloud-restore", &restore_args(&u, &dest2, &ts1, &ts2));
    assert_eq!(code(&r), code(&p), "rust: {}\npython: {}", text(&r), text(&p));
    assert_eq!(code(&r), 1);
    assert!(
        text(&r).contains(&format!("Destination {} already exists and it is not empty", d.p("t2"))),
        "{}",
        text(&r)
    );
    assert!(!exec(&["test", "-e", &dest2]).status.success(), "nothing restored");
}

/// An object with an unsupported compression fails like the original
/// without the codec module (exit 1), but before anything is written.
#[test]
fn unsupported_compression_fails_before_writing() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-lz4");
    let mut objs = synthetic_objects();
    objs.retain(|(n, _)| *n != "16391.tar.zst");
    objs.push(("16391.tar.lz4", b"\x04\x22\x4d\x18not really lz4".to_vec()));
    seed(&prefix, objs);
    let d = Dirs::new("lz4");
    let u = url(&prefix);
    let run = |who: &str| {
        let dest = d.p(&format!("{who}/pgdata"));
        let ts1 = format!("tbs1:{}", d.p(&format!("{who}/t1")));
        let ts2 = format!("tbs 2:{}", d.p(&format!("{who}/t2")));
        let a = restore_args(&u, &dest, &ts1, &ts2);
        if who == "rust" {
            rust("barman-cloud-restore", &a)
        } else {
            python("barman-cloud-restore", &a)
        }
    };
    let r = run("rust");
    let p = run("python");
    assert_eq!(code(&r), code(&p), "rust: {}\npython: {}", text(&r), text(&p));
    assert_eq!(code(&r), 1);
    assert!(text(&r).contains("ERROR: Unsupported compression: lz4 (object "), "{}", text(&r));
    assert!(text(&p).contains("Missing required python module: lz4"), "{}", text(&p));
    assert!(!exec(&["test", "-e", &d.p("rust")]).status.success(), "rust wrote something: {}", tree(&d.root));
}

/// Missing backup and a bad relocation rule: same exit codes as the original.
#[test]
fn error_exit_codes_match_python() {
    let Some(_g) = start() else { return };
    let prefix = uniq("rs-err");
    seed(&prefix, synthetic_objects());
    let d = Dirs::new("err");
    let u = url(&prefix);
    let dest = d.p("pgdata");
    for args in [
        vec!["--endpoint-url", ENDPOINT, u.as_str(), SERVER, "20200101T000000", dest.as_str()],
        vec!["--endpoint-url", ENDPOINT, u.as_str(), SERVER, "no-such-name", dest.as_str()],
        vec!["--endpoint-url", ENDPOINT, "--tablespace", "nocolon", u.as_str(), SERVER, FIXTURE_ID, dest.as_str()],
        vec!["--endpoint-url", ENDPOINT, u.as_str(), SERVER, "auto", dest.as_str(), "--target-tli", "7"],
    ] {
        let r = rust("barman-cloud-restore", &args);
        let p = python("barman-cloud-restore", &args);
        assert_eq!(code(&r), code(&p), "{args:?}\nrust: {}\npython: {}", text(&r), text(&p));
        assert_ne!(code(&r), 0);
    }
    assert!(!exec(&["test", "-e", &dest]).status.success());
}
