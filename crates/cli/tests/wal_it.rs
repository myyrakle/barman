//! wal-archive / wal-restore / check-wal-archive against the original Python
//! commands on MinIO (`BARMAN_RS_IT=1`, see tests/compat/env.sh).

#[path = "../../core/tests/common/mod.rs"]
mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use barman_cloud_core::cloud_args::CloudArgs;
use barman_cloud_core::s3::Store;
use bytes::Bytes;

const BIN: &str = env!("CARGO_BIN_EXE_barman-cloud");
const IMPORTS: &str = "import barman.clients.cloud_walarchive, barman.clients.cloud_walrestore, \
                       barman.clients.cloud_check_wal_archive";
const SERVER: &str = "srv";
const SEG: &str = "000000010000000000000001";
const HIST: &str = "00000002.history";
const PARTIAL: &str = "000000010000000000000003.partial";
const BACKUP: &str = "000000010000000000000002.00000028.backup";
const CLOSED: &str = "http://127.0.0.1:1";

fn uniq(name: &str) -> String {
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("it-{name}-{n}")
}

fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(uniq(name));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Deterministic, partially compressible content (like a real WAL segment).
fn content(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    let mut v = Vec::with_capacity(len);
    while v.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        if (x >> 60) < 6 {
            v.extend_from_slice(&[0u8; 64]);
        } else {
            v.extend_from_slice(&x.to_le_bytes());
        }
    }
    v.truncate(len);
    v
}

/// Source files: name -> bytes, written into `dir`.
fn sources(dir: &Path) -> Vec<(&'static str, Vec<u8>)> {
    let files = vec![
        (SEG, content(16 << 20, 1)),
        (HIST, b"1\t0/3000000\tno recovery target specified\n".to_vec()),
        (PARTIAL, content(16 << 20, 3)),
        (BACKUP, b"START WAL LOCATION: 0/2000028 (file 000000010000000000000002)\nLABEL: x\n".to_vec()),
    ];
    for (n, b) in &files {
        std::fs::write(dir.join(n), b).unwrap();
    }
    files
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

fn err(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

async fn store(env: &common::MinioEnv, prefix: &str) -> Store {
    let ca = CloudArgs {
        endpoint_url: Some(env.endpoint.clone()),
        cloud_provider: "aws-s3".into(),
        destination: url(env, prefix),
        server_name: SERVER.into(),
        ..Default::default()
    };
    Store::new(&ca, 1).await.unwrap()
}

/// Keys under `<prefix>/srv/wals/`, relative to it.
fn wal_keys(env: &common::MinioEnv, prefix: &str) -> Vec<String> {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let s = store(env, prefix).await;
        let base = format!("{prefix}/{SERVER}/wals/");
        let mut v: Vec<String> =
            s.list(&base, None).await.unwrap().into_iter().map(|e| e.key[base.len()..].to_string()).collect();
        v.sort();
        v
    })
}

fn get_object(env: &common::MinioEnv, prefix: &str, rel: &str) -> Vec<u8> {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let s = store(env, prefix).await;
        let key = format!("{prefix}/{SERVER}/wals/{rel}");
        let o = s.client().get_object().bucket(&env.bucket).key(&key).send().await.unwrap();
        o.body.collect().await.unwrap().into_bytes().to_vec()
    })
}

fn put_object(env: &common::MinioEnv, prefix: &str, rel: &str, body: Vec<u8>) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let s = store(env, prefix).await;
        s.put(&format!("{prefix}/{SERVER}/wals/{rel}"), Bytes::from(body), None).await.unwrap();
    })
}

fn object_tags(env: &common::MinioEnv, prefix: &str, rel: &str) -> Vec<(String, String)> {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let s = store(env, prefix).await;
        let key = format!("{prefix}/{SERVER}/wals/{rel}");
        let o = s.client().get_object_tagging().bucket(&env.bucket).key(&key).send().await.unwrap();
        let mut v: Vec<(String, String)> =
            o.tag_set().iter().map(|t| (t.key().to_string(), t.value().to_string())).collect();
        v.sort();
        v
    })
}

/// Decompresses a local file with the ORIGINAL `barman.clients.cloud_compression`.
fn python_decompress(path: &Path, compression: Option<&str>) -> Vec<u8> {
    let out = path.with_extension("pydec");
    let script = format!(
        "import sys\nfrom barman.clients.cloud_compression import decompress_to_file\n\
         c = {c}\nsrc = open(sys.argv[1], 'rb'); dst = open(sys.argv[2], 'wb')\n\
         import shutil\n\
         (shutil.copyfileobj(src, dst) if c is None else decompress_to_file(src, dst, c))\ndst.close()\n",
        c = compression.map(|c| format!("'{c}'")).unwrap_or_else(|| "None".into())
    );
    let o = python("python", &["-c", &script, path.to_str().unwrap(), out.to_str().unwrap()]);
    assert!(o.status.success(), "python decompress: {}", err(&o));
    std::fs::read(out).unwrap()
}

/// (cli flag, key suffix, python compression name)
const COMPRESSIONS: &[(Option<&str>, &str, Option<&str>)] =
    &[(None, "", None), (Some("--gzip"), ".gz", Some("gzip")), (Some("--zstd"), ".zst", Some("zstd"))];

fn rel_key(name: &str, suffix: &str) -> String {
    if name.ends_with(".history") {
        format!("{name}{suffix}")
    } else {
        format!("{}/{name}{suffix}", &name[..16])
    }
}

fn archive_args<'a>(endpoint: &'a str, u: &'a str, flag: Option<&'a str>, wal: &'a str) -> Vec<&'a str> {
    let mut a = vec!["--endpoint-url", endpoint];
    if let Some(f) = flag {
        a.push(f);
    }
    a.extend([u, SERVER, wal]);
    a
}

/// `archiver` archives every source file, `restorer` restores them; content must be identical.
fn cross_check(archiver: fn(&str, &[&str]) -> Output, restorer: fn(&str, &[&str]) -> Output, tag: &str) {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let dir = tmpdir(tag);
    let files = sources(&dir);
    for (flag, suffix, pyc) in COMPRESSIONS {
        let prefix = uniq(tag);
        let u = url(&env, &prefix);
        for (name, _) in &files {
            let p = dir.join(name);
            let o = archiver("barman-cloud-wal-archive", &archive_args(&env.endpoint, &u, *flag, p.to_str().unwrap()));
            assert_eq!(code(&o), 0, "archive {name} {flag:?}: {}", err(&o));
        }
        // same key layout as the original
        let mut expected: Vec<String> = files.iter().map(|(n, _)| rel_key(n, suffix)).collect();
        expected.sort();
        assert_eq!(wal_keys(&env, &prefix), expected, "{flag:?}");

        for (name, bytes) in &files {
            let req = name.trim_end_matches(".partial");
            let dest = dir.join(format!("restored-{}-{}", suffix.trim_start_matches('.'), req));
            let _ = std::fs::remove_file(&dest);
            let o = restorer(
                "barman-cloud-wal-restore",
                &["--endpoint-url", &env.endpoint, &u, SERVER, req, dest.to_str().unwrap()],
            );
            if name.ends_with(".backup") {
                // backup labels are never restored (both sides skip them)
                assert_eq!(code(&o), 1, "restore {name}: {}", err(&o));
                // ...but the stored object must still decode to the source bytes
                let raw = dir.join(format!("raw{suffix}-backup"));
                std::fs::write(&raw, get_object(&env, &prefix, &rel_key(name, suffix))).unwrap();
                assert!(python_decompress(&raw, *pyc) == *bytes, "backup label content {flag:?}");
                continue;
            }
            assert_eq!(code(&o), 0, "restore {name} {flag:?}: {}", err(&o));
            let got = std::fs::read(&dest).unwrap();
            assert!(got == *bytes, "{name} {flag:?}: restored bytes differ ({} vs {})", got.len(), bytes.len());
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rust_archive_python_restore_bytes_equal() {
    cross_check(rust, python, "r2p");
}

#[test]
fn python_archive_rust_restore_bytes_equal() {
    cross_check(python, rust, "p2r");
}

#[test]
fn rust_archive_rust_restore_bytes_equal() {
    cross_check(rust, rust, "r2r");
}

/// The original overwrites an existing object unconditionally (plain
/// `upload_fileobj`, no existence check): same content and different
/// content both succeed and the last upload wins.
#[test]
fn wal_archive_existing_same_ok() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let dir = tmpdir("exist-same");
    let p = dir.join(SEG);
    std::fs::write(&p, content(1 << 20, 7)).unwrap();
    for (first, second) in
        [(rust as fn(&str, &[&str]) -> Output, python as fn(&str, &[&str]) -> Output), (python, rust), (rust, rust)]
    {
        let prefix = uniq("exist-same");
        let u = url(&env, &prefix);
        let a = archive_args(&env.endpoint, &u, Some("--zstd"), p.to_str().unwrap());
        assert_eq!(code(&first("barman-cloud-wal-archive", &a)), 0);
        let o = second("barman-cloud-wal-archive", &a);
        assert_eq!(code(&o), 0, "{}", err(&o));
        assert_eq!(wal_keys(&env, &prefix), vec![rel_key(SEG, ".zst")]);
    }
}

#[test]
fn wal_archive_existing_diff_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let dir = tmpdir("exist-diff");
    let p = dir.join(SEG);
    let new = content(1 << 20, 9);
    for archiver in [rust as fn(&str, &[&str]) -> Output, python] {
        let prefix = uniq("exist-diff");
        let u = url(&env, &prefix);
        put_object(&env, &prefix, &rel_key(SEG, ""), b"old content".to_vec());
        std::fs::write(&p, &new).unwrap();
        let o = archiver("barman-cloud-wal-archive", &archive_args(&env.endpoint, &u, None, p.to_str().unwrap()));
        assert_eq!(code(&o), 0, "{}", err(&o));
        assert!(get_object(&env, &prefix, &rel_key(SEG, "")) == new, "last upload wins");
    }
}

#[test]
fn wal_archive_errors_match_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let dir = tmpdir("arch-err");
    let prefix = uniq("arch-err");
    let u = url(&env, &prefix);
    let missing = dir.join(SEG); // valid name, file does not exist
    let bad = dir.join("not-a-wal");
    std::fs::write(&bad, b"x").unwrap();
    let ms = missing.to_str().unwrap();
    let bs = bad.to_str().unwrap();
    let cases: Vec<Vec<&str>> = vec![
        vec!["--endpoint-url", &env.endpoint, &u, SERVER, ms], // 4: open() fails
        vec!["--endpoint-url", &env.endpoint, &u, SERVER, bs], // 3: invalid name
        vec!["--endpoint-url", &env.endpoint, &u, SERVER],     // 1: no wal_path
        vec!["--endpoint-url", &env.endpoint, "--bzip2", &u, SERVER, ms], // python 4 (missing file), rust 3 (unsupported)
        vec!["--endpoint-url", CLOSED, &u, SERVER, ms],                   // 4
        vec!["--endpoint-url", &env.endpoint, "--compression-level", "bogus", &u, SERVER, ms], // 3
    ];
    for (i, a) in cases.iter().enumerate() {
        let r = rust("barman-cloud-wal-archive", a);
        let p = python("barman-cloud-wal-archive", a);
        if i == 3 {
            assert_eq!(code(&r), 3, "unsupported compression is a CLI error: {}", err(&r));
            continue;
        }
        assert_eq!(code(&r), code(&p), "case {i} {a:?}: rust {} / python {}", err(&r), err(&p));
    }
    // real upload to a closed port fails (never reports success)
    let ok = dir.join("000000010000000000000009");
    std::fs::write(&ok, b"data").unwrap();
    let a = ["--endpoint-url", CLOSED, u.as_str(), SERVER, ok.to_str().unwrap()];
    let r = rust("barman-cloud-wal-archive", &a);
    let p = python("barman-cloud-wal-archive", &a);
    assert_eq!(code(&r), 4, "{}", err(&r));
    assert_eq!(code(&r), code(&p));
}

#[test]
fn test_flag_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("tflag");
    let good = url(&env, &prefix);
    let nobucket = format!("s3://{}/x", uniq("nobucket"));
    let seg = format!("/nonexistent/{SEG}");
    for (cmd, extra) in [
        ("barman-cloud-wal-archive", vec![seg.as_str()]),
        ("barman-cloud-wal-restore", vec![SEG, "/nonexistent/dest"]),
        ("barman-cloud-check-wal-archive", vec![]),
    ] {
        for (ep, u) in [
            (env.endpoint.as_str(), good.as_str()),
            (env.endpoint.as_str(), nobucket.as_str()),
            (CLOSED, good.as_str()),
        ] {
            let mut a = vec!["-t", "--endpoint-url", ep, u, SERVER];
            a.extend(extra.iter().copied());
            let r = rust(cmd, &a);
            let p = python(cmd, &a);
            assert_eq!(code(&r), code(&p), "{cmd} {a:?}: rust {} / python {}", err(&r), err(&p));
        }
    }
}

#[test]
fn history_tags_match_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let dir = tmpdir("tags");
    let files = sources(&dir);
    for tagargs in [
        vec!["--tags", "a,b", "c,d", "--history-tags", "h,1", "--cloud-provider", "aws-s3"],
        vec!["--tag", "a,b", "--history-tag", "h,1", "--history-tag", "h2,2"],
        vec!["--tags", "a,b", "--cloud-provider", "aws-s3"],
    ] {
        let rp = uniq("tags-r");
        let pp = uniq("tags-p");
        for (name, _) in &files {
            let p = dir.join(name);
            for (f, prefix) in [(rust as fn(&str, &[&str]) -> Output, &rp), (python, &pp)] {
                let u = url(&env, prefix);
                let mut a = vec!["--endpoint-url", env.endpoint.as_str()];
                a.extend(tagargs.iter().copied());
                a.extend([u.as_str(), SERVER, p.to_str().unwrap()]);
                let o = f("barman-cloud-wal-archive", &a);
                assert_eq!(code(&o), 0, "{tagargs:?}: {}", err(&o));
            }
            let k = rel_key(name, "");
            let rt = object_tags(&env, &rp, &k);
            assert!(!rt.is_empty(), "{tagargs:?} {name}");
            assert_eq!(rt, object_tags(&env, &pp, &k), "{tagargs:?} {name}");
        }
    }
}

#[test]
fn hook_script_mode_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let dir = tmpdir("hook");
    let p = dir.join(SEG);
    std::fs::write(&p, b"hook wal").unwrap();
    let venv_bin = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/compat/oracle/venv/bin");
    for (hook, phase, expect) in
        [("archive_script", "pre", 0), ("archive_retry_script", "pre", 0), ("archive_script", "post", 1)]
    {
        let mut codes = vec![];
        for exe in [PathBuf::from(BIN), venv_bin.join("barman-cloud-wal-archive")] {
            let prefix = uniq("hook");
            let u = url(&env, &prefix);
            let mut c = Command::new(&exe);
            if exe.as_os_str() == BIN {
                c.arg("barman-cloud-wal-archive");
            }
            let o = c
                .args(["--endpoint-url", &env.endpoint, &u, SERVER])
                .env("BARMAN_HOOK", hook)
                .env("BARMAN_PHASE", phase)
                .env("BARMAN_FILE", &p)
                .output()
                .unwrap();
            if code(&o) == 0 {
                assert_eq!(wal_keys(&env, &prefix), vec![rel_key(SEG, "")]);
            }
            codes.push(code(&o));
        }
        assert_eq!(codes, vec![expect, expect], "{hook} {phase}");
    }
}

fn restore_both(a: &[&str]) -> (Output, Output) {
    (rust("barman-cloud-wal-restore", a), python("barman-cloud-wal-restore", a))
}

#[test]
fn wal_restore_missing_exits_1() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("missing");
    let u = url(&env, &prefix);
    // another WAL exists, the requested one does not
    put_object(&env, &prefix, &rel_key("000000010000000000000002", ""), b"x".to_vec());
    let dir = tmpdir("missing");
    let d = dir.join("dest");
    let ds = d.to_str().unwrap();
    for req in [SEG, "00000005.history", BACKUP] {
        for par in ["0", "3"] {
            let (r, p) = restore_both(&["--endpoint-url", &env.endpoint, "-p", par, &u, SERVER, req, ds]);
            assert_eq!(code(&p), 1);
            assert_eq!(code(&r), 1, "{req}: {}", err(&r));
            assert!(!d.exists(), "nothing written on failure");
        }
    }
}

#[test]
fn wal_restore_bad_name_exits_3() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let u = url(&env, &uniq("badname"));
    for a in [
        vec!["--endpoint-url", env.endpoint.as_str(), u.as_str(), SERVER, "foo", "/tmp/x"],
        vec!["--endpoint-url", env.endpoint.as_str(), u.as_str(), SERVER, "foo"],
        vec!["--endpoint-url", env.endpoint.as_str(), "-p", "x", u.as_str(), SERVER, SEG, "/tmp/x"],
        vec![
            "--endpoint-url",
            env.endpoint.as_str(),
            "--sse-customer-key",
            "file:///k",
            u.as_str(),
            SERVER,
            SEG,
            "/tmp/x",
        ],
    ] {
        let (r, p) = restore_both(&a);
        if a.contains(&"--sse-customer-key") {
            assert_eq!(code(&r), 3, "SSE-C is rejected: {}", err(&r));
            continue;
        }
        assert_eq!(code(&p), 3, "{a:?}");
        assert_eq!(code(&r), 3, "{a:?}: {}", err(&r));
    }
}

#[test]
fn wal_restore_network_exits_2() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let u = url(&env, &uniq("net"));
    let dir = tmpdir("net");
    let d = dir.join("dest");
    let (r, p) = restore_both(&["--endpoint-url", CLOSED, &u, SERVER, SEG, d.to_str().unwrap()]);
    assert_eq!(code(&p), 2);
    assert_eq!(code(&r), 2, "{}", err(&r));
}

#[test]
fn wal_restore_missing_bucket_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let u = format!("s3://{}/x", uniq("nobucket"));
    let dir = tmpdir("nobucket");
    let d = dir.join("dest");
    let (r, p) = restore_both(&["--endpoint-url", &env.endpoint, &u, SERVER, SEG, d.to_str().unwrap()]);
    assert_eq!(code(&r), code(&p), "rust {} / python {}", err(&r), err(&p));
}

/// `.partial` alone is restored; next to the complete WAL the complete one
/// wins; `--no-partial` skips it; `--parallel` prefetches into the spool,
/// and the next call is served from the spool.
#[test]
fn wal_restore_partial_parallel_spool_match_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("par");
    let u = url(&env, &prefix);
    let segs: Vec<String> = (1..=6).map(|i| format!("0000000100000000000000{i:02X}")).collect();
    // 01 plain, 02 gz, 03 zst, 04 complete+partial, 05 partial only, 06 plain; plus a backup label
    let gz = |b: &[u8]| {
        use std::io::Write;
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        e.write_all(b).unwrap();
        e.finish().unwrap()
    };
    let body = |i: usize| format!("wal {i}").into_bytes();
    put_object(&env, &prefix, &rel_key(&segs[0], ""), body(1));
    put_object(&env, &prefix, &rel_key(&segs[1], ".gz"), gz(&body(2)));
    put_object(&env, &prefix, &rel_key(&segs[2], ".zst"), zstd::encode_all(&body(3)[..], 3).unwrap());
    put_object(&env, &prefix, &rel_key(&segs[3], ""), body(4));
    put_object(&env, &prefix, &rel_key(&format!("{}.partial", segs[3]), ""), b"partial 4".to_vec());
    put_object(&env, &prefix, &rel_key(&format!("{}.partial", segs[4]), ".gz"), gz(b"partial 5"));
    put_object(&env, &prefix, &rel_key(&segs[5], ""), body(6));
    put_object(&env, &prefix, &rel_key("000000010000000000000003.00000028.backup", ""), b"label".to_vec());

    type Run = fn(&str, &[&str]) -> Output;
    for (who, f) in [("rust", rust as Run), ("python", python as Run)] {
        let dir = tmpdir(&format!("par-{who}"));
        let spool = dir.join("spool");
        let sp = spool.to_str().unwrap();
        let run = |extra: &[&str], wal: &str, dest: &str| {
            let mut a = vec!["--endpoint-url", env.endpoint.as_str(), "--spool-dir", sp];
            a.extend(extra);
            a.extend([u.as_str(), SERVER, wal, dest]);
            f("barman-cloud-wal-restore", &a)
        };
        let dest = |n: &str| dir.join(n).to_str().unwrap().to_string();

        // complete WAL wins over its .partial
        let o = run(&[], &segs[3], &dest("d4"));
        assert_eq!(code(&o), 0, "{who}: {}", err(&o));
        assert_eq!(std::fs::read(dest("d4")).unwrap(), body(4), "{who}");
        // .partial alone is restored, unless --no-partial
        let o = run(&[], &segs[4], &dest("d5"));
        assert_eq!(code(&o), 0, "{who}: {}", err(&o));
        assert_eq!(std::fs::read(dest("d5")).unwrap(), b"partial 5", "{who}");
        let o = run(&["--no-partial"], &segs[4], &dest("d5b"));
        assert_eq!(code(&o), 1, "{who}: {}", err(&o));

        // parallel: requested + 3 next go to the spool (backup label skipped)
        let o = run(&["-p", "4"], &segs[0], &dest("d1"));
        assert_eq!(code(&o), 0, "{who}: {}", err(&o));
        assert_eq!(std::fs::read(dest("d1")).unwrap(), body(1));
        let mut spooled: Vec<String> =
            std::fs::read_dir(&spool).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        spooled.sort();
        assert_eq!(spooled, vec![segs[1].clone(), segs[2].clone(), segs[3].clone()], "{who}");
        assert_eq!(std::fs::read(spool.join(&segs[2])).unwrap(), body(3), "{who}: decompressed in spool");
        // served from the spool (moved, not downloaded)
        let o = run(&[], &segs[1], &dest("d2"));
        assert_eq!(code(&o), 0, "{who}: {}", err(&o));
        assert_eq!(std::fs::read(dest("d2")).unwrap(), body(2));
        assert!(!spool.join(&segs[1]).exists(), "{who}: moved out of the spool");
        // parallel with --no-partial from 04: 04, 06 (05 is partial-only and skipped)
        std::fs::remove_dir_all(&spool).unwrap();
        let o = run(&["-p", "3", "--no-partial"], &segs[3], &dest("d4b"));
        assert_eq!(code(&o), 0, "{who}: {}", err(&o));
        let spooled: Vec<String> =
            std::fs::read_dir(&spool).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        assert_eq!(spooled, vec![segs[5].clone()], "{who}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

fn check_both(a: &[&str]) -> (Output, Output) {
    (rust("barman-cloud-check-wal-archive", a), python("barman-cloud-check-wal-archive", a))
}

#[test]
fn check_wal_archive_matches_python() {
    let Some(env) = common::minio() else { return };
    assert!(common::oracle_ready(IMPORTS));
    let prefix = uniq("check");
    let u = url(&env, &prefix);
    let ep = env.endpoint.as_str();
    let expect = |a: &[&str], want: i32| {
        let (r, p) = check_both(a);
        assert_eq!(code(&p), want, "python {a:?}: {}", err(&p));
        assert_eq!(code(&r), want, "rust {a:?}: {}", err(&r));
    };
    // empty archive
    expect(&["--endpoint-url", ep, &u, SERVER], 0);
    put_object(&env, &prefix, &rel_key("000000020000000000000001", ".zst"), b"x".to_vec());
    put_object(&env, &prefix, &rel_key("00000002.history", ".gz"), b"x".to_vec());
    expect(&["--endpoint-url", ep, &u, SERVER], 1);
    expect(&["--endpoint-url", ep, "--timeline", "3", &u, SERVER], 0);
    expect(&["--endpoint-url", ep, "--timeline", "2", &u, SERVER], 1);
    expect(&["--endpoint-url", ep, "--timeline", "1", &u, SERVER], 1);
    expect(&["--endpoint-url", ep, "--timeline", "0", &u, SERVER], 3);
    expect(&["--endpoint-url", ep, "--timeline", "x", &u, SERVER], 3);
    // other server untouched
    expect(&["--endpoint-url", ep, &u, "other"], 0);
    // unexpected file in the WAL archive
    put_object(&env, &prefix, "0000000300000000/junk", b"x".to_vec());
    expect(&["--endpoint-url", ep, "--timeline", "9", &u, SERVER], 0);
    // closed port
    expect(&["--endpoint-url", CLOSED, &u, SERVER], 2);
    // a missing bucket is created by both (setup_bucket), then the check passes
    for f in [rust as fn(&str, &[&str]) -> Output, python] {
        let b = uniq("mk").to_lowercase();
        let nu = format!("s3://{b}/p");
        let o = f("barman-cloud-check-wal-archive", &["--endpoint-url", ep, &nu, SERVER]);
        assert_eq!(code(&o), 0, "{}", err(&o));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let s = store(&env, "p").await;
            s.client().head_bucket().bucket(&b).send().await.expect("bucket created");
            s.client().delete_bucket().bucket(&b).send().await.unwrap();
        });
    }
}
