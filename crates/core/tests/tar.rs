mod common;

use barman_cloud_core::exclude::{pgdata_excludes, tablespace_filters};
use barman_cloud_core::tar_read::extract;
use barman_cloud_core::tar_write::TarStream;
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, UNIX_EPOCH};

static SEQ: AtomicU32 = AtomicU32::new(0);

fn tmpdir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "bcrs-tar-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_dir_all(&p);
    fs::create_dir_all(&p).unwrap();
    p
}

fn put(root: &Path, rel: &str, data: &[u8]) -> PathBuf {
    let p = root.join(rel);
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(&p, data).unwrap();
    p
}

fn chmod(p: &Path, mode: u32) {
    fs::set_permissions(p, fs::Permissions::from_mode(mode)).unwrap();
}

/// Set mtime without following symlinks.
fn set_mtime(p: &Path, sec: i64, nsec: i64) {
    let c = std::ffi::CString::new(p.as_os_str().as_bytes()).unwrap();
    let ts = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: sec as _,
            tv_nsec: nsec as _,
        },
    ];
    assert_eq!(
        unsafe {
            libc::utimensat(
                libc::AT_FDCWD,
                c.as_ptr(),
                ts.as_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        },
        0
    );
}

fn long_rel() -> String {
    // > 100 chars and > 155 + 100 is irrelevant: forces a PAX path
    format!("base/{}/{}", "d".repeat(80), "f".repeat(60))
}

/// A small PGDATA-like tree exercising excludes and tar features.
fn pgdata_tree(root: &Path, outside: &Path) {
    put(root, "PG_VERSION", b"16\n");
    put(root, "postmaster.pid", b"123\n");
    put(root, "postmaster.opts", b"x");
    put(root, "postgresql.auto.conf", b"a = 1\n");
    put(root, "postgresql.auto.conf.tmp", b"tmp");
    put(root, "current_logfiles.tmp", b"tmp");
    put(root, "standby.signal", b"");
    put(root, "recovery.conf", b"");
    put(root, "global/pg_control", &[7u8; 8192]);
    put(root, "global/1260", &[1u8; 8192]);
    put(root, "global/pg_internal.init", b"init");
    put(root, "pg_wal/000000010000000000000001", &[0u8; 1000]);
    put(
        root,
        "pg_wal/archive_status/000000010000000000000001.done",
        b"",
    );
    put(root, "pg_xlog/x", b"");
    put(root, "pg_log/postgresql.log", b"log");
    put(root, "log/postgresql.log", b"log");
    put(root, "pg_replslot/slot1/state", b"s");
    put(root, "pg_stat_tmp/global.stat", b"s");
    put(root, "pg_subtrans/0000", b"s");
    fs::create_dir_all(root.join("pg_notify")).unwrap();
    fs::create_dir_all(root.join("pg_dynshmem")).unwrap();
    put(root, "base/1/123", &vec![3u8; 3000]);
    put(root, "base/1/123_fsm", &[4u8; 100]);
    put(root, "base/1/t3_456", b"temp rel");
    put(root, "base/1/pg_internal.init", b"x");
    put(root, "base/pgsql_tmp/pgsql_tmp99.0", b"x");
    put(root, "base/1/pgsql_tmpfoo", b"x");
    put(root, &long_rel(), b"long name");
    put(root, "base/한글/파일.dat", "비 ASCII".as_bytes());
    put(root, "pg_tblspc/.keep", b"");
    fs::create_dir_all(outside.join("PG_16_202307071/16384")).unwrap();
    symlink(outside, root.join("pg_tblspc/16385")).unwrap();
    symlink("PG_VERSION", root.join("link_to_file")).unwrap();
    symlink("does-not-exist", root.join("dangling")).unwrap();
    symlink("base", root.join("dir_link")).unwrap();
    chmod(&root.join("base/1/123"), 0o640);
    chmod(&root.join("PG_VERSION"), 0o600);
    chmod(root, 0o700);
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    name: Vec<u8>,
    kind: u8,
    mode: u32,
    size: u64,
    uid: u64,
    gid: u64,
    mtime: u64,
    link: Vec<u8>,
    uname: Vec<u8>,
    gname: Vec<u8>,
    data: Vec<u8>,
}

fn rows(tar: &[u8]) -> Vec<Row> {
    let mut ar = tar::Archive::new(tar);
    let mut out = Vec::new();
    for e in ar.entries().unwrap() {
        let mut e = e.unwrap();
        let h = e.header().clone();
        let mut data = Vec::new();
        e.read_to_end(&mut data).unwrap();
        out.push(Row {
            name: e.path_bytes().into_owned(),
            kind: h.entry_type().as_byte(),
            mode: h.mode().unwrap(),
            size: e.size(),
            uid: h.uid().unwrap(),
            gid: h.gid().unwrap(),
            mtime: h.mtime().unwrap(),
            link: e
                .link_name_bytes()
                .map(|c| c.into_owned())
                .unwrap_or_default(),
            uname: h.username_bytes().unwrap_or_default().to_vec(),
            gname: h.groupname_bytes().unwrap_or_default().to_vec(),
            data,
        });
    }
    out
}

fn rust_walk(src: &Path, exclude: &[String], include: Option<&[String]>) -> Vec<u8> {
    let mut t = TarStream::new(Vec::new());
    let n = t.add_dir_tree(src, "", exclude, include).unwrap();
    assert_eq!(n, t.bytes_written());
    let out = t.finish().unwrap();
    assert_eq!(out.len() % 10240, 0);
    out
}

fn python_walk(src: &Path, exclude: &[String], include: Option<&[String]>) -> Vec<u8> {
    let work = tmpdir("py");
    let ex = work.join("exclude.json");
    fs::write(&ex, serde_json::to_string(exclude).unwrap()).unwrap();
    let out = work.join("py.tar");
    let mut args = vec![
        common::oracle_script("tar_walk.py"),
        "walk".into(),
        src.to_str().unwrap().into(),
        out.to_str().unwrap().into(),
        ex.to_str().unwrap().into(),
    ];
    if let Some(inc) = include {
        let p = work.join("include.json");
        fs::write(&p, serde_json::to_string(inc).unwrap()).unwrap();
        args.push(p.to_str().unwrap().into());
    }
    let args: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
    let o = common::oracle("python", &args);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let b = fs::read(&out).unwrap();
    fs::remove_dir_all(&work).ok();
    b
}

fn sorted(mut v: Vec<Row>) -> Vec<Row> {
    v.sort();
    v
}

fn names(v: &[Row]) -> BTreeSet<String> {
    v.iter()
        .map(|r| String::from_utf8_lossy(&r.name).into_owned())
        .collect()
}

#[test]
fn excludes_match_python() {
    if !common::oracle_ready("import barman.cloud") {
        return;
    }
    let root = tmpdir("pgdata");
    let outside = tmpdir("tbs");
    pgdata_tree(&root, &outside);
    // fractional mtime: rounded in the ustar header by both
    set_mtime(&root.join("global/1260"), 1_700_000_000, 250_000_000);
    let mut exclude = pgdata_excludes();
    exclude.push("/pg_tblspc/16385".into());

    let rust = sorted(rows(&rust_walk(&root, &exclude, None)));
    let py = sorted(rows(&python_walk(&root, &exclude, None)));
    assert_eq!(names(&rust), names(&py));
    assert_eq!(rust, py);
    // sanity on the set itself
    let n = names(&rust);
    for want in [
        "./",
        "./PG_VERSION",
        "pg_wal/",
        "pg_replslot/",
        "base/1/123",
        "base/1/t3_456",
        "./link_to_file",
        "./dangling",
    ] {
        assert!(n.contains(want), "missing {want}: {n:?}");
    }
    for unwanted in [
        "./postmaster.pid",
        "pg_wal/000000010000000000000001",
        "pg_wal/archive_status/",
        "global/pg_control",
        "pg_replslot/slot1/",
        "base/pgsql_tmp/",
        "./dir_link",
        "pg_tblspc/16385",
    ] {
        assert!(!n.contains(unwanted), "unexpected {unwanted}");
    }

    // tablespace walk with include rules
    put(&outside, "PG_15_202209061/1/2", b"old major");
    put(&outside, "stray", b"root file");
    put(&outside, "PG_16_202307071/16384/pgsql_tmp1", b"x");
    put(&outside, "PG_16_202307071/16384/777", b"rel");
    let (inc, ex) = tablespace_filters("16", None);
    let rust = sorted(rows(&rust_walk(&outside, &ex, Some(&inc))));
    let py = sorted(rows(&python_walk(&outside, &ex, Some(&inc))));
    assert_eq!(rust, py);
    let n = names(&rust);
    assert!(n.contains("PG_16_202307071/16384/777"));
    assert!(!n.contains("./"));
    assert!(!n.iter().any(|s| s.starts_with("PG_15")));

    fs::remove_dir_all(&root).ok();
    fs::remove_dir_all(&outside).ok();
}

#[test]
fn tar_truncated_file_padded() {
    let d = tmpdir("trunc");
    let data: Vec<u8> = (0..(1u32 << 20)).map(|i| (i % 251) as u8 + 1).collect();
    let p = put(&d, "rel", &data);
    // stat says 1 MiB; the file shrinks to 100 KiB before it is read
    fs::OpenOptions::new()
        .write(true)
        .open(&p)
        .unwrap()
        .set_len(100 << 10)
        .unwrap();
    put(&d, "after", b"next entry");
    let mut t = TarStream::new(Vec::new());
    t.add_file_with_size(&p, "base/1/rel", 1 << 20).unwrap();
    t.add_file(&d.join("after"), "after").unwrap();
    let out = t.finish().unwrap();
    let r = rows(&out);
    assert_eq!(r.len(), 2);
    assert_eq!(r[0].size, 1 << 20);
    assert_eq!(r[0].data.len(), 1 << 20);
    assert_eq!(&r[0].data[..100 << 10], &data[..100 << 10]);
    assert!(r[0].data[100 << 10..].iter().all(|&b| b == 0));
    assert_eq!(r[1].data, b"next entry");

    // a file that grew: only the stat size is copied
    let mut t = TarStream::new(Vec::new());
    t.add_file_with_size(&d.join("after"), "after", 4).unwrap();
    let r = rows(&t.finish().unwrap());
    assert_eq!(r[0].data, b"next");
    fs::remove_dir_all(&d).ok();
}

#[test]
fn tar_vanished_file_skipped() {
    let d = tmpdir("vanish");
    put(&d, "a", b"a");
    put(&d, "b", b"b");
    put(&d, "sub/c", b"c");
    let mut t = TarStream::new(Vec::new());
    let dd = d.clone();
    t.set_test_hook(Box::new(move |p: &Path| {
        if p.file_name() == Some(OsStr::new("a")) {
            // `a` vanishes after its lstat, `sub` before it is listed
            fs::remove_file(p).unwrap();
            fs::remove_dir_all(dd.join("sub")).unwrap();
        }
    }));
    t.add_dir_tree(&d, "", &[], None).unwrap();
    let r = rows(&t.finish().unwrap());
    assert_eq!(
        names(&r),
        ["./", "./b"].iter().map(|s| s.to_string()).collect()
    );

    // a missing tree is not an error either (os.walk yields nothing)
    let mut t = TarStream::new(Vec::new());
    assert_eq!(t.add_dir_tree(&d.join("nope"), "", &[], None).unwrap(), 0);
    // but add_file of a missing file is
    assert!(t.add_file(&d.join("nope"), "nope").is_err());
    fs::remove_dir_all(&d).ok();
}

/// Tree for format tests: long + non-ASCII names, symlinks, modes, empty
/// files and dirs, sizes not multiple of 512. All mtimes integral.
fn format_tree(root: &Path) {
    put(root, "PG_VERSION", b"16\n");
    put(root, &long_rel(), &[9u8; 777]);
    put(root, "base/한글/파일.dat", "비 ASCII".as_bytes());
    put(root, "base/1/empty", b"");
    put(
        root,
        "base/1/big",
        &(0..200_000u32).map(|i| (i * 7) as u8).collect::<Vec<_>>(),
    );
    fs::create_dir_all(root.join("pg_notify")).unwrap();
    put(root, "ro/file", b"read only dir content");
    symlink("PG_VERSION", root.join("ln")).unwrap();
    symlink(
        format!("../{}", "x".repeat(120)),
        root.join("base/longlink"),
    )
    .unwrap();
    chmod(&root.join("PG_VERSION"), 0o600);
    chmod(&root.join("base/1/big"), 0o640);
    chmod(&root.join("ro/file"), 0o400);
    chmod(&root.join("ro"), 0o500);
    chmod(root, 0o700);
    // fixed mtimes, children first
    let mut all = Vec::new();
    collect(root, &mut all);
    all.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for (i, p) in all.iter().enumerate() {
        set_mtime(p, 1_600_000_000 + i as i64, 0);
    }
    set_mtime(root, 1_500_000_000, 0);
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        let m = fs::symlink_metadata(&p).unwrap();
        if m.is_dir() {
            collect(&p, out);
        }
        out.push(p);
    }
}

#[derive(Debug, PartialEq)]
struct Node {
    kind: &'static str,
    mode: u32,
    mtime: i64,
    data: Vec<u8>,
}

fn snapshot(root: &Path) -> Vec<(PathBuf, Node)> {
    let mut all = Vec::new();
    collect(root, &mut all);
    all.push(root.to_path_buf());
    let mut v: Vec<(PathBuf, Node)> = all
        .into_iter()
        .map(|p| {
            let m = fs::symlink_metadata(&p).unwrap();
            let (kind, data) = if m.file_type().is_symlink() {
                (
                    "link",
                    fs::read_link(&p).unwrap().as_os_str().as_bytes().to_vec(),
                )
            } else if m.is_dir() {
                ("dir", Vec::new())
            } else {
                ("file", fs::read(&p).unwrap())
            };
            let mode = if kind == "link" { 0 } else { m.mode() & 0o7777 };
            (
                p.strip_prefix(root).unwrap().to_path_buf(),
                Node {
                    kind,
                    mode,
                    mtime: m.mtime(),
                    data,
                },
            )
        })
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

fn cleanup(p: &Path) {
    // restore write permission so the tree can be removed
    let mut all = Vec::new();
    if p.exists() {
        collect(p, &mut all);
        for q in all.iter().chain(std::iter::once(&p.to_path_buf())) {
            if let Ok(m) = fs::symlink_metadata(q) {
                if m.is_dir() {
                    chmod(q, 0o700);
                }
            }
        }
        fs::remove_dir_all(p).ok();
    }
}

#[test]
fn python_tarfile_reads_rust_tar() {
    if !common::oracle_ready("import barman.cloud") {
        return;
    }
    let root = tmpdir("fmt");
    format_tree(&root);
    let mut t = TarStream::new(Vec::new());
    t.add_dir_tree(&root, "", &[], None).unwrap();
    t.add_bytes(
        "backup_label",
        b"START WAL LOCATION: 0/2000028\n",
        0o644,
        0,
        20,
    )
    .unwrap();
    let tarball = t.finish().unwrap();
    let path = root.with_extension("tar");
    fs::write(&path, &tarball).unwrap();

    let o = common::oracle(
        "python",
        &[
            &common::oracle_script("tar_walk.py"),
            "read",
            path.to_str().unwrap(),
        ],
    );
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let py: Vec<serde_json::Value> = String::from_utf8(o.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let rs = rows(&tarball);
    assert_eq!(py.len(), rs.len());
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    for (p, r) in py.iter().zip(&rs) {
        let mut name = r.name.clone();
        while name.len() > 1 && name.ends_with(b"/") {
            name.pop();
        }
        if name == b"./" {
            name = b".".to_vec();
        }
        assert_eq!(p["name"], hex(&name), "{p}");
        assert_eq!(p["type"].as_str().unwrap().as_bytes()[0], r.kind, "{p}");
        assert_eq!(p["size"], r.size, "{p}");
        assert_eq!(p["len"], r.data.len(), "{p}");
        assert_eq!(p["mode"], r.mode, "{p}");
        assert_eq!(p["uid"], r.uid, "{p}");
        assert_eq!(p["gid"], r.gid, "{p}");
        assert_eq!(p["mtime"], r.mtime, "{p}");
        assert_eq!(p["linkname"], hex(&r.link), "{p}");
        let sha = sha256_hex(&r.data);
        assert_eq!(p["sha256"], sha, "{p}");
    }
    let n = names(&rs);
    assert!(n.contains(&long_rel()));
    assert!(n.contains("base/한글/파일.dat"));
    assert!(n.contains("backup_label"));
    cleanup(&root);
    fs::remove_file(&path).ok();
}

fn sha256_hex(d: &[u8]) -> String {
    let o = std::process::Command::new("shasum")
        .args(["-a", "256"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut c| {
            use std::io::Write;
            c.stdin.take().unwrap().write_all(d)?;
            c.wait_with_output()
        })
        .unwrap();
    String::from_utf8(o.stdout)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .to_string()
}

#[test]
fn extract_roundtrip() {
    let src = tmpdir("rt-src");
    format_tree(&src);
    let mut t = TarStream::new(Vec::new());
    t.add_dir_tree(&src, "", &[], None).unwrap();
    let tarball = t.finish().unwrap();
    let dst = tmpdir("rt-dst");
    extract(&tarball[..], &dst).unwrap();
    assert_eq!(snapshot(&src), snapshot(&dst));
    cleanup(&src);
    cleanup(&dst);
}

/// A raw ustar member whose name the tar crate builder would refuse.
fn raw_member(name: &[u8], kind: u8, link: &[u8], data: &[u8]) -> Vec<u8> {
    let mut h = tar::Header::new_ustar();
    h.as_old_mut().name[..name.len()].copy_from_slice(name);
    h.as_old_mut().linkname[..link.len()].copy_from_slice(link);
    h.set_entry_type(tar::EntryType::new(kind));
    h.set_mode(if kind == b'5' { 0o755 } else { 0o644 });
    h.set_uid(0);
    h.set_gid(0);
    h.set_size(data.len() as u64);
    h.set_mtime(1);
    h.set_cksum();
    let mut out = h.as_bytes().to_vec();
    out.extend_from_slice(data);
    out.resize(out.len().div_ceil(512) * 512, 0);
    out
}

fn archive(members: &[Vec<u8>]) -> Vec<u8> {
    let mut v: Vec<u8> = members.concat();
    v.extend_from_slice(&[0u8; 1024]);
    v
}

#[test]
fn extract_rejects_escapes() {
    let base = tmpdir("esc");
    let dst = base.join("dst");
    let outside = base.join("outside");
    fs::create_dir_all(&outside).unwrap();

    let e = extract(
        &archive(&[raw_member(b"../evil", b'0', b"", b"x")])[..],
        &dst,
    )
    .unwrap_err();
    assert!(e.to_string().contains(".."), "{e}");
    assert!(!base.join("evil").exists());

    let abs = format!("{}/abs", outside.display());
    assert!(extract(
        &archive(&[raw_member(abs.as_bytes(), b'0', b"", b"x")])[..],
        &dst
    )
    .is_err());
    assert!(!outside.join("abs").exists());

    // write through a symlink pointing outside
    let ar = archive(&[
        raw_member(b"esc", b'2', outside.to_str().unwrap().as_bytes(), b""),
        raw_member(b"esc/pwned", b'0', b"", b"x"),
    ]);
    let e = extract(&ar[..], &dst).unwrap_err();
    assert!(e.to_string().contains("outside the destination"), "{e}");
    assert!(!outside.join("pwned").exists());

    // hard link to a file outside
    fs::write(outside.join("secret"), b"s").unwrap();
    let ar = archive(&[raw_member(b"hl", b'1', b"../outside/secret", b"")]);
    assert!(extract(&ar[..], &dst).is_err());
    assert!(!dst.join("hl").exists());
    // ... or reached through an in-tree symlink
    let ar = archive(&[raw_member(b"hl2", b'1', b"esc/secret", b"")]);
    let e = extract(&ar[..], &dst).unwrap_err();
    assert!(e.to_string().contains("outside the destination"), "{e}");
    assert!(!dst.join("hl2").exists());

    // an in-tree symlinked directory and an in-tree hard link are fine
    let ar = archive(&[
        raw_member(b"real/", b'5', b"", b""),
        raw_member(b"alias", b'2', b"real", b""),
        raw_member(b"alias/f", b'0', b"", b"ok"),
        raw_member(b"g", b'1', b"real/f", b""),
    ]);
    let dst2 = base.join("dst2");
    extract(&ar[..], &dst2).unwrap();
    assert_eq!(fs::read(dst2.join("real/f")).unwrap(), b"ok");
    assert_eq!(fs::read(dst2.join("g")).unwrap(), b"ok");
    fs::remove_dir_all(&base).ok();
}

#[test]
fn extract_python_tar() {
    if !common::oracle_ready("import barman.cloud") {
        return;
    }
    let src = tmpdir("pysrc");
    format_tree(&src);
    let tarball = python_walk(&src, &[], None);
    let dst = tmpdir("pydst");
    extract(&tarball[..], &dst).unwrap();
    assert_eq!(snapshot(&src), snapshot(&dst));
    cleanup(&src);
    cleanup(&dst);
}

#[test]
fn extract_restores_subsecond_mtime() {
    let src = tmpdir("ns");
    let p = put(&src, "f", b"x");
    set_mtime(&p, 1_700_000_000, 123_456_789);
    let mut t = TarStream::new(Vec::new());
    t.add_file(&p, "f").unwrap();
    let dst = tmpdir("ns-dst");
    extract(&t.finish().unwrap()[..], &dst).unwrap();
    let m = fs::metadata(dst.join("f")).unwrap();
    assert_eq!(
        m.modified().unwrap(),
        UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789)
    );
    fs::remove_dir_all(&src).ok();
    fs::remove_dir_all(&dst).ok();
}

/// A directory entry recorded through a symlink must not let a later entry
/// swap that symlink to point outside and get the outside dir chmod'ed when
/// directory metadata is applied at the end.
#[test]
fn extract_dir_meta_not_redirected_by_symlink_swap() {
    let base = tmpdir("swap");
    let outside = base.join("outside");
    fs::create_dir_all(outside.join("sub")).unwrap();
    chmod(&outside.join("sub"), 0o700);
    chmod(&outside, 0o700);
    let out_link = outside.to_str().unwrap().as_bytes().to_vec();
    let dir777 = |name: &[u8]| {
        let mut m = raw_member(name, b'5', b"", b"");
        let mut h = tar::Header::from_byte_slice(&m[..512]).clone();
        h.set_mode(0o777);
        h.set_cksum();
        m[..512].copy_from_slice(h.as_bytes());
        m
    };

    // direct: x -> real, "x/" dir entry, then x -> outside
    let ar = archive(&[
        raw_member(b"real/", b'5', b"", b""),
        raw_member(b"x", b'2', b"real", b""),
        dir777(b"x/"),
        raw_member(b"x", b'2', &out_link, b""),
    ]);
    let _ = extract(&ar[..], &base.join("d1"));
    assert_eq!(fs::metadata(&outside).unwrap().mode() & 0o7777, 0o700);

    // parent component: alias -> real, "alias/sub/" dir entry, then alias -> outside
    let ar = archive(&[
        raw_member(b"real/", b'5', b"", b""),
        raw_member(b"real/sub/", b'5', b"", b""),
        raw_member(b"alias", b'2', b"real", b""),
        dir777(b"alias/sub/"),
        raw_member(b"alias", b'2', &out_link, b""),
    ]);
    let _ = extract(&ar[..], &base.join("d2"));
    assert_eq!(
        fs::metadata(outside.join("sub")).unwrap().mode() & 0o7777,
        0o700
    );
    assert_eq!(fs::metadata(&outside).unwrap().mode() & 0o7777, 0o700);
    // the mode landed on the real in-tree directory instead
    assert_eq!(
        fs::metadata(base.join("d2/real/sub")).unwrap().mode() & 0o7777,
        0o777
    );
    fs::remove_dir_all(&base).ok();
}

/// Rolling over to a new archive from the walk hook: every part is a complete
/// tar of its own and together they hold exactly the entries of one walk.
#[test]
fn tar_rotation_from_walk_hook() {
    let d = tmpdir("rotate");
    for i in 0..5 {
        put(&d, &format!("f{i}"), &vec![i as u8; 3000]);
        put(&d, &format!("sub{i}/g"), b"g");
    }
    let mut whole = TarStream::new(Vec::new());
    whole.add_dir_tree(&d, "", &[], None).unwrap();
    let whole = rows(&whole.finish().unwrap());

    let mut parts: Vec<Vec<u8>> = Vec::new();
    let mut calls = 0;
    let mut t = TarStream::new(Vec::new());
    t.add_dir_tree_with(&d, "", &[], None, &mut |t: &mut TarStream<Vec<u8>>| {
        calls += 1;
        // the original checks the size before each add; roll over when the
        // current archive is past 4 KiB
        if t.bytes_written() > 4096 {
            parts.push(t.replace_writer(Vec::new())?);
        }
        Ok(())
    })
    .unwrap();
    parts.push(t.finish().unwrap());

    assert_eq!(calls, whole.len());
    assert!(parts.len() > 2, "expected several parts, got {}", parts.len());
    let mut all = Vec::new();
    for p in &parts {
        assert_eq!(p.len() % 10240, 0, "each part is padded like tarfile");
        let r = rows(p);
        assert!(!r.is_empty());
        all.extend(r);
    }
    assert_eq!(all, whole);
    fs::remove_dir_all(&d).ok();
}
