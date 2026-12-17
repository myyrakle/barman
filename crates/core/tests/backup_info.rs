//! Compatibility of `backup_info` with barman 3.21 `infofile.BackupInfo`.
//! Fixtures come from tests/compat/oracle/gen_backup_info.py (real barman).
mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use barman_cloud_core::backup_info::{BackupInfo, Error, Tablespace, STATUS_DONE, STATUS_FAILED};
use barman_cloud_core::pyliteral::PyValue;
use chrono::{DateTime, FixedOffset, Offset, TimeZone};
use serde_json::Value as J;

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/backup_info")
}

/// case name -> (backup.info text, show.json value)
fn fixtures() -> BTreeMap<String, (String, J)> {
    let mut out = BTreeMap::new();
    for e in fs::read_dir(fixtures_dir()).unwrap() {
        let p = e.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        let info = fs::read_to_string(p.join("backup.info")).unwrap();
        let show: J =
            serde_json::from_str(&fs::read_to_string(p.join("show.json")).unwrap()).unwrap();
        out.insert(name, (info, show));
    }
    assert!(out.len() >= 5, "expected fixtures, got {:?}", out.keys());
    out
}

/// backup_id is the second field of show.json (python CLI passes it from the path).
fn backup_id_of(show: &J) -> String {
    show["backup_id"].as_str().unwrap().to_string()
}

fn keys(v: &J) -> Vec<String> {
    v.as_object().unwrap().keys().cloned().collect()
}

#[test]
fn load_save_roundtrip_python_files() {
    for (name, (text, show)) in fixtures() {
        let info = BackupInfo::load(&backup_id_of(&show), &text)
            .unwrap_or_else(|e| panic!("{name}: load failed: {e}"));
        assert_eq!(info.save(), text, "{name}: save differs");
    }
}

#[test]
fn show_json_matches_python() {
    for (name, (text, show)) in fixtures() {
        let info = BackupInfo::load(&backup_id_of(&show), &text).unwrap();
        let got = info.to_show_json();
        assert_eq!(got, show, "{name}: json value differs");
        assert_eq!(keys(&got), keys(&show), "{name}: json key order differs");
    }
}

fn utc(s: &str) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339(s).unwrap()
}

#[test]
fn typed_accessors() {
    let fx = fixtures();
    let (text, _) = &fx["done_tablespaces"];
    let info = BackupInfo::load("20261217T180001", text).unwrap();
    assert_eq!(info.backup_id(), "20261217T180001");
    assert_eq!(info.status(), Some(STATUS_DONE));
    assert_eq!(
        info.begin_time().unwrap(),
        Some(utc("2026-12-17T18:00:01.123456Z"))
    );
    assert_eq!(
        info.end_time().unwrap(),
        Some(utc("2026-12-17T18:02:03.654321Z"))
    );
    assert_eq!(info.begin_wal(), Some("000000010000000000000004"));
    assert_eq!(info.end_wal(), Some("000000010000000000000004"));
    assert_eq!(info.timeline().unwrap(), Some(1));
    assert_eq!(info.version().unwrap(), Some(170002));
    assert_eq!(info.backup_name(), Some("nightly \"full\" backup"));
    assert_eq!(info.systemid(), Some("7446000000000000001"));
    assert_eq!(info.xlog_segment_size().unwrap(), Some(16777216));
    assert_eq!(info.compression(), Some("gzip"));
    assert_eq!(info.pgdata(), Some("/var/lib/postgresql/data/pgdata"));
    assert_eq!(info.error(), None);
    assert_eq!(
        info.tablespaces().unwrap(),
        Some(vec![
            Tablespace {
                name: "tbs1".into(),
                oid: 16390,
                location: "/var/lib/pg/tbs1".into()
            },
            Tablespace {
                name: "tbs 2".into(),
                oid: 16391,
                location: "/var/lib/pg/it's tbs2".into()
            },
        ])
    );
    let label = info.backup_label().unwrap().unwrap();
    assert!(label.contains("LABEL: Barman backup cloud \"quoted\" it's 20261217T180001\n"));

    let (text, _) = &fx["started"];
    let info = BackupInfo::load("20261217T200000", text).unwrap();
    assert_eq!(info.begin_time().unwrap(), None);
    assert_eq!(info.tablespaces().unwrap(), None);
    assert_eq!(info.backup_name(), None);

    let (text, _) = &fx["incremental"];
    let info = BackupInfo::load("x", text).unwrap();
    assert_eq!(info.parent_backup_id(), Some("20261217T180001"));
    assert_eq!(
        info.children_backup_ids(),
        Some(vec![
            "20261218T000000".to_string(),
            "20261219T000000".to_string()
        ])
    );
}

/// Rebuild the python-made `done_tablespaces` and `failed` cases with setters:
/// the saved text must be byte-identical to what barman wrote.
#[test]
fn built_info_saves_like_python() {
    let fx = fixtures();
    let mut b = BackupInfo::new("20261217T180001");
    common_fields(&mut b);
    b.set("status", STATUS_DONE).unwrap();
    b.set("backup_name", "nightly \"full\" backup").unwrap();
    b.set(
        "tablespaces",
        vec![
            Tablespace {
                name: "tbs1".into(),
                oid: 16390,
                location: "/var/lib/pg/tbs1".into(),
            },
            Tablespace {
                name: "tbs 2".into(),
                oid: 16391,
                location: "/var/lib/pg/it's tbs2".into(),
            },
        ],
    )
    .unwrap();
    b.set("timeline", 1i64).unwrap();
    b.set("begin_time", utc("2026-12-17T18:00:01.123456Z"))
        .unwrap();
    b.set("end_time", utc("2026-12-17T18:02:03.654321Z"))
        .unwrap();
    b.set("begin_xlog", "0/4000028").unwrap();
    b.set("end_xlog", "0/4000138").unwrap();
    b.set("begin_wal", "000000010000000000000004").unwrap();
    b.set("end_wal", "000000010000000000000004").unwrap();
    b.set("begin_offset", 40i64).unwrap();
    b.set("end_offset", 312i64).unwrap();
    b.set("size", 31234567i64).unwrap();
    b.set("deduplicated_size", PyValue::None).unwrap();
    b.set(
        "backup_label",
        PyValue::Str(
            "START WAL LOCATION: 0/4000028 (file 000000010000000000000004)\n\
             CHECKPOINT LOCATION: 0/4000060\n\
             BACKUP METHOD: streamed\n\
             BACKUP FROM: primary\n\
             START TIME: 2026-12-17 18:00:01 UTC\n\
             LABEL: Barman backup cloud \"quoted\" it's 20261217T180001\n\
             START TIMELINE: 1\n"
                .into(),
        ),
    )
    .unwrap();
    let d = |k: &str, v: PyValue| (PyValue::Str(k.into()), v);
    let data = |v: PyValue| PyValue::Dict(vec![d("data", v)]);
    b.set(
        "copy_stats",
        PyValue::Dict(vec![
            d("total_time", PyValue::Float(122.530865)),
            d("number_of_workers", PyValue::Int(2)),
            d("analysis_time", PyValue::Int(0)),
            d("analysis_time_per_item", data(PyValue::Int(0))),
            d("copy_time_per_item", data(PyValue::Float(120.12))),
            d("serialized_copy_time_per_item", data(PyValue::Float(0.5))),
            d("copy_time", PyValue::Float(120.62)),
            d("serialized_copy_time", PyValue::Float(0.5)),
        ]),
    )
    .unwrap();
    b.set("compression", "gzip").unwrap();
    assert_eq!(b.save(), fx["done_tablespaces"].0);
    assert_eq!(b.to_show_json(), fx["done_tablespaces"].1);

    let mut b = BackupInfo::new("20261217T190000");
    common_fields(&mut b);
    b.set("status", STATUS_FAILED).unwrap();
    b.set("begin_time", utc("2026-12-17T19:00:00.000001Z"))
        .unwrap();
    b.set(
        "error",
        "failure uploading data (connection reset: 'peer' said \"no\")",
    )
    .unwrap();
    b.set("timeline", 1i64).unwrap();
    b.set("begin_xlog", "0/5000028").unwrap();
    b.set("begin_wal", "000000010000000000000005").unwrap();
    b.set("begin_offset", 40i64).unwrap();
    b.set("backup_label", PyValue::None).unwrap();
    assert_eq!(b.save(), fx["failed"].0);

    // falsy literal values are dumped as None (null_repr), as are empty lists.
    let mut b = BackupInfo::new("20261205T090005");
    common_fields(&mut b);
    b.set("copy_stats", PyValue::Dict(vec![])).unwrap();
    b.set("tablespaces", Vec::<Tablespace>::new()).unwrap();
    b.set(
        "children_backup_ids",
        vec!["a".to_string(), "b".to_string()],
    )
    .unwrap();
    let s = b.save();
    assert!(s.contains("\ncopy_stats=None\n"), "{s}");
    assert!(s.contains("\ntablespaces=None\n"), "{s}");
    assert!(s.contains("\nchildren_backup_ids=a,b\n"), "{s}");
    assert!(
        !s.contains("backup_name"),
        "hidden-if-null field written: {s}"
    );
}

fn common_fields(b: &mut BackupInfo) {
    b.set("version", 170002i64).unwrap();
    b.set("pgdata", "/var/lib/postgresql/data/pgdata").unwrap();
    b.set("server_name", "cloud").unwrap();
    b.set("systemid", "7446000000000000001").unwrap();
    b.set("mode", "concurrent").unwrap();
    b.set(
        "config_file",
        "/var/lib/postgresql/data/pgdata/postgresql.conf",
    )
    .unwrap();
    b.set("hba_file", "/var/lib/postgresql/data/pgdata/pg_hba.conf")
        .unwrap();
    b.set(
        "ident_file",
        "/var/lib/postgresql/data/pgdata/pg_ident.conf",
    )
    .unwrap();
    b.set("xlog_segment_size", 16777216i64).unwrap();
    b.set("data_checksums", "on").unwrap();
    b.set("summarize_wal", "off").unwrap();
    b.set("cluster_size", 31012345i64).unwrap();
}

#[test]
fn set_rejects_unknown_fields_and_invalid_values() {
    let mut b = BackupInfo::new("id");
    let before = b.save();
    assert!(matches!(b.set("begin_wall", "x"), Err(Error::UnknownField(n)) if n == "begin_wall"));
    assert!(b.set("backup_id", "x").is_err(), "slot, not a Field");
    assert!(matches!(
        b.set("timeline", "abc"),
        Err(Error::InvalidValue { .. })
    ));
    assert!(b.set("begin_time", "yesterday").is_err());
    assert!(b
        .set("tablespaces", PyValue::List(vec![PyValue::Int(1)]))
        .is_err());
    assert_eq!(b.save(), before, "failed set must not change anything");
    // valid typed values and None are accepted
    b.set("timeline", 3i64).unwrap();
    b.set("timeline", "4").unwrap();
    b.set("timeline", PyValue::None).unwrap();
    assert_eq!(b.timeline().unwrap(), None);
    // set_raw still allows anything (forward compatibility)
    b.set_raw("zzz_future", Some("v".into()));
    assert!(b.save().ends_with("zzz_future=v\n"));
}

#[test]
fn new_info_defaults() {
    let b = BackupInfo::new("id1");
    let s = b.save();
    assert!(s.contains("\nstatus=EMPTY\n"), "{s}");
    assert!(s.ends_with("\nxlog_segment_size=16777216\n"), "{s}");
    assert!(
        s.starts_with("backup_label=None\nbegin_offset=None\n"),
        "{s}"
    );
    let j = b.to_show_json();
    assert_eq!(j["status"], "EMPTY");
    assert_eq!(j["xlog_segment_size"], 16777216);
    assert_eq!(j["backup_id"], "id1");
    assert!(j.get("backup_name").is_none());
    assert!(j.get("snapshots_info").is_none());
    assert!(j.get("begin_time_iso").is_none());
}

#[test]
fn unknown_keys_comments_and_spacing() {
    let text = "# comment\n\n  \nzzz_future=some value\nstatus = DONE \nbegin_time=2026-12-17 18:00:01+00:00\n";
    let info = BackupInfo::load("id", text).unwrap();
    assert_eq!(info.status(), Some("DONE"));
    let s = info.save();
    assert!(s.contains("\nstatus=DONE\n"), "{s}");
    assert!(
        s.ends_with("xlog_segment_size=16777216\nzzz_future=some value\n"),
        "{s}"
    );
    // unknown keys are not part of the JSON (python items() lists Fields only)
    assert!(info.to_show_json().get("zzz_future").is_none());
    assert!(BackupInfo::load("id", "no equals sign\n").is_err());
    assert!(BackupInfo::load("id", "version=abc\n").is_err());
    assert!(BackupInfo::load("id", "begin_time=garbage\n").is_err());
    assert!(BackupInfo::load("id", "tablespaces=[('a', 1\n").is_err());
}

#[test]
fn time_formats() {
    let kst = FixedOffset::east_opt(9 * 3600).unwrap();
    let mut b = BackupInfo::new("id");
    b.set(
        "begin_time",
        kst.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap(),
    )
    .unwrap();
    b.set(
        "end_time",
        kst.with_ymd_and_hms(2026, 1, 12, 3, 4, 5).unwrap() + chrono::Duration::microseconds(7),
    )
    .unwrap();
    assert!(b
        .save()
        .contains("\nbegin_time=2026-01-02 03:04:05+09:00\n"));
    assert!(b
        .save()
        .contains("\nend_time=2026-01-12 03:04:05.000007+09:00\n"));
    let j = b.to_show_json();
    assert_eq!(j["begin_time"], "Fri Jan  2 03:04:05 2026");
    assert_eq!(j["begin_time_iso"], "2026-01-02T03:04:05+09:00");
    assert_eq!(j["end_time"], "Mon Jan 12 03:04:05 2026");
    assert_eq!(j["end_time_iso"], "2026-01-12T03:04:05.000007+09:00");

    // Other spellings dateutil accepts and older files may contain.
    for (raw, iso) in [
        ("2026-01-02T03:04:05Z", "2026-01-02T03:04:05+00:00"),
        (
            "2026-01-02 03:04:05.5+0900",
            "2026-01-02T03:04:05.500000+09:00",
        ),
        ("2026-01-02 03:04:05-05:30", "2026-01-02T03:04:05-05:30"),
    ] {
        let info = BackupInfo::load("id", &format!("begin_time={raw}\n")).unwrap();
        assert_eq!(info.to_show_json()["begin_time_iso"], iso, "{raw}");
        assert_eq!(
            info.save()
                .lines()
                .find(|l| l.starts_with("begin_time="))
                .unwrap(),
            format!("begin_time={raw}")
        );
    }
    // Naive timestamps are interpreted in the local timezone (dateutil tzlocal).
    let info = BackupInfo::load("id", "begin_time=2026-01-02 03:04:05\n").unwrap();
    let t = info.begin_time().unwrap().unwrap();
    assert_eq!(t.naive_local().to_string(), "2026-01-02 03:04:05");
    let local_off = chrono::Local
        .from_local_datetime(&t.naive_local())
        .unwrap()
        .offset()
        .fix();
    assert_eq!(*t.offset(), local_off);
}

/// Rust-written files must load in the original Python with identical values.
#[test]
fn built_info_loads_in_python() {
    if common::minio().is_none() {
        eprintln!("skipping: BARMAN_RS_IT!=1");
        return;
    }
    let kst = FixedOffset::east_opt(9 * 3600).unwrap();
    let mut b = BackupInfo::new("20261217T220000");
    common_fields(&mut b);
    b.set("status", STATUS_DONE).unwrap();
    b.set("backup_name", "it's \"named\"").unwrap();
    b.set(
        "tablespaces",
        vec![Tablespace {
            name: "t'1".into(),
            oid: 16400,
            location: "/tbs/a b".into(),
        }],
    )
    .unwrap();
    b.set(
        "begin_time",
        kst.with_ymd_and_hms(2026, 12, 7, 22, 0, 0).unwrap(),
    )
    .unwrap();
    b.set(
        "end_time",
        kst.with_ymd_and_hms(2026, 12, 17, 22, 1, 0).unwrap() + chrono::Duration::microseconds(42),
    )
    .unwrap();
    b.set("timeline", 3i64).unwrap();
    b.set("begin_wal", "000000030000000000000010").unwrap();
    b.set("end_wal", "000000030000000000000011").unwrap();
    b.set(
        "backup_label",
        PyValue::Str("A: 'x' \"y\"\nB: \\ é\n".into()),
    )
    .unwrap();
    b.set(
        "copy_stats",
        PyValue::Dict(vec![
            (PyValue::Str("total_time".into()), PyValue::Float(1.0e-5)),
            (PyValue::Str("n".into()), PyValue::Int(3)),
        ]),
    )
    .unwrap();
    b.set(
        "included_files",
        PyValue::List(vec![PyValue::Str("/etc/x.conf".into())]),
    )
    .unwrap();
    b.set(
        "children_backup_ids",
        vec!["c1".to_string(), "c2".to_string()],
    )
    .unwrap();
    b.set("parent_backup_id", "p0").unwrap();

    let dir = std::env::temp_dir().join(format!("barman-rs-bi-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("backup.info");
    fs::write(&path, b.save()).unwrap();
    let script = "import sys, json, io\n\
                  import barman.output\n\
                  from barman.infofile import BackupInfo\n\
                  bi = BackupInfo(sys.argv[2])\n\
                  bi.load(filename=sys.argv[1])\n\
                  buf = io.BytesIO(); bi.save(file_object=buf)\n\
                  print(json.dumps({'json': bi.to_json(), 'saved': buf.getvalue().decode()}))\n";
    let out = common::oracle(
        "python",
        &["-c", script, path.to_str().unwrap(), "20261217T220000"],
    );
    assert!(
        out.status.success(),
        "python failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let got: J = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(got["json"], b.to_show_json());
    assert_eq!(keys(&got["json"]), keys(&b.to_show_json()));
    assert_eq!(
        got["saved"].as_str().unwrap(),
        b.save(),
        "python re-save differs"
    );
    fs::remove_dir_all(&dir).ok();
}
