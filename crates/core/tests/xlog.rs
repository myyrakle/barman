//! `xlog` against fixtures from real `barman.xlog` (tests/compat/oracle/gen_xlog.py).
use barman_cloud_core::xlog::*;
use serde_json::Value as J;

fn fixture() -> J {
    serde_json::from_str(include_str!("fixtures/xlog.json")).unwrap()
}
fn st(j: &J) -> &str {
    j.as_str().unwrap()
}
fn u(j: &J) -> u64 {
    st(j).parse().unwrap()
}
fn ok(r: &J) -> Option<&J> {
    r.get("ok")
}
fn opt_u32(j: &J) -> Option<u32> {
    j.as_str().map(|s| s.parse().unwrap())
}

#[test]
fn xlog_matches_python() {
    let d = fixture();

    for c in d["names"].as_array().unwrap() {
        let n = st(&c["input"]);
        assert_eq!(is_any_xlog_file(n), c["any"].as_bool().unwrap(), "any {n:?}");
        assert_eq!(is_history_file(n), c["history"].as_bool().unwrap(), "history {n:?}");
        assert_eq!(is_backup_file(n), c["backup"].as_bool().unwrap(), "backup {n:?}");
        assert_eq!(is_partial_file(n), c["partial"].as_bool().unwrap(), "partial {n:?}");
        assert_eq!(is_wal_file(n), c["wal"].as_bool().unwrap(), "wal {n:?}");
        match ok(&c["hash_dir"]) {
            Some(h) => assert_eq!(hash_dir(n).unwrap(), st(h), "hash_dir {n:?}"),
            None => assert!(hash_dir(n).is_err(), "hash_dir {n:?}"),
        }
        match ok(&c["decode"]) {
            Some(v) => {
                let v = v.as_array().unwrap();
                let want = (v[0].as_str().unwrap().parse::<u32>().unwrap(), opt_u32(&v[1]), opt_u32(&v[2]));
                assert_eq!(decode_segment_name(n).unwrap(), want, "decode {n:?}");
            }
            None => assert!(matches!(decode_segment_name(n), Err(XlogError::BadSegmentName(_))), "decode {n:?}"),
        }
    }

    for c in d["lsn"].as_array().unwrap() {
        let l = st(&c["input"]);
        let got = parse_lsn(l);
        match ok(&c["parse"]) {
            // Python ints may be negative; u64 cannot represent those.
            Some(v) if !st(v).starts_with('-') => assert_eq!(got.unwrap(), u(v), "parse {l:?}"),
            _ => assert!(got.is_err(), "parse {l:?}"),
        }
    }
    for c in d["format"].as_array().unwrap() {
        assert_eq!(format_lsn(u(&c["input"])), st(&c["format"]));
    }

    for c in d["location"].as_array().unwrap() {
        let (l, tli, sz) = (st(&c["lsn"]), c["tli"].as_u64().unwrap() as u32, u(&c["size"]));
        let got = location_to_xlogfile_name_offset(l, tli, sz);
        match ok(&c["result"]) {
            Some(r) => assert_eq!(got.unwrap(), (st(&r[0]).to_string(), u(&r[1])), "{l} {tli} {sz}"),
            None => assert!(got.is_err(), "{l} {tli} {sz}"),
        }
    }
    for c in d["location_from"].as_array().unwrap() {
        let got = location_from_xlogfile_name_offset(st(&c["file_name"]), u(&c["offset"]), u(&c["size"]));
        match ok(&c["result"]) {
            Some(r) => assert_eq!(got.unwrap(), st(r), "{c}"),
            None => assert!(got.is_err(), "{c}"),
        }
    }

    for c in d["prev_next"].as_array().unwrap() {
        let (sg, sz) = (st(&c["segment"]), u(&c["size"]));
        for (key, got) in [
            ("prev", previous_segment_name(sg, sz)),
            ("next", next_segment_name(sg, sz)),
        ] {
            match ok(&c[key]) {
                // Python yields a malformed negative name here; Rust errors.
                Some(r) if st(r).contains('-') => assert!(got.is_err(), "{key} {sg} {sz}"),
                Some(r) => assert_eq!(got.unwrap(), st(r), "{key} {sg} {sz}"),
                None => assert!(got.is_err(), "{key} {sg} {sz}"),
            }
        }
    }
    for c in d["per_file"].as_array().unwrap() {
        let sz = u(&c["size"]);
        assert_eq!(xlog_segments_per_file(sz).unwrap(), u(&c["per_file"]));
        assert_eq!(xlog_segment_mask(sz).unwrap(), u(&c["mask"]));
    }

    for c in d["generate"].as_array().unwrap() {
        let limit = c["limit"].as_u64().unwrap() as usize;
        let it = generate_segment_names(
            st(&c["begin"]),
            c["end"].as_str(),
            c["version"].as_u64().map(|v| v as u32),
            c["size"].as_str().map(|s| s.parse().unwrap()),
        );
        match ok(&c["result"]) {
            Some(r) => {
                let want: Vec<&str> = r.as_array().unwrap().iter().map(st).collect();
                let got: Vec<String> = it.unwrap().take(limit).collect();
                assert_eq!(got, want, "{c}");
            }
            None => assert!(it.is_err(), "{c}"),
        }
    }

    for c in d["hash_dirs"].as_array().unwrap() {
        let got = decode_hash_dir(st(&c["input"]));
        match ok(&c["result"]) {
            Some(r) => assert_eq!(got.unwrap(), (u(&r[0]) as u32, u(&r[1]) as u32)),
            None => assert!(matches!(got, Err(XlogError::BadPrefix(_)))),
        }
    }
    for c in d["encode"].as_array().unwrap() {
        let (t, l, s) = (
            c["tli"].as_u64().unwrap() as u32,
            c["log"].as_u64().unwrap() as u32,
            c["seg"].as_u64().unwrap() as u32,
        );
        assert_eq!(encode_segment_name(t, l, s), st(&c["name"]));
        assert_eq!(encode_history_file_name(t), st(&c["history"]));
    }

    for c in d["archive_usable"].as_array().unwrap() {
        let wals: Vec<&str> = c["wals"].as_array().unwrap().iter().map(st).collect();
        let got = check_archive_usable(&wals, c["timeline"].as_i64());
        match c["message"].as_str() {
            None => got.unwrap(),
            Some(m) => assert_eq!(got.unwrap_err().to_string(), m, "{c}"),
        }
    }
}
