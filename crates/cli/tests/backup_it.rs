//! barman-cloud-backup against a live PostgreSQL 17 (see tests/pgit/mod.rs),
//! cross-checked with the original Python barman 3.21.

#[path = "../../core/tests/common/mod.rs"]
mod common;
mod pgit;

use std::io::Read;
use std::process::Command;
use std::time::{Duration, Instant};

use pgit::*;

const BIN: &str = env!("CARGO_BIN_EXE_barman-cloud");
const SERVER: &str = "srv";

/// Waits until an archive upload under `prefix` is in progress (the copy
/// phase) and, with `abort`, aborts it from the host (S3 side failure).
/// `false` if `done()` turned true first.
fn on_first_multipart(prefix: &str, abort: bool, mut done: impl FnMut() -> bool) -> bool {
    let m = common::minio().expect("BARMAN_RS_IT env");
    let args = barman_cloud_core::cloud_args::CloudArgs {
        endpoint_url: Some(m.endpoint.clone()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}", m.bucket),
        server_name: SERVER.into(),
        ..Default::default()
    };
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let store = barman_cloud_core::s3::Store::new(&args, 1).await.unwrap();
        let c = store.client();
        let deadline = Instant::now() + Duration::from_secs(120);
        let base = format!("{prefix}/{SERVER}/base/");
        let mut keys: Vec<String> = Vec::new();
        while Instant::now() < deadline && !done() {
            if keys.is_empty() {
                // the backup id is known once the STARTED backup.info is there
                let r = c.list_objects_v2().bucket(BUCKET).prefix(&base).send().await.unwrap();
                if let Some(id) =
                    r.contents().iter().filter_map(|o| o.key()?.strip_prefix(&base)?.split('/').next()).next()
                {
                    keys = archive_keys(prefix, SERVER, id);
                }
            }
            for k in &keys {
                let r = c.list_multipart_uploads().bucket(BUCKET).prefix(k).send().await.unwrap();
                if let Some(u) = r.uploads().first() {
                    if !abort {
                        return true;
                    }
                    c.abort_multipart_upload()
                        .bucket(BUCKET)
                        .key(u.key().unwrap())
                        .upload_id(u.upload_id().unwrap())
                        .send()
                        .await
                        .unwrap();
                    return true;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        false
    })
}

/// `barman-cloud-backup` (Rust) in the container with the CNPG-style
/// connection arguments; extra args go before the positionals.
fn rust_backup(prefix: &str, extra: &[&str]) -> std::process::Output {
    let u = url(prefix);
    let mut a = vec!["--user", "postgres", "--immediate-checkpoint", "--endpoint-url", ENDPOINT];
    a.extend_from_slice(extra);
    a.extend_from_slice(&[&u, SERVER]);
    rust("barman-cloud-backup", &a)
}

fn only_backup_id(prefix: &str) -> String {
    let ids = backup_ids(prefix, SERVER);
    assert_eq!(ids.len(), 1, "expected one backup, got {ids:?}");
    ids[0].clone()
}

/// Runs a write load on the `load` database while `f` runs.
fn with_write_load<T>(f: impl FnOnce() -> T) -> T {
    let mut load = spawn(&["pgbench", "-n", "-c", "2", "-T", "600", LOAD_DB]);
    let r = f();
    let _ = exec_root(&["pkill", "-INT", "-f", "pgbench -n -c 2 -T 600"]);
    let _ = load.wait();
    r
}

#[test]
fn rust_backup_python_restore_checksums_equal() {
    let Some(_g) = start() else { return };
    let prefix = uniq("restore");
    let before = checksums(5432);
    let o = with_write_load(|| rust_backup(&prefix, &["--zstd", "--jobs", "4"]));
    ok(&o);
    let id = only_backup_id(&prefix);
    let keys: Vec<String> = list(&prefix).into_iter().map(|(k, _)| k).collect();
    assert!(keys.iter().any(|k| k.ends_with("/data.tar.zst")), "{keys:?}");
    assert!(keys.iter().filter(|k| k.ends_with(".tar.zst")).count() == 2, "data + one tablespace: {keys:?}");

    let mut r = Restored::new("py");
    python_restore(&prefix, SERVER, &id, &r);
    r.start();
    r.assert_backup_label_used(&field(&backup_info(&prefix, SERVER, &id), "begin_xlog"));
    assert_eq!(checksums(RESTORE_PORT), before);
    // the tablespace is restored at the mapped location
    let loc = psql_ok(
        RESTORE_PORT,
        "postgres",
        &format!("SELECT pg_tablespace_location(oid) FROM pg_tablespace WHERE spcname = '{TABLESPACE}'"),
    );
    assert_eq!(loc.trim(), r.ts_dir);
}

/// gzip (single stream, level 9 like `tarfile` `w|gz`) restores too.
#[test]
fn rust_gzip_backup_python_restore() {
    let Some(_g) = start() else { return };
    let prefix = uniq("gzip");
    let before = checksums(5432);
    ok(&rust_backup(&prefix, &["--gzip"]));
    let id = only_backup_id(&prefix);
    assert!(list(&prefix).iter().any(|(k, _)| k.ends_with("/data.tar.gz")));
    let mut r = Restored::new("gz");
    python_restore(&prefix, SERVER, &id, &r);
    // consistent from the backup alone (no WAL replay past its end)
    r.start_immediate();
    r.assert_backup_label_used(&field(&backup_info(&prefix, SERVER, &id), "begin_xlog"));
    assert_eq!(checksums(RESTORE_PORT), before);
}

#[test]
fn backup_info_done_and_python_show_ok() {
    let Some(_g) = start() else { return };
    let prefix = uniq("info");
    ok(&rust_backup(&prefix, &["--zstd", "--name", "nightly-1"]));
    let id = only_backup_id(&prefix);
    let info = backup_info(&prefix, SERVER, &id);
    assert_eq!(field(&info, "status"), "DONE");
    assert_eq!(field(&info, "error"), "None");
    assert_eq!(field(&info, "backup_name"), "nightly-1");
    assert_eq!(field(&info, "server_name"), "cloud");

    // begin_* / timeline agree with what pg_backup_start wrote in the label
    let label = field(&info, "backup_label");
    let begin_xlog = field(&info, "begin_xlog");
    let begin_wal = field(&info, "begin_wal");
    assert!(label.contains(&format!("START WAL LOCATION: {begin_xlog} (file {begin_wal})")), "{label}");
    assert!(label.contains(&format!("START TIMELINE: {}", field(&info, "timeline"))), "{label}");
    assert!(label.contains(&format!("LABEL: Barman backup cloud {id}")), "{label}");
    // end_wal / end_offset are what PostgreSQL computes for end_xlog
    let end_xlog = field(&info, "end_xlog");
    let pg = psql_ok(
        5432,
        "postgres",
        &format!("SELECT file_name || ' ' || file_offset FROM pg_walfile_name_offset('{end_xlog}')"),
    );
    assert_eq!(pg.trim(), format!("{} {}", field(&info, "end_wal"), field(&info, "end_offset")));
    let pg = psql_ok(5432, "postgres", &format!("SELECT file_offset FROM pg_walfile_name_offset('{begin_xlog}')"));
    assert_eq!(pg.trim(), field(&info, "begin_offset"));
    assert_eq!(
        field(&info, "systemid"),
        psql_ok(5432, "postgres", "SELECT system_identifier FROM pg_control_system()").trim()
    );
    assert!(field(&info, "copy_stats").starts_with("{'total_time': "));

    // the original reads it
    let o = python(
        "barman-cloud-backup-show",
        &["--endpoint-url", ENDPOINT, "--format", "json", &url(&prefix), SERVER, &id],
    );
    let show: serde_json::Value = serde_json::from_str(&ok(&o)).unwrap();
    let b = &show["cloud"];
    assert_eq!(b["status"], "DONE");
    assert_eq!(b["backup_id"], id.as_str());
    assert_eq!(b["begin_wal"], begin_wal.as_str());
    assert_eq!(b["tablespaces"][0][0], TABLESPACE);
    let o =
        python("barman-cloud-backup-list", &["--endpoint-url", ENDPOINT, "--format", "json", &url(&prefix), SERVER]);
    assert!(ok(&o).contains(&id));
}

/// backup.info sets the same fields as one written by the original.
#[test]
fn backup_info_fields_match_python() {
    let Some(_g) = start() else { return };
    let prefix = uniq("fields");
    let u = url(&prefix);
    ok(&python("barman-cloud-backup", &["--zstd", "--user", "postgres", "--endpoint-url", ENDPOINT, &u, "py"]));
    ok(&rust_backup(&prefix, &["--zstd"]));
    let py = backup_info(&prefix, "py", &backup_ids(&prefix, "py")[0]);
    let rs = backup_info(&prefix, SERVER, &only_backup_id(&prefix));
    let shape =
        |t: &str| -> Vec<(String, bool)> { info_fields(t).into_iter().map(|(k, v)| (k, v == "None")).collect() };
    assert_eq!(shape(&rs), shape(&py), "\nrust:\n{rs}\npython:\n{py}");
    for k in [
        "config_file",
        "hba_file",
        "ident_file",
        "pgdata",
        "systemid",
        "tablespaces",
        "version",
        "xlog_segment_size",
        "data_checksums",
        "summarize_wal",
        "timeline",
        "server_name",
        "status",
    ] {
        assert_eq!(field(&rs, k), field(&py, k), "{k}");
    }
    let cs = |t: &str| field(t, "copy_stats");
    let keys = |s: String| -> Vec<String> {
        s.split(": ").filter_map(|p| p.rsplit('\'').nth(1).map(str::to_string)).collect()
    };
    assert_eq!(keys(cs(&rs)), keys(cs(&py)));
}

#[test]
fn archive_split_naming() {
    let Some(_g) = start() else { return };
    let prefix = uniq("split");
    let before = checksums(5432);
    ok(&rust_backup(&prefix, &["--zstd", "--max-archive-size", "1MB"]));
    let id = only_backup_id(&prefix);
    let base = format!("{prefix}/{SERVER}/base/{id}/");
    let names: Vec<String> = list(&base).into_iter().map(|(k, _)| k[base.len()..].to_string()).collect();
    let data: Vec<&String> = names.iter().filter(|n| n.starts_with("data")).collect();
    assert!(data.len() > 3, "expected several data parts: {names:?}");
    // data.tar.zst, data_0001.tar.zst, ... without gaps
    let mut expect = vec!["data.tar.zst".to_string()];
    expect.extend((1..data.len()).map(|i| format!("data_{i:04}.tar.zst")));
    let mut got: Vec<String> = data.into_iter().cloned().collect();
    got.sort();
    assert_eq!(got, expect);

    // backup_label is added after pg_control (and the config files outside
    // PGDATA, none here) once pg_backup_stop returned: it is the last member
    // of the last part, and pg_control is in the last part or before.
    let last = got.last().unwrap();
    let members = tar_members(&format!("{base}{last}"));
    assert_eq!(members.last().map(String::as_str), Some("backup_label"), "{last}: {members:?}");
    assert_eq!(members.iter().filter(|m| *m == "backup_label").count(), 1);
    let has_control = |n: &String| tar_members(&format!("{base}{n}")).iter().any(|m| m == "global/pg_control");
    assert!(has_control(last) || has_control(&got[got.len() - 2]), "pg_control not in the last parts");

    let mut r = Restored::new("split");
    python_restore(&prefix, SERVER, &id, &r);
    r.start();
    r.assert_backup_label_used(&field(&backup_info(&prefix, SERVER, &id), "begin_xlog"));
    assert_eq!(checksums(RESTORE_PORT), before);
}

/// The uploads fail half way (the multipart upload disappears on the S3
/// side): non-zero exit, FAILED backup.info, nothing left in progress.
#[test]
fn backup_fails_marks_failed() {
    let Some(_g) = start() else { return };
    let prefix = uniq("s3fail");
    let u = url(&prefix);
    let mut child = spawn(&[
        RUST,
        "barman-cloud-backup",
        "--user",
        "postgres",
        "--endpoint-url",
        ENDPOINT,
        "--immediate-checkpoint",
        "--jobs",
        "1",
        "--gzip",
        &u,
        SERVER,
    ]);
    let aborted = on_first_multipart(&prefix, true, || child.try_wait().unwrap().is_some());
    if !aborted {
        let mut err = String::new();
        child.stderr.take().unwrap().read_to_string(&mut err).unwrap();
        panic!("no multipart upload could be broken: {err}");
    }
    let status = child.wait().unwrap();
    let mut err = String::new();
    child.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    assert_eq!(status.code(), Some(1), "{err}");
    assert!(err.contains("Backup failed uploading data"), "{err}");
    let id = only_backup_id(&prefix);
    let info = backup_info(&prefix, SERVER, &id);
    assert_eq!(field(&info, "status"), "FAILED");
    let e = field(&info, "error");
    assert!(e.starts_with("failure uploading data (") && e.contains("NoSuchUpload"), "{e}");
    assert!(multipart_uploads(&prefix, SERVER, &id).is_empty(), "multipart uploads left behind");
    // the original sees it as failed
    let o = python("barman-cloud-backup-list", &["--endpoint-url", ENDPOINT, "--format", "json", &u, SERVER]);
    assert!(ok(&o).contains("FAILED"));
}

/// The leftover check above can see an in-progress upload.
#[test]
fn multipart_check_sees_uploads() {
    let Some(_g) = start() else { return };
    let prefix = uniq("mpcheck");
    let key = archive_keys(&prefix, SERVER, "20261217T000000").remove(2);
    let script = format!(
        "import boto3\ns=boto3.client('s3',endpoint_url='{ENDPOINT}')\nprint(s.create_multipart_upload(Bucket='{BUCKET}',Key='{key}')['UploadId'])"
    );
    let id = ok(&exec(&[&format!("{ORACLE}/python"), "-c", &script])).trim().to_string();
    assert_eq!(multipart_uploads(&prefix, SERVER, "20261217T000000"), vec![(key.clone(), id.clone())]);
    abort_multipart(&key, &id);
    assert!(multipart_uploads(&prefix, SERVER, "20261217T000000").is_empty());
}

/// The backup session is killed during the copy: the keepalive notices.
#[test]
fn backup_connection_lost_marks_failed() {
    let Some(_g) = start() else { return };
    let prefix = uniq("pglost");
    let u = url(&prefix);
    // gzip is single threaded: the copy lasts long enough to kill the session.
    let mut child = spawn(&[
        RUST,
        "barman-cloud-backup",
        "--user",
        "postgres",
        "--endpoint-url",
        ENDPOINT,
        "--immediate-checkpoint",
        "--gzip",
        "--keepalive-interval",
        "1",
        &u,
        SERVER,
    ]);
    // kill the session once the copy is running
    assert!(on_first_multipart(&prefix, false, || child.try_wait().unwrap().is_some()), "copy phase not seen");
    let n = psql(
        5432,
        "postgres",
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'barman_cloud_backup'",
    );
    assert_eq!(n.trim(), "t", "backup session not found");
    let status = child.wait().unwrap();
    let mut err = String::new();
    child.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    assert_eq!(status.code(), Some(1), "{err}");
    let id = only_backup_id(&prefix);
    let info = backup_info(&prefix, SERVER, &id);
    assert_eq!(field(&info, "status"), "FAILED");
    let e = field(&info, "error");
    assert_eq!(e, "failure uploading data (Connection to the Postgres server was lost during the backup.)");
    assert!(multipart_uploads(&prefix, SERVER, &id).is_empty(), "multipart uploads left behind");
}

/// A file that cannot be read fails the backup (tar side error).
#[test]
fn backup_unreadable_file_marks_failed() {
    let Some(_g) = start() else { return };
    let prefix = uniq("unreadable");
    let pgdata = psql_ok(5432, "postgres", "SHOW data_directory").trim().to_string();
    let f = format!("{pgdata}/it_unreadable");
    ok(&exec_root(&["sh", "-c", &format!("echo x > {f} && chmod 000 {f}")]));
    let o = rust_backup(&prefix, &["--zstd"]);
    let _ = exec_root(&["rm", "-f", &f]);
    assert_eq!(code(&o), 1, "{}", text(&o));
    let id = only_backup_id(&prefix);
    let info = backup_info(&prefix, SERVER, &id);
    assert_eq!(field(&info, "status"), "FAILED");
    let e = field(&info, "error");
    assert!(e.starts_with("failure uploading data (") && e.contains("it_unreadable"), "{e}");
    assert!(multipart_uploads(&prefix, SERVER, &id).is_empty(), "multipart uploads left behind");
}

#[test]
fn connection_failure_exits_1() {
    let Some(_g) = start() else { return };
    let prefix = uniq("noconn");
    let o = rust_backup(&prefix, &["--zstd", "--port", "1"]);
    assert_eq!(code(&o), 1, "{}", text(&o));
    assert!(text(&o).contains("Cannot connect to postgres"), "{}", text(&o));
    assert!(list(&prefix).is_empty());
}

/// Unsupported options are command line errors (exit 3), checked before
/// anything is contacted.
#[test]
fn rejects_bzip2_flag() {
    for extra in [
        &["--bzip2"][..],
        &["-j"],
        &["--snappy"],
        &["--lz4"],
        &["--max-bandwidth", "10MB"],
        &["--snapshot-disk", "d1", "--snapshot-instance", "i"],
        &["-e", "AES256"],
        &["--sse-kms-key-id", "k"],
        &["--cloud-provider", "azure-blob-storage"],
        &["--gcp-project", "p"],
        &["--gzip", "--zstd"],
        &["--jobs", "0"],
        &["--max-archive-size", "0"],
        &["--name", "latest"],
    ] {
        let o = Command::new(BIN)
            .arg("barman-cloud-backup")
            .args(extra)
            .args(["--endpoint-url", "http://127.0.0.1:1", "s3://bkt/p", "srv"])
            .output()
            .unwrap();
        assert_eq!(o.status.code(), Some(3), "{extra:?}: {}", String::from_utf8_lossy(&o.stderr));
    }
}
