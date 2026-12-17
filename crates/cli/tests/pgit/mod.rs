//! Real-backup integration harness: the compose `postgres` service
//! (`barman-rs-it-pg`: PostgreSQL 17 + original barman at /opt/oracle + the
//! Rust binary bind-mounted at /opt/barman-rs/bin). Both tools run INSIDE the
//! container with `docker exec` so they read the same PGDATA; S3 is MinIO at
//! `http://minio:9000` on the compose network.
//!
//! Enabled with `BARMAN_RS_IT=1` (tests/compat/env.sh) after
//! `make compat-up`. The first use builds the Linux binary (`make it-bin`).
#![allow(dead_code)]

use std::process::{Command, Output, Stdio};
use std::sync::{Mutex, MutexGuard, Once};
use std::time::{Duration, Instant};

pub const BUCKET: &str = "test";
pub const ENDPOINT: &str = "http://minio:9000";
/// WAL archive of the cluster (`archive-wal.sh`).
pub const WAL_URL: &str = "s3://test/it-pg";
pub const WAL_SERVER: &str = "pg";
pub const RUST: &str = "/opt/barman-rs/bin/barman-cloud";
pub const ORACLE: &str = "/opt/oracle/bin";
/// Database with the static pgbench data that restores are compared on.
pub const BENCH_DB: &str = "bench";
/// Database used for concurrent write load during backups.
pub const LOAD_DB: &str = "load";
pub const TABLESPACE: &str = "ts";
/// Port of restored clusters started inside the container.
pub const RESTORE_PORT: u16 = 5440;

static LOCK: Mutex<()> = Mutex::new(());
static SETUP: Once = Once::new();

pub fn container() -> String {
    std::env::var("BARMAN_RS_IT_PG_CONTAINER").unwrap_or_else(|_| "compat-postgres-1".into())
}

fn repo() -> String {
    format!("{}/../..", env!("CARGO_MANIFEST_DIR"))
}

/// Gate + serialisation: `None` (skip) unless `BARMAN_RS_IT=1`. The tests
/// share one PostgreSQL and pause/kill things, so they run one at a time.
pub fn start() -> Option<MutexGuard<'static, ()>> {
    if std::env::var("BARMAN_RS_IT").ok().as_deref() != Some("1") {
        use std::io::Write;
        let name = std::thread::current().name().unwrap_or("?").to_string();
        let _ = writeln!(std::io::stderr(), "SKIPPED (BARMAN_RS_IT unset): {name}");
        return None;
    }
    let g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    SETUP.call_once(setup);
    Some(g)
}

fn setup() {
    let st = Command::new("make").args(["-C", &repo(), "it-bin"]).status().expect("make it-bin");
    assert!(st.success(), "make it-bin failed");
    let o = exec_root(&["test", "-x", RUST]);
    assert!(o.status.success(), "{RUST} missing in {} (is the compose stack up?)", container());
    let o = exec(&["test", "-x", &format!("{ORACLE}/barman-cloud-backup")]);
    assert!(o.status.success(), "oracle venv missing in {} (make it-image)", container());

    // Idempotent test data: pgbench (static) + a table in a tablespace, and a
    // database for concurrent load.
    if psql(5432, "postgres", "SELECT 1 FROM pg_database WHERE datname = 'bench'").trim() != "1" {
        psql_ok(5432, "postgres", &format!("CREATE TABLESPACE {TABLESPACE} LOCATION '/tblspc'"));
        psql_ok(5432, "postgres", &format!("CREATE DATABASE {BENCH_DB}"));
        psql_ok(5432, "postgres", &format!("CREATE DATABASE {LOAD_DB}"));
        ok(&exec(&["pgbench", "-q", "-i", "-s", "50", BENCH_DB]));
        ok(&exec(&["pgbench", "-q", "-i", "-s", "5", LOAD_DB]));
        psql_ok(
            5432,
            BENCH_DB,
            &format!(
                "CREATE TABLE ts_table TABLESPACE {TABLESPACE} AS \
                 SELECT g AS id, md5(g::text) AS v FROM generate_series(1, 200000) g"
            ),
        );
        psql_ok(5432, "postgres", "CHECKPOINT");
    }
    // WAL archiving must work or pg_backup_stop waits forever.
    psql_ok(5432, "postgres", "SELECT pg_switch_wal()");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let failed = psql(
            5432,
            "postgres",
            "SELECT coalesce(last_failed_time > coalesce(last_archived_time, 'epoch'), false) FROM pg_stat_archiver",
        );
        if failed.trim() == "f" {
            break;
        }
        assert!(Instant::now() < deadline, "WAL archiving is failing in {}", container());
        std::thread::sleep(Duration::from_secs(1));
    }
}

fn docker_exec(user: &str, args: &[&str]) -> Command {
    let mut c = Command::new("docker");
    c.args(["exec", "-i", "-u", user]);
    for (k, v) in [
        ("AWS_ACCESS_KEY_ID", "minioadmin"),
        ("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        ("AWS_DEFAULT_REGION", "us-east-1"),
    ] {
        c.args(["-e", &format!("{k}={v}")]);
    }
    c.arg(container()).args(args);
    c
}

/// Runs a command in the container as `postgres`.
pub fn exec(args: &[&str]) -> Output {
    docker_exec("postgres", args).stdin(Stdio::null()).output().expect("docker exec")
}

pub fn exec_root(args: &[&str]) -> Output {
    docker_exec("root", args).stdin(Stdio::null()).output().expect("docker exec")
}

/// Spawns a command in the container as `postgres` (stdout/stderr piped).
pub fn spawn(args: &[&str]) -> std::process::Child {
    docker_exec("postgres", args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("docker exec")
}

pub fn ok(o: &Output) -> String {
    assert!(
        o.status.success(),
        "command failed ({:?})\nstdout: {}\nstderr: {}",
        o.status.code(),
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).into_owned()
}

pub fn code(o: &Output) -> i32 {
    o.status.code().unwrap_or(-1)
}

pub fn text(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

/// `barman-cloud <cmd> args...` (Rust) in the container.
pub fn rust(cmd: &str, args: &[&str]) -> Output {
    let mut a = vec![RUST, cmd];
    a.extend_from_slice(args);
    exec(&a)
}

/// The original Python command in the container.
pub fn python(cmd: &str, args: &[&str]) -> Output {
    let bin = format!("{ORACLE}/{cmd}");
    let mut a = vec![bin.as_str()];
    a.extend_from_slice(args);
    exec(&a)
}

pub fn psql(port: u16, db: &str, sql: &str) -> String {
    let p = port.to_string();
    let o = exec(&["psql", "-X", "-At", "-p", &p, "-d", db, "-c", sql]);
    String::from_utf8_lossy(&o.stdout).into_owned()
}

pub fn psql_ok(port: u16, db: &str, sql: &str) -> String {
    let p = port.to_string();
    ok(&exec(&["psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-p", &p, "-d", db, "-c", sql]))
}

/// A unique S3 prefix for one test.
pub fn uniq(name: &str) -> String {
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("it-bk-{name}-{n}")
}

pub fn url(prefix: &str) -> String {
    format!("s3://{BUCKET}/{prefix}")
}

/// Per-table checksum of the static data (`md5(string_agg(...))`, rows
/// hashed first to keep the aggregate small).
pub fn checksums(port: u16) -> Vec<(String, String)> {
    [
        ("pgbench_accounts", "aid"),
        ("pgbench_branches", "bid"),
        ("pgbench_tellers", "tid"),
        ("pgbench_history", "t::text"),
        ("ts_table", "id"),
    ]
    .iter()
    .map(|(t, key)| {
        let q = format!("SELECT count(*) || ':' || md5(string_agg(md5(t::text), ',' ORDER BY {key})) FROM {t} t");
        (t.to_string(), psql_ok(port, BENCH_DB, &q).trim().to_string())
    })
    .collect()
}

/// A restored cluster under /var/lib/postgresql; stopped and removed on drop.
pub struct Restored {
    pub dir: String,
    pub ts_dir: String,
    started: bool,
}

impl Restored {
    pub fn new(tag: &str) -> Self {
        let u = uniq(tag);
        let dir = format!("/var/lib/postgresql/restore-{u}");
        let ts_dir = format!("/var/lib/postgresql/restore-{u}-ts");
        Restored { dir, ts_dir, started: false }
    }

    /// Recovers from the WAL archive (Rust wal-restore) and waits for the
    /// end of recovery.
    pub fn start(&mut self) {
        self.start_with("");
    }

    /// Recovers only until consistency is reached from the backup alone
    /// (`recovery_target = 'immediate'`), then promotes.
    pub fn start_immediate(&mut self) {
        self.start_with("recovery_target = 'immediate'\nrecovery_target_action = 'promote'\n");
    }

    /// Asserts that recovery started from the backup_label written by the
    /// backup (not crash recovery from the copied pg_control), at the
    /// backup's start location.
    pub fn assert_backup_label_used(&self, begin_xlog: &str) {
        ok(&exec(&["test", "-f", &format!("{}/backup_label.old", self.dir)]));
        let log = ok(&exec(&["cat", &format!("{}/startup.log", self.dir)]));
        let want = format!("starting backup recovery with redo LSN {begin_xlog},");
        assert!(log.contains(&want), "'{want}' not in startup log:\n{log}");
    }

    fn start_with(&mut self, extra: &str) {
        let conf = format!(
            "restore_command = '{RUST} barman-cloud-wal-restore --endpoint-url {ENDPOINT} {WAL_URL} {WAL_SERVER} %f %p'\n\
             {extra}\
             recovery_target_timeline = 'current'\n\
             archive_mode = off\n\
             listen_addresses = ''\n\
             port = {RESTORE_PORT}\n"
        );
        ok(&exec(&[
            "sh",
            "-c",
            &format!(
                "chmod 700 {d} && touch {d}/recovery.signal && printf '%s' \"$0\" >> {d}/postgresql.auto.conf",
                d = self.dir
            ),
            &conf,
        ]));
        self.started = true;
        let log = format!("{}/startup.log", self.dir);
        let o = exec(&["pg_ctl", "-D", &self.dir, "-l", &log, "-w", "-t", "600", "start"]);
        if !o.status.success() {
            let l = exec(&["cat", &log]);
            panic!("restored cluster did not start: {}\n{}", text(&o), text(&l));
        }
        let deadline = Instant::now() + Duration::from_secs(600);
        while psql(RESTORE_PORT, "postgres", "SELECT pg_is_in_recovery()").trim() != "f" {
            assert!(Instant::now() < deadline, "restored cluster still in recovery");
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}

impl Drop for Restored {
    fn drop(&mut self) {
        if self.started {
            let _ = exec(&["pg_ctl", "-D", &self.dir, "-m", "immediate", "-w", "stop"]);
        }
        let _ = exec(&["rm", "-rf", &self.dir, &self.ts_dir]);
    }
}

/// `backup.info` text of a backup (read with boto3 in the container).
pub fn backup_info(prefix: &str, server: &str, backup_id: &str) -> String {
    let key = format!("{prefix}/{server}/base/{backup_id}/backup.info");
    get_object(&key)
}

pub fn get_object(key: &str) -> String {
    let script = format!(
        "import boto3,sys\ns=boto3.client('s3',endpoint_url='{ENDPOINT}')\n\
         sys.stdout.write(s.get_object(Bucket='{BUCKET}',Key='{key}')['Body'].read().decode())"
    );
    ok(&exec(&[&format!("{ORACLE}/python"), "-c", &script]))
}

/// Object keys (and sizes) under a prefix.
pub fn list(prefix: &str) -> Vec<(String, u64)> {
    let script = format!(
        "import boto3\ns=boto3.client('s3',endpoint_url='{ENDPOINT}')\n\
         p=s.get_paginator('list_objects_v2')\n\
         for page in p.paginate(Bucket='{BUCKET}',Prefix='{prefix}'):\n\
         \x20 for o in page.get('Contents',[]): print(o['Key'], o['Size'])"
    );
    ok(&exec(&[&format!("{ORACLE}/python"), "-c", &script]))
        .lines()
        .map(|l| {
            let (k, s) = l.rsplit_once(' ').unwrap();
            (k.to_string(), s.parse().unwrap())
        })
        .collect()
}

/// Archive keys a backup may have used (`data` and the tablespace, any
/// compression, the first few split parts). MinIO only lists multipart
/// uploads for an exact key, so callers must name them.
pub fn archive_keys(prefix: &str, server: &str, backup_id: &str) -> Vec<String> {
    let oid = psql_ok(5432, "postgres", &format!("SELECT oid FROM pg_tablespace WHERE spcname = '{TABLESPACE}'"));
    let mut keys = Vec::new();
    for name in ["data", oid.trim()] {
        for part in ["", "_0001", "_0002", "_0003"] {
            for ext in ["", ".gz", ".zst"] {
                keys.push(format!("{prefix}/{server}/base/{backup_id}/{name}{part}.tar{ext}"));
            }
        }
    }
    keys
}

/// In-progress multipart uploads of a backup's archives: `(key, upload_id)`.
pub fn multipart_uploads(prefix: &str, server: &str, backup_id: &str) -> Vec<(String, String)> {
    let keys = archive_keys(prefix, server, backup_id);
    let script = format!(
        "import boto3,sys\ns=boto3.client('s3',endpoint_url='{ENDPOINT}')\n\
         for k in sys.argv[1:]:\n\
         \x20 for u in s.list_multipart_uploads(Bucket='{BUCKET}',Prefix=k).get('Uploads',[]): print(u['Key'], u['UploadId'])"
    );
    let py = format!("{ORACLE}/python");
    let mut a = vec![py.as_str(), "-c", script.as_str()];
    a.extend(keys.iter().map(String::as_str));
    ok(&exec(&a))
        .lines()
        .map(|l| {
            let (k, s) = l.rsplit_once(' ').unwrap();
            (k.to_string(), s.to_string())
        })
        .collect()
}

pub fn abort_multipart(key: &str, upload_id: &str) {
    let script = format!(
        "import boto3\ns=boto3.client('s3',endpoint_url='{ENDPOINT}')\n\
         s.abort_multipart_upload(Bucket='{BUCKET}',Key='{key}',UploadId='{upload_id}')"
    );
    ok(&exec(&[&format!("{ORACLE}/python"), "-c", &script]));
}

/// `key=value` lines of a backup.info.
pub fn info_fields(text: &str) -> Vec<(String, String)> {
    text.lines().filter_map(|l| l.split_once('=').map(|(k, v)| (k.to_string(), v.to_string()))).collect()
}

pub fn field(text: &str, name: &str) -> String {
    info_fields(text)
        .into_iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v)
        .unwrap_or_else(|| panic!("no {name} in\n{text}"))
}

/// Backup ids under `<prefix>/<server>/base/`.
pub fn backup_ids(prefix: &str, server: &str) -> Vec<String> {
    let base = format!("{prefix}/{server}/base/");
    let mut ids: Vec<String> = list(&base)
        .into_iter()
        .filter_map(|(k, _)| k.strip_prefix(&base).and_then(|r| r.split('/').next()).map(str::to_string))
        .collect();
    ids.dedup();
    ids
}

/// Member names of an archive, read with Python `tarfile` (any compression).
pub fn tar_members(key: &str) -> Vec<String> {
    let script = format!(
        "import boto3,io,tarfile,zstandard\ns=boto3.client('s3',endpoint_url='{ENDPOINT}')\n\
         b=s.get_object(Bucket='{BUCKET}',Key='{key}')['Body'].read()\n\
         if '{key}'.endswith('.zst'): b=zstandard.ZstdDecompressor().stream_reader(io.BytesIO(b)).read()\n\
         t=tarfile.open(fileobj=io.BytesIO(b),mode='r:*')\n\
         print('\\n'.join(t.getnames()))"
    );
    ok(&exec(&[&format!("{ORACLE}/python"), "-c", &script])).lines().map(str::to_string).collect()
}

/// Python barman-cloud-restore into a fresh directory, mapping the tablespace.
pub fn python_restore(prefix: &str, server: &str, backup_id: &str, r: &Restored) {
    let ts = format!("{TABLESPACE}:{}", r.ts_dir);
    ok(&python(
        "barman-cloud-restore",
        &["--endpoint-url", ENDPOINT, "--tablespace", &ts, &url(prefix), server, backup_id, &r.dir],
    ));
}
