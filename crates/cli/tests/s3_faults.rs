//! S3 endpoints that accept connections and never answer must not hang the
//! commands: every request is bounded by the connect/read/attempt timeouts
//! and the retry budget. Also: environment knobs are validated before any
//! connection is made. No MinIO needed.

use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_barman-cloud");

/// Accepts connections, reads whatever is sent and never writes a byte.
struct Silent {
    endpoint: String,
    accepted: Arc<AtomicUsize>,
}

fn silent_server() -> Silent {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", l.local_addr().unwrap());
    let accepted = Arc::new(AtomicUsize::new(0));
    let (acc, held) = (accepted.clone(), Arc::new(Mutex::new(Vec::<TcpStream>::new())));
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            acc.fetch_add(1, Ordering::SeqCst);
            let mut r = c.try_clone().unwrap();
            held.lock().unwrap().push(c);
            std::thread::spawn(move || {
                let mut buf = [0u8; 65536];
                while matches!(r.read(&mut buf), Ok(n) if n > 0) {}
            });
        }
    });
    Silent { endpoint, accepted }
}

fn tmpdir(name: &str) -> std::path::PathBuf {
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let d = std::env::temp_dir().join(format!("barman-rs-faults-{name}-{n}"));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Runs the binary and measures the time until the PROCESS exits.
///
/// stdout/stderr go to files, not pipes: on macOS std creates pipes with
/// `pipe()` + a separate `FD_CLOEXEC` (no `pipe2`), so a child spawned by a
/// concurrent test thread in between inherits the write end of another
/// child's stderr pipe. `Command::output()` then waits for EOF until that
/// unrelated child exits too (a ~6 s wal-restore reported at 64 s, the
/// lifetime of the concurrent wal-archive processes). With files and `wait()`
/// a leaked descriptor delays nothing.
fn run(args: &[&str], envs: &[(&str, &str)]) -> (Output, Duration) {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let d = tmpdir(&format!("out{}", SEQ.fetch_add(1, Ordering::SeqCst)));
    let (out, err) = (d.join("stdout"), d.join("stderr"));
    let mut c = Command::new(BIN);
    c.args(args)
        .env("AWS_ACCESS_KEY_ID", "k")
        .env("AWS_SECRET_ACCESS_KEY", "s")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("AWS_PROFILE")
        .env_remove("BARMAN_RS_S3_MAX_ATTEMPTS")
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&out).unwrap())
        .stderr(std::fs::File::create(&err).unwrap());
    for (k, v) in envs {
        c.env(k, v);
    }
    let t = Instant::now();
    let status = c.status().unwrap();
    let took = t.elapsed();
    let o = Output { status, stdout: std::fs::read(&out).unwrap(), stderr: std::fs::read(&err).unwrap() };
    let _ = std::fs::remove_dir_all(&d);
    (o, took)
}

fn check(what: &str, (o, took): (Output, Duration), code: i32, max: Duration) {
    let err = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.code(), Some(code), "{what}: exit code after {took:?}; stderr:\n{err}");
    assert!(took < max, "{what}: took {took:?} (bound {max:?}); stderr:\n{err}");
    assert!(err.contains("timeout") || err.contains("timed out"), "{what}: not a timeout:\n{err}");
}

/// Worst case of one request against a silent endpoint, from the client
/// configuration (`s3::Timeouts`, `retry_config`): every attempt is cut by
/// the attempt timeout `connect 10 s + read + 10 s` at the latest (the read
/// timeout alone ends it once connected), and the standard retry mode waits
/// `1 s * 2^(n-1) * jitter` (< 1 s for the only backoff of 2 attempts).
fn worst_case(attempts: u32, read: u64) -> Duration {
    let attempt = Duration::from_secs(10 + read + 10);
    attempt * attempts + Duration::from_secs(attempts as u64 - 1)
}

/// `--read-timeout 2`, 2 attempts: each command gives up within its bound
/// with its usual exit code for that error (wal-archive: `except Exception`
/// = 4; wal-restore and the connectivity checks: network = 2). Each command
/// fails at its first request (wal-archive: PutObject; wal-restore:
/// ListObjectsV2; check-wal-archive and `--test`: HeadBucket), so its bound
/// is [`worst_case`] of that request plus 10 s for process start-up under
/// load: 2 x 22 s + 1 s + 10 s = 55 s without a body; PutObject of the
/// 64 KiB WAL gets read + 30 s (upload allowance, 30 s steps), so
/// 2 x 52 s + 1 s + 10 s = 115 s. Typical: ~6 s and ~65 s (2 x 32 s + backoff).
#[test]
fn silent_endpoint_times_out_with_read_timeout() {
    let s = silent_server();
    let d = tmpdir("rt");
    let wal = d.join("000000010000000000000001");
    std::fs::write(&wal, vec![0u8; 64 << 10]).unwrap();
    let wal = wal.to_str().unwrap();
    let dest = d.join("out");
    let dest = dest.to_str().unwrap();
    let env = [("BARMAN_RS_S3_MAX_ATTEMPTS", "2")];
    let common = ["--endpoint-url", &s.endpoint, "--read-timeout", "2"];
    let margin = Duration::from_secs(10);
    let (short, put) = (worst_case(2, 2) + margin, worst_case(2, 2 + 30) + margin);
    let a = |cmd: &str, extra: &[&str]| -> Vec<String> {
        let mut v = vec![cmd.to_string()];
        v.extend(common.iter().map(|x| x.to_string()));
        v.extend(extra.iter().map(|x| x.to_string()));
        v
    };
    let cases = [
        ("wal-archive", a("barman-cloud-wal-archive", &["s3://b/p", "srv", wal]), 4, put),
        ("wal-archive --zstd", a("barman-cloud-wal-archive", &["--zstd", "s3://b/p", "srv", wal]), 4, put),
        (
            "wal-restore",
            a("barman-cloud-wal-restore", &["s3://b/p", "srv", "000000010000000000000001", dest]),
            2,
            short,
        ),
        ("check-wal-archive", a("barman-cloud-check-wal-archive", &["s3://b/p", "srv"]), 2, short),
        ("backup-list --test", a("barman-cloud-backup-list", &["--test", "s3://b/p", "srv"]), 2, short),
    ];
    std::thread::scope(|sc| {
        for (what, args, code, bound) in &cases {
            sc.spawn(move || {
                let argv: Vec<&str> = args.iter().map(String::as_str).collect();
                check(what, run(&argv, &env), *code, *bound);
            });
        }
    });
    assert!(s.accepted.load(Ordering::SeqCst) >= 5, "the server was never reached");
    let _ = std::fs::remove_dir_all(&d);
}

/// Without `--read-timeout` (as CloudNativePG runs them) the default 60 s
/// read timeout applies: one attempt gives up after about a minute.
#[test]
fn silent_endpoint_times_out_by_default() {
    let s = silent_server();
    let d = tmpdir("default");
    let dest = d.join("out");
    let t = run(
        &[
            "barman-cloud-wal-restore",
            "--endpoint-url",
            &s.endpoint,
            "s3://b/p",
            "srv",
            "000000010000000000000001",
            dest.to_str().unwrap(),
        ],
        &[("BARMAN_RS_S3_MAX_ATTEMPTS", "1")],
    );
    assert!(t.1 >= Duration::from_secs(55), "gave up before the read timeout: {:?}", t.1);
    // one 60 s read timeout (typical ~61 s); worst case 80 s attempt + 10 s
    check("wal-restore (defaults)", t, 2, worst_case(1, 60) + Duration::from_secs(10));
    let _ = std::fs::remove_dir_all(&d);
}

/// Invalid tuning environment: exit 3 at once, before PostgreSQL or S3 are
/// contacted (both endpoints here would hang).
#[test]
fn invalid_env_is_a_cli_error_before_connecting() {
    let s = silent_server();
    let port = s.endpoint.rsplit(':').next().unwrap().to_string();
    let backup = |envs: &[(&str, &str)], comp: &str| {
        run(
            &[
                "barman-cloud-backup",
                comp,
                "-h",
                "127.0.0.1",
                "-p",
                &port,
                "--endpoint-url",
                &s.endpoint,
                "s3://b/p",
                "srv",
            ],
            envs,
        )
    };
    let quick = Duration::from_secs(10);
    for (what, (o, took)) in [
        ("zstd level", backup(&[("BARMAN_RS_ZSTD_LEVEL", "99")], "--zstd")),
        ("zstd threads", backup(&[("BARMAN_RS_ZSTD_THREADS", "many")], "--zstd")),
        ("max attempts (backup)", backup(&[("BARMAN_RS_S3_MAX_ATTEMPTS", "0")], "--gzip")),
        (
            "max attempts (wal-restore)",
            run(
                &[
                    "barman-cloud-wal-restore",
                    "--endpoint-url",
                    &s.endpoint,
                    "s3://b/p",
                    "srv",
                    "000000010000000000000001",
                    "/tmp/x",
                ],
                &[("BARMAN_RS_S3_MAX_ATTEMPTS", "lots")],
            ),
        ),
    ] {
        let err = String::from_utf8_lossy(&o.stderr);
        assert_eq!(o.status.code(), Some(3), "{what}: {err}");
        assert!(took < quick, "{what}: took {took:?}");
        assert!(err.contains("Invalid value for BARMAN_RS_"), "{what}: {err}");
    }
    assert_eq!(s.accepted.load(Ordering::SeqCst), 0, "nothing may be contacted");
}
