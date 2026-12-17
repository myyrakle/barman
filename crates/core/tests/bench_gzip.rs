//! gzip throughput of the Rust codec vs Python's zlib (the original's
//! `tarfile` `w|gz` level 9, WAL level 6). Ignored by default; run with
//! `make bench-gzip` (release build). Prints MB/s for both.

use std::io::Write;
use std::time::Instant;

use barman_cloud_core::compression::{encoder, wal_encoder, Compression};

/// Deterministic, PostgreSQL-heap-like data (8 KiB pages of rows with ints,
/// hex text and some zeroed free space): compresses about 3-4x, like a
/// pgbench database.
fn pg_like(size: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(size);
    let mut x: u64 = 0x9E3779B97F4A7C15;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    while out.len() < size {
        let mut page = Vec::with_capacity(8192);
        page.extend_from_slice(&[0u8; 24]);
        while page.len() < 6500 {
            let id = next() % 10_000_000;
            page.extend_from_slice(&(id as u32).to_le_bytes());
            page.extend_from_slice(&((next() % 1000) as u32).to_le_bytes());
            let h = next();
            page.extend_from_slice(format!("{h:016x}{:016x}", h.rotate_left(17)).as_bytes());
            page.extend_from_slice(&[b' '; 20]);
        }
        page.resize(8192, 0);
        out.extend_from_slice(&page);
    }
    out.truncate(size);
    out
}

fn mbps(bytes: usize, secs: f64) -> f64 {
    bytes as f64 / (1 << 20) as f64 / secs
}

#[test]
#[ignore = "benchmark: make bench-gzip"]
fn gzip_throughput() {
    // BENCH_GZIP_FILE: real data (e.g. a tar of a PGDATA `base/`); otherwise
    // BENCH_GZIP_MB (default 128) of generated heap-like pages.
    let data = match std::env::var("BENCH_GZIP_FILE") {
        Ok(f) if !f.is_empty() => std::fs::read(f).unwrap(),
        _ => pg_like(std::env::var("BENCH_GZIP_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(128usize) << 20),
    };
    let size = data.len();
    let backend = "flate2";
    for (what, level) in [("tar (level 9)", 9u32), ("wal (level 6)", 6)] {
        let t = Instant::now();
        let out = if level == 9 {
            let mut w = encoder(Compression::Gzip, Vec::with_capacity(size / 2)).unwrap();
            for c in data.chunks(1 << 20) {
                w.write_all(c).unwrap();
            }
            w.finish().unwrap()
        } else {
            let mut w = wal_encoder(Compression::Gzip, Vec::with_capacity(size / 2), None).unwrap();
            for c in data.chunks(1 << 20) {
                w.write_all(c).unwrap();
            }
            w.finish().unwrap()
        };
        let secs = t.elapsed().as_secs_f64();
        println!(
            "rust   {backend:<28} {what}: {:7.1} MB/s  ratio {:.2}",
            mbps(size, secs),
            size as f64 / out.len() as f64
        );
    }
    // Python's zlib (C) on the same bytes, when the oracle venv exists.
    let py = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/compat/oracle/venv/bin/python");
    if py.exists() {
        let f = std::env::temp_dir().join(format!("barman-rs-bench-{}.bin", std::process::id()));
        std::fs::write(&f, &data).unwrap();
        let o = std::process::Command::new(&py)
            .arg(format!("{}/../../tests/bench/gzip_python.py", env!("CARGO_MANIFEST_DIR")))
            .arg(&f)
            .output()
            .unwrap();
        let _ = std::fs::remove_file(&f);
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
        print!("{}", String::from_utf8_lossy(&o.stdout));
    } else {
        println!("python oracle venv missing: run `make oracle-venv` for the Python numbers");
    }
}
