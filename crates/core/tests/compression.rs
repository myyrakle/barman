mod common;
use barman_cloud_core::compression::*;
use std::io::{Read, Write};
use std::process::Command;

fn sample(len: usize) -> Vec<u8> {
    // pseudo-random blocks interleaved with repeated blocks
    let mut v = Vec::with_capacity(len);
    let mut x: u64 = 0x9E3779B97F4A7C15;
    while v.len() < len {
        for _ in 0..4096 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            v.push((x >> 24) as u8);
        }
        v.extend(std::iter::repeat(b'z').take(4096));
    }
    v.truncate(len);
    v
}

#[test]
fn zstd_roundtrip_mt() {
    let data = sample(64 << 20);
    let mut w = encoder(Compression::Zstd, Vec::new()).unwrap();
    for chunk in data.chunks(1 << 20) {
        w.write_all(chunk).unwrap();
    }
    let out = w.finish().unwrap();
    assert_eq!(zstd::zstd_safe::find_frame_compressed_size(&out).unwrap(), out.len());
    let mut back = Vec::new();
    decoder(Compression::Zstd, std::io::Cursor::new(out)).unwrap().read_to_end(&mut back).unwrap();
    assert!(back == data);
}

#[test]
fn zstd_multi_frame_and_gzip_multi_member_read() {
    let a = zstd::encode_all(&b"abc"[..], 1).unwrap();
    let mut cat = a.clone();
    cat.extend(zstd::encode_all(&b"def"[..], 1).unwrap());
    let mut s = String::new();
    decoder(Compression::Zstd, std::io::Cursor::new(cat)).unwrap().read_to_string(&mut s).unwrap();
    assert_eq!(s, "abcdef");

    let g1 = compress_file(Compression::Gzip, &b"abc"[..], Vec::new(), None).unwrap();
    let mut cat = g1;
    cat.extend(compress_file(Compression::Gzip, &b"def"[..], Vec::new(), None).unwrap());
    let mut s = String::new();
    decoder(Compression::Gzip, std::io::Cursor::new(cat)).unwrap().read_to_string(&mut s).unwrap();
    assert_eq!(s, "abcdef");
}

struct FailingWriter;
impl Write for FailingWriter {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(std::io::ErrorKind::Other, "disk full"))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::new(std::io::ErrorKind::Other, "disk full"))
    }
}

#[test]
fn finish_surfaces_sink_errors() {
    for c in [Compression::Gzip, Compression::Zstd, Compression::None] {
        let mut w = encoder(c, FailingWriter).unwrap();
        let _ = w.write_all(&sample(1 << 20)); // may or may not fail (buffering)
        let err = w.finish().err().unwrap_or_else(|| panic!("{c:?}: finish() hid the sink error"));
        assert!(err.to_string().contains("disk full"), "{c:?}: {err}");
    }
    let r = compress_file(Compression::Zstd, &b"hello"[..], FailingWriter, None);
    assert!(r.is_err());
}

#[test]
fn finish_returns_complete_stream() {
    let mut w = encoder(Compression::Zstd, Vec::new()).unwrap();
    w.write_all(b"hello").unwrap();
    let out = w.finish().unwrap();
    assert_eq!(zstd::decode_all(&out[..]).unwrap(), b"hello");
}

#[test]
fn wal_defaults_and_level_semantics() {
    assert_eq!(CompressionLevel::resolve(None, Compression::Gzip), 6);
    assert_eq!(CompressionLevel::resolve(None, Compression::Zstd), 4);
    assert_eq!(CompressionLevel::resolve(Some(CompressionLevel::Low), Compression::Gzip), 1);
    assert_eq!(CompressionLevel::resolve(Some(CompressionLevel::High), Compression::Zstd), 9);
    assert_eq!(CompressionLevel::resolve(Some(CompressionLevel::Int(99)), Compression::Gzip), 9);
    assert_eq!(CompressionLevel::resolve(Some(CompressionLevel::Int(0)), Compression::Gzip), 1);
    assert_eq!(CompressionLevel::resolve(Some(CompressionLevel::Int(-99)), Compression::Zstd), -22);
    assert_eq!(CompressionLevel::parse("HIGH").unwrap(), CompressionLevel::High);
    assert_eq!(CompressionLevel::parse("-5").unwrap(), CompressionLevel::Int(-5));
    assert!(CompressionLevel::parse("fast").is_err());
    assert!(CompressionLevel::parse("-").is_err());
    // WAL zstd is a single frame (single-threaded)
    let out = compress_file(Compression::Zstd, &sample(1 << 20)[..], Vec::new(), None).unwrap();
    assert_eq!(zstd::zstd_safe::find_frame_compressed_size(&out).unwrap(), out.len());
}

#[test]
fn suffixes_and_cli() {
    assert_eq!(Compression::None.tar_suffix(), "");
    assert_eq!(Compression::Gzip.tar_suffix(), ".gz");
    assert_eq!(Compression::Zstd.tar_suffix(), ".zst");
    assert_eq!(Compression::from_cli("--gzip").unwrap(), Compression::Gzip);
    assert_eq!(Compression::from_cli("--zstd").unwrap(), Compression::Zstd);
    assert!(Compression::from_cli("--bzip2").is_err());
    assert!(Compression::from_cli("--lz4").is_err());
    assert_eq!(Compression::from_key_suffix("a/b/data.tar").unwrap(), Compression::None);
    assert_eq!(Compression::from_key_suffix("a/000000010000000000000001.zst").unwrap(), Compression::Zstd);
    assert_eq!(Compression::from_key_suffix("a/16384.tar.gz").unwrap(), Compression::Gzip);
    assert_eq!(Compression::from_key_suffix("00000002.history").unwrap(), Compression::None);
}

#[test]
fn unsupported_suffix_errors() {
    for k in ["x.tar.lz4", "x.tar.bz2", "x.snappy", "x.xz"] {
        assert!(matches!(Compression::from_key_suffix(k), Err(CompressionError::Unsupported(_))), "{k}");
    }
}

/// false = skip (BARMAN_RS_IT unset). With BARMAN_RS_IT=1 a missing oracle
/// (python or `zstandard`) fails loudly.
fn oracle_ready() -> bool {
    if std::env::var("BARMAN_RS_IT").ok().as_deref() != Some("1") {
        return false;
    }
    let out = common::oracle("python", &["-c", "import zstandard, barman.clients.cloud_compression"]);
    assert!(
        out.status.success(),
        "oracle python / zstandard missing (make oracle-venv): {}",
        String::from_utf8_lossy(&out.stderr)
    );
    true
}

fn script() -> String {
    format!("{}/../../tests/compat/oracle/tar_codec.py", env!("CARGO_MANIFEST_DIR"))
}

fn build_tar(members: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut b = tar::Builder::new(Vec::new());
    for (n, d) in members {
        let mut h = tar::Header::new_gnu();
        h.set_size(d.len() as u64);
        h.set_mode(0o644);
        b.append_data(&mut h, n, &d[..]).unwrap();
    }
    b.into_inner().unwrap()
}

fn sha(d: &[u8]) -> String {
    use std::fmt::Write;
    let out = Command::new("shasum").args(["-a", "256"]).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped())
        .spawn().and_then(|mut c| { c.stdin.take().unwrap().write_all(d)?; c.wait_with_output() }).unwrap();
    let s = String::from_utf8(out.stdout).unwrap();
    let mut r = String::new();
    write!(r, "{}", s.split_whitespace().next().unwrap()).unwrap();
    r
}

#[test]
fn python_reads_rust_zstd_tar() {
    if !oracle_ready() {
        return;
    }
    let members: Vec<(&str, Vec<u8>)> = vec![("a.txt", sample(3 << 20)), ("dir/b.bin", b"xyz".repeat(100_000))];
    let tarball = build_tar(&members);
    let path = std::env::temp_dir().join(format!("bcrs-py-{}.tar.zst", std::process::id()));
    let f = std::fs::File::create(&path).unwrap();
    let mut w = encoder(Compression::Zstd, f).unwrap();
    w.write_all(&tarball).unwrap();
    w.finish().unwrap();
    let out = common::oracle("python", &[&script(), "read", "zst", path.to_str().unwrap()]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let got = String::from_utf8(out.stdout).unwrap();
    let want: String = members.iter().map(|(n, d)| format!("{n} {} {}\n", d.len(), sha(d))).collect();
    assert_eq!(got, want);
    std::fs::remove_file(&path).ok();
}

#[test]
fn python_reads_rust_gzip_tar() {
    if !oracle_ready() {
        return;
    }
    let members: Vec<(&str, Vec<u8>)> = vec![("a.txt", sample(1 << 20))];
    let tarball = build_tar(&members);
    let path = std::env::temp_dir().join(format!("bcrs-py-{}.tar.gz", std::process::id()));
    let mut w = encoder(Compression::Gzip, std::fs::File::create(&path).unwrap()).unwrap();
    w.write_all(&tarball).unwrap();
    w.finish().unwrap();
    let out = common::oracle("python", &[&script(), "read", "gz", path.to_str().unwrap()]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(String::from_utf8(out.stdout).unwrap(), format!("a.txt {} {}\n", members[0].1.len(), sha(&members[0].1)));
    std::fs::remove_file(&path).ok();
}

#[test]
fn rust_reads_python_gzip() {
    if !oracle_ready() {
        return;
    }
    let path = std::env::temp_dir().join(format!("bcrs-pygz-{}.tar.gz", std::process::id()));
    let out = common::oracle("python", &[&script(), "writegz", path.to_str().unwrap()]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let r = decoder(Compression::Gzip, std::fs::File::open(&path).unwrap()).unwrap();
    let mut ar = tar::Archive::new(r);
    let mut seen = vec![];
    for e in ar.entries().unwrap() {
        let mut e = e.unwrap();
        let mut d = Vec::new();
        e.read_to_end(&mut d).unwrap();
        seen.push((e.path().unwrap().to_string_lossy().to_string(), d));
    }
    assert_eq!(seen, vec![("a.txt".to_string(), b"hello\n".repeat(1000)), ("dir/b.bin".to_string(), (0..=255u8).collect::<Vec<_>>().repeat(400))]);
    std::fs::remove_file(&path).ok();
}

#[test]
fn wal_file_level_interop_with_python() {
    if !oracle_ready() {
        return;
    }
    let data = sample(2 << 20);
    let pid = std::process::id();
    let [plain, z, back] = ["plain", "z", "back"].map(|n| std::env::temp_dir().join(format!("bcrs-wal-{pid}-{n}")));
    std::fs::write(&plain, &data).unwrap();
    // rust -> python
    compress_file(Compression::Zstd, &data[..], std::fs::File::create(&z).unwrap(), Some(CompressionLevel::Int(4))).unwrap();
    let out = common::oracle("python", &[&script(), "wal-unzst", z.to_str().unwrap(), back.to_str().unwrap()]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(std::fs::read(&back).unwrap() == data);
    // python -> rust
    let out = common::oracle("python", &[&script(), "wal-zst", plain.to_str().unwrap(), z.to_str().unwrap()]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let mut sink = Vec::new();
    decompress_to_file(Compression::Zstd, std::fs::File::open(&z).unwrap(), &mut sink).unwrap();
    assert!(sink == data);
    // rust gzip WAL -> python decompress_to_file(.., "gzip")
    let gz = std::env::temp_dir().join(format!("bcrs-wal-{pid}-gz"));
    compress_file(Compression::Gzip, &data[..], std::fs::File::create(&gz).unwrap(), None).unwrap();
    let out = common::oracle("python", &[&script(), "wal-ungz", gz.to_str().unwrap(), back.to_str().unwrap()]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(std::fs::read(&back).unwrap() == data);
    std::fs::remove_file(&gz).ok();
    for p in [plain, z, back] {
        std::fs::remove_file(p).ok();
    }
}
