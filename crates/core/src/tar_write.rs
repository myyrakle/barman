//! Streaming tar writer for base backups of a LIVE data directory.
//!
//! Port of the original `TarFileIgnoringTruncate` (PAX format) +
//! `CloudUploadController.upload_directory/add_file/add_fileobj`:
//!
//! - every header is a POSIX ustar block, preceded by a PAX extended header
//!   (`././@PaxHeader`, type `x`) when a value does not fit (path/linkpath > 100
//!   chars or non-ASCII, uname/gname > 32 or non-ASCII, uid/gid ≥ 8^7,
//!   size ≥ 8^11) or the mtime has a fractional part — the same rules as
//!   Python's `TarInfo.create_pax_header`;
//! - a regular file is written with the size observed by `lstat`; if it is
//!   shorter when read (truncated while copying) the rest is zero padded, if it
//!   grew only the stat size is copied (`copyfileobj_pad_truncate`);
//! - files and directories that vanish (`ENOENT`) between listing and opening
//!   are skipped during a directory walk (WAL replay fixes them at restore);
//! - symlinks are stored as symlink entries; symlinks to directories found
//!   during a walk are neither followed nor stored (`os.walk(followlinks=False)`
//!   puts them in `dirs` and never visits them);
//! - hard links are stored as independent regular files (the original records
//!   a `LNKTYPE` entry for the second name of a hard-linked file inside the same
//!   archive; storing the content twice restores to identical data);
//! - sockets are skipped (Python `gettarinfo` returns `None`); device files are
//!   rejected with an error (not expected in a data directory).
//!
//! Errors are always returned; nothing relies on `Drop`. Call
//! [`TarStream::finish`] to write the end-of-archive marker.

use crate::exclude::path_allowed;
use std::collections::HashMap;
use std::fs::{self, File, Metadata};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

const BLOCK: usize = 512;
/// Python `tarfile.RECORDSIZE` (20 blocks): the archive is padded to it on close.
const RECORD: u64 = 20 * BLOCK as u64;
const COPY_BUF: usize = 1 << 20;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Reg,
    Dir,
    Symlink,
    Fifo,
}

impl Kind {
    fn flag(self) -> u8 {
        match self {
            Kind::Reg => b'0',
            Kind::Dir => b'5',
            Kind::Symlink => b'2',
            Kind::Fifo => b'6',
        }
    }
}

struct Meta {
    kind: Kind,
    mode: u32,
    uid: u64,
    gid: u64,
    size: u64,
    mtime_sec: i64,
    mtime_nsec: u32,
    linkname: Vec<u8>,
    uname: Vec<u8>,
    gname: Vec<u8>,
}

/// See [`TarStream::set_test_hook`].
pub type TestHook = Box<dyn FnMut(&Path) + Send>;

/// Child names of a directory: `(dirs, nondirs)`.
type Listing = (Vec<Vec<u8>>, Vec<Vec<u8>>);

struct Counting<W> {
    inner: W,
    n: u64,
}

impl<W: Write> Counting<W> {
    fn write_all(&mut self, b: &[u8]) -> io::Result<()> {
        self.inner.write_all(b)?;
        self.n += b.len() as u64;
        Ok(())
    }
}

/// Tar archive writer over any `W: Write` (a file, or a `CompressWriter`).
pub struct TarStream<W: Write> {
    w: Counting<W>,
    buf: Vec<u8>,
    unames: HashMap<u32, Vec<u8>>,
    gnames: HashMap<u32, Vec<u8>>,
    hook: Option<TestHook>,
}

fn is_enoent(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound
}

impl<W: Write> TarStream<W> {
    pub fn new(w: W) -> Self {
        TarStream {
            w: Counting { inner: w, n: 0 },
            buf: vec![0u8; COPY_BUF],
            unames: HashMap::new(),
            gnames: HashMap::new(),
            hook: None,
        }
    }

    /// Test hook: called with the source path after its `lstat` and before it
    /// is opened/read, so tests can make it vanish or shrink at that moment.
    #[doc(hidden)]
    pub fn set_test_hook(&mut self, f: TestHook) {
        self.hook = Some(f);
    }

    /// Total bytes written to the underlying writer so far.
    pub fn bytes_written(&self) -> u64 {
        self.w.n
    }

    /// `CloudUploadController.upload_directory(src, exclude, include)`.
    ///
    /// Walks `src` like `os.walk` (top-down, a directory's entry, then its
    /// files, then its subdirectories), matching relative paths (`.`, `./f`,
    /// `d/f`) with [`path_allowed`]. An excluded directory prunes its whole
    /// subtree (except the root `.`, whose files and subdirectories are still
    /// visited). Entries are sorted by name within a directory (the original
    /// uses filesystem order). `arc_prefix` ("" for the original layout) is
    /// prepended to every archive name.
    ///
    /// A directory that cannot be listed is skipped silently like `os.walk`
    /// does (a warning is printed for errors other than `ENOENT`).
    ///
    /// Returns the number of bytes this call wrote to the underlying writer.
    pub fn add_dir_tree(
        &mut self,
        src: &Path,
        arc_prefix: &str,
        exclude: &[String],
        include: Option<&[String]>,
    ) -> io::Result<u64> {
        self.add_dir_tree_with(src, arc_prefix, exclude, include, &mut |_| Ok(()))
    }

    /// [`add_dir_tree`](Self::add_dir_tree) calling `before_add` right before
    /// each entry (directory or file) is added, after the include/exclude
    /// decision — where the original calls `CloudUploadController._get_tar`.
    /// The hook may call [`replace_writer`](Self::replace_writer) to roll over
    /// to the next archive. The returned byte count covers only the current
    /// writer when the hook replaced it.
    pub fn add_dir_tree_with(
        &mut self,
        src: &Path,
        arc_prefix: &str,
        exclude: &[String],
        include: Option<&[String]>,
        before_add: &mut dyn FnMut(&mut Self) -> io::Result<()>,
    ) -> io::Result<u64> {
        let start = self.bytes_written();
        let mut stack: Vec<(PathBuf, Vec<u8>)> = vec![(src.to_path_buf(), b".".to_vec())];
        while let Some((dir, rel)) = stack.pop() {
            let (mut dirs, files) = match list_dir(&dir) {
                Ok(v) => v,
                Err(e) => {
                    if !is_enoent(&e) {
                        eprintln!("WARNING: skipping directory {}: {e}", dir.display());
                    }
                    continue;
                }
            };
            let child_rel = |name: &[u8]| -> Vec<u8> {
                if rel == b"." {
                    name.to_vec()
                } else {
                    [&rel[..], b"/", name].concat()
                }
            };
            let allowed = path_allowed(exclude, include, &rel, true);
            if !allowed && rel != b"." {
                dirs.clear();
            }
            // os.walk pushes the (possibly pruned) subdirectories after the body
            // of the loop ran, whatever `continue` path the body took.
            let push_dirs = |stack: &mut Vec<(PathBuf, Vec<u8>)>, dirs: &[Vec<u8>]| {
                for d in dirs.iter().rev() {
                    let p = dir.join(std::ffi::OsStr::from_bytes(d));
                    let is_link = fs::symlink_metadata(&p)
                        .map(|m| m.file_type().is_symlink())
                        .unwrap_or(false);
                    if !is_link {
                        stack.push((p, child_rel(d)));
                    }
                }
            };
            if !allowed {
                push_dirs(&mut stack, &dirs);
                continue;
            }
            let dir_arc = join_arc(arc_prefix, &rel);
            before_add(self)?;
            if !self.add_path(&dir, &dir_arc, None, true)? {
                push_dirs(&mut stack, &dirs);
                continue;
            }
            for f in &files {
                // `os.path.join(tar_root, item)`: "./name" at the root.
                let item_rel = [&rel[..], b"/", &f[..]].concat();
                if !path_allowed(exclude, include, &item_rel, false) {
                    continue;
                }
                let p = dir.join(std::ffi::OsStr::from_bytes(f));
                before_add(self)?;
                self.add_path(&p, &join_arc(arc_prefix, &item_rel), None, true)?;
            }
            push_dirs(&mut stack, &dirs);
        }
        Ok(self.bytes_written().saturating_sub(start))
    }

    /// `CloudUploadController.add_file`: add one filesystem entry under
    /// `arcname` (not recursive). A missing `src` is an error here.
    pub fn add_file(&mut self, src: &Path, arcname: &str) -> io::Result<()> {
        self.add_path(src, arcname.as_bytes(), None, false)
            .map(|_| ())
    }

    /// Like [`add_file`](Self::add_file) but uses `size` as the entry size
    /// instead of the size returned by `lstat` (the content is still read from
    /// `src`: zero padded if shorter, cut if longer). Meant for tests that
    /// simulate a file truncated between stat and read, and for callers that
    /// already stat'ed the file.
    pub fn add_file_with_size(&mut self, src: &Path, arcname: &str, size: u64) -> io::Result<()> {
        self.add_path(src, arcname.as_bytes(), Some(size), false)
            .map(|_| ())
    }

    /// `CloudUploadController.add_fileobj`: an in-memory regular file with
    /// mtime 0 and empty uname/gname. NOTE: the original has a bug where the
    /// `uid` argument is written to the gid field (so the uid it stores is
    /// always 0, gid is the `gid` argument); callers wanting byte-identical
    /// metadata pass `uid = 0`.
    pub fn add_bytes(
        &mut self,
        arcname: &str,
        data: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> io::Result<()> {
        let meta = Meta {
            kind: Kind::Reg,
            mode,
            uid: uid as u64,
            gid: gid as u64,
            size: data.len() as u64,
            mtime_sec: 0,
            mtime_nsec: 0,
            linkname: Vec::new(),
            uname: Vec::new(),
            gname: Vec::new(),
        };
        self.write_header(arcname.as_bytes(), &meta)?;
        self.w.write_all(data)?;
        self.pad(data.len() as u64)
    }

    /// Write the end-of-archive marker (two zero blocks, then zero padding to
    /// a multiple of 10240 bytes like Python's `tarfile`), flush and return
    /// the writer. The writer itself is NOT finished (e.g. call
    /// `CompressWriter::finish` on the result).
    pub fn finish(mut self) -> io::Result<W> {
        self.write_eof()?;
        Ok(self.w.inner)
    }

    /// Returns the writer WITHOUT terminating the archive (for abandoning a
    /// failed backup: the result is not a valid tar).
    pub fn into_writer(self) -> W {
        self.w.inner
    }

    /// Terminates the current archive like [`finish`](Self::finish) and
    /// continues writing a new, independent archive to `next` (the original
    /// rolls over to `<name>_0001.tar...` this way: every part is a complete
    /// tar). Returns the previous writer, which the caller must finish.
    pub fn replace_writer(&mut self, next: W) -> io::Result<W> {
        self.write_eof()?;
        let prev = std::mem::replace(&mut self.w, Counting { inner: next, n: 0 });
        Ok(prev.inner)
    }

    fn write_eof(&mut self) -> io::Result<()> {
        self.w.write_all(&[0u8; 2 * BLOCK])?;
        let rem = self.w.n % RECORD;
        if rem != 0 {
            let pad = vec![0u8; (RECORD - rem) as usize];
            self.w.write_all(&pad)?;
        }
        self.w.inner.flush()
    }

    /// `TarFile.add(src, arcname, recursive=False)`. Returns `Ok(false)` when
    /// the entry was skipped (vanished with `skip_enoent`, or a socket).
    fn add_path(
        &mut self,
        src: &Path,
        arcname: &[u8],
        size: Option<u64>,
        skip_enoent: bool,
    ) -> io::Result<bool> {
        let md = match fs::symlink_metadata(src) {
            Ok(m) => m,
            Err(e) if skip_enoent && is_enoent(&e) => return Ok(false),
            Err(e) => return Err(with_path(e, src)),
        };
        if let Some(h) = self.hook.as_mut() {
            h(src);
        }
        let ft = md.file_type();
        let mut name = arcname.to_vec();
        if ft.is_dir() {
            if !name.ends_with(b"/") {
                name.push(b'/');
            }
            let meta = self.meta(&md, Kind::Dir, 0, Vec::new());
            self.write_header(&name, &meta)?;
            Ok(true)
        } else if ft.is_symlink() {
            let target = match fs::read_link(src) {
                Ok(t) => t,
                Err(e) if skip_enoent && is_enoent(&e) => return Ok(false),
                Err(e) => return Err(with_path(e, src)),
            };
            let meta = self.meta(
                &md,
                Kind::Symlink,
                0,
                target.as_os_str().as_bytes().to_vec(),
            );
            self.write_header(&name, &meta)?;
            Ok(true)
        } else if ft.is_file() {
            let mut f = match File::open(src) {
                Ok(f) => f,
                Err(e) if skip_enoent && is_enoent(&e) => return Ok(false),
                Err(e) => return Err(with_path(e, src)),
            };
            let size = size.unwrap_or(md.len());
            let meta = self.meta(&md, Kind::Reg, size, Vec::new());
            self.write_header(&name, &meta)?;
            self.copy_padded(&mut f, size)
                .map_err(|e| with_path(e, src))?;
            self.pad(size)?;
            Ok(true)
        } else if ft.is_fifo() {
            let meta = self.meta(&md, Kind::Fifo, 0, Vec::new());
            self.write_header(&name, &meta)?;
            Ok(true)
        } else if ft.is_socket() {
            Ok(false)
        } else {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "{}: device files are not supported in a backup",
                    src.display()
                ),
            ))
        }
    }

    /// Copy exactly `size` bytes: zero fill if the source ends early, ignore
    /// whatever follows `size`.
    fn copy_padded(&mut self, src: &mut File, size: u64) -> io::Result<()> {
        let mut left = size;
        let mut eof = false;
        while left > 0 {
            let want = left.min(self.buf.len() as u64) as usize;
            let got = if eof {
                0
            } else {
                loop {
                    match src.read(&mut self.buf[..want]) {
                        Ok(n) => break n,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e),
                    }
                }
            };
            if got == 0 {
                eof = true;
                self.buf[..want].fill(0);
                self.w.write_all(&self.buf[..want])?;
                left -= want as u64;
            } else {
                self.w.write_all(&self.buf[..got])?;
                left -= got as u64;
            }
        }
        Ok(())
    }

    fn pad(&mut self, size: u64) -> io::Result<()> {
        let rem = (size % BLOCK as u64) as usize;
        if rem != 0 {
            self.w.write_all(&[0u8; BLOCK][..BLOCK - rem])?;
        }
        Ok(())
    }

    fn meta(&mut self, md: &Metadata, kind: Kind, size: u64, linkname: Vec<u8>) -> Meta {
        let uid = md.uid();
        let gid = md.gid();
        let uname = self
            .unames
            .entry(uid)
            .or_insert_with(|| lookup_user(uid))
            .clone();
        let gname = self
            .gnames
            .entry(gid)
            .or_insert_with(|| lookup_group(gid))
            .clone();
        Meta {
            kind,
            mode: md.mode(),
            uid: uid as u64,
            gid: gid as u64,
            size,
            mtime_sec: md.mtime(),
            mtime_nsec: md.mtime_nsec() as u32,
            linkname,
            uname,
            gname,
        }
    }

    /// `TarInfo.create_pax_header` + `_create_header(USTAR)`.
    fn write_header(&mut self, name: &[u8], m: &Meta) -> io::Result<()> {
        let mut pax: Vec<(&str, Vec<u8>)> = Vec::new();
        for (key, val, len) in [
            ("path", name, 100usize),
            ("linkpath", &m.linkname[..], 100),
            ("uname", &m.uname[..], 32),
            ("gname", &m.gname[..], 32),
        ] {
            if !val.is_ascii() || char_len(val) > len {
                pax.push((key, val.to_vec()));
            }
        }
        let fits = |v: u64, digits: u32| v < 8u64.pow(digits - 1);
        let uid = if fits(m.uid, 8) {
            m.uid
        } else {
            pax.push(("uid", m.uid.to_string().into_bytes()));
            0
        };
        let gid = if fits(m.gid, 8) {
            m.gid
        } else {
            pax.push(("gid", m.gid.to_string().into_bytes()));
            0
        };
        let size = if fits(m.size, 12) {
            m.size
        } else {
            pax.push(("size", m.size.to_string().into_bytes()));
            0
        };
        let rounded = round_mtime(m.mtime_sec, m.mtime_nsec);
        let mtime = if rounded >= 0 && fits(rounded as u64, 12) {
            if m.mtime_nsec != 0 {
                pax.push(("mtime", fmt_mtime(m.mtime_sec, m.mtime_nsec).into_bytes()));
            }
            rounded as u64
        } else {
            pax.push(("mtime", fmt_mtime(m.mtime_sec, m.mtime_nsec).into_bytes()));
            0
        };

        if !pax.is_empty() {
            let records = pax_records(&pax);
            let h = ustar_block(
                b"././@PaxHeader",
                0,
                0,
                0,
                records.len() as u64,
                0,
                b'x',
                b"",
                b"",
                b"",
            );
            self.w.write_all(&h)?;
            self.w.write_all(&records)?;
            self.pad(records.len() as u64)?;
        }
        let h = ustar_block(
            name,
            m.mode & 0o7777,
            uid,
            gid,
            size,
            mtime,
            m.kind.flag(),
            &m.linkname,
            &m.uname,
            &m.gname,
        );
        self.w.write_all(&h)
    }
}

fn with_path(e: io::Error, p: &Path) -> io::Error {
    io::Error::new(e.kind(), format!("{}: {e}", p.display()))
}

/// `os.walk` listing step: `(dirs, nondirs)` names, `is_dir` following symlinks.
fn list_dir(dir: &Path) -> io::Result<Listing> {
    let mut entries: Vec<(Vec<u8>, bool)> = Vec::new();
    for ent in fs::read_dir(dir)? {
        let ent = ent?;
        let name = ent.file_name().as_bytes().to_vec();
        let is_dir = match ent.file_type() {
            Ok(t) if t.is_symlink() => fs::metadata(ent.path())
                .map(|m| m.is_dir())
                .unwrap_or(false),
            Ok(t) => t.is_dir(),
            Err(_) => false,
        };
        entries.push((name, is_dir));
    }
    entries.sort();
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    for (n, d) in entries {
        if d {
            dirs.push(n)
        } else {
            files.push(n)
        }
    }
    Ok((dirs, files))
}

fn join_arc(prefix: &str, rel: &[u8]) -> Vec<u8> {
    if prefix.is_empty() {
        return rel.to_vec();
    }
    let p = prefix.trim_end_matches('/').as_bytes();
    if rel == b"." {
        p.to_vec()
    } else {
        let r = rel.strip_prefix(b"./").unwrap_or(rel);
        [p, b"/", r].concat()
    }
}

/// Number of Python `str` characters (UTF-8 scalars, one per undecodable byte).
fn char_len(b: &[u8]) -> usize {
    b.utf8_chunks()
        .map(|c| c.valid().chars().count() + c.invalid().len())
        .sum()
}

/// Python `round(st_mtime)` (banker's rounding on .5, sub-second precision).
fn round_mtime(sec: i64, nsec: u32) -> i64 {
    match nsec.cmp(&500_000_000) {
        std::cmp::Ordering::Less => sec,
        std::cmp::Ordering::Greater => sec + 1,
        std::cmp::Ordering::Equal => {
            if sec % 2 == 0 {
                sec
            } else {
                sec + 1
            }
        }
    }
}

/// Decimal representation of `sec + nsec/1e9` (pax `mtime` value).
fn fmt_mtime(sec: i64, nsec: u32) -> String {
    if nsec == 0 {
        return sec.to_string();
    }
    let (neg, whole, frac) = if sec < 0 {
        // -(|sec| - 1) - (1e9 - nsec)/1e9
        (true, (-(sec + 1)) as u64, 1_000_000_000 - nsec)
    } else {
        (false, sec as u64, nsec)
    };
    let f = format!("{frac:09}");
    format!(
        "{}{whole}.{}",
        if neg { "-" } else { "" },
        f.trim_end_matches('0')
    )
}

/// PAX extended header payload (`_create_pax_generic_header`).
fn pax_records(pax: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::new();
    if pax.iter().any(|(_, v)| std::str::from_utf8(v).is_err()) {
        out.extend_from_slice(b"21 hdrcharset=BINARY\n");
    }
    for (k, v) in pax {
        let l = k.len() + v.len() + 3;
        let mut p = 0usize;
        loop {
            let n = l + p.to_string().len();
            if n == p {
                break;
            }
            p = n;
        }
        out.extend_from_slice(p.to_string().as_bytes());
        out.push(b' ');
        out.extend_from_slice(k.as_bytes());
        out.push(b'=');
        out.extend_from_slice(v);
        out.push(b'\n');
    }
    out
}

/// `stn(s, length, "ascii", "replace")`: non-ASCII characters become `?`,
/// truncated to `length`, NUL padded.
fn put_str(dst: &mut [u8], s: &[u8]) {
    let mut ascii = Vec::with_capacity(s.len());
    for chunk in s.utf8_chunks() {
        for c in chunk.valid().chars() {
            ascii.push(if c.is_ascii() { c as u8 } else { b'?' });
        }
        ascii.extend(std::iter::repeat_n(b'?', chunk.invalid().len()));
    }
    let n = ascii.len().min(dst.len());
    dst[..n].copy_from_slice(&ascii[..n]);
}

/// `itn(n, digits)` for in-range values: zero-padded octal + NUL.
fn put_octal(dst: &mut [u8], v: u64) {
    let digits = dst.len() - 1;
    let s = format!("{v:0digits$o}");
    dst[..digits].copy_from_slice(s.as_bytes());
    dst[digits] = 0;
}

#[allow(clippy::too_many_arguments)]
fn ustar_block(
    name: &[u8],
    mode: u32,
    uid: u64,
    gid: u64,
    size: u64,
    mtime: u64,
    flag: u8,
    linkname: &[u8],
    uname: &[u8],
    gname: &[u8],
) -> [u8; BLOCK] {
    let mut h = [0u8; BLOCK];
    put_str(&mut h[0..100], name);
    put_octal(&mut h[100..108], mode as u64);
    put_octal(&mut h[108..116], uid);
    put_octal(&mut h[116..124], gid);
    put_octal(&mut h[124..136], size);
    put_octal(&mut h[136..148], mtime);
    h[148..156].fill(b' ');
    h[156] = flag;
    put_str(&mut h[157..257], linkname);
    h[257..265].copy_from_slice(b"ustar\x0000");
    put_str(&mut h[265..297], uname);
    put_str(&mut h[297..329], gname);
    let sum: u32 = h.iter().map(|&b| b as u32).sum();
    let c = format!("{sum:06o}\0");
    h[148..155].copy_from_slice(c.as_bytes());
    h
}

fn lookup_user(uid: u32) -> Vec<u8> {
    let mut buf = vec![0 as libc::c_char; 16 * 1024];
    let mut pw: libc::passwd = unsafe { std::mem::zeroed() };
    let mut res: *mut libc::passwd = std::ptr::null_mut();
    let rc = unsafe { libc::getpwuid_r(uid, &mut pw, buf.as_mut_ptr(), buf.len(), &mut res) };
    if rc != 0 || res.is_null() || pw.pw_name.is_null() {
        return Vec::new();
    }
    unsafe { std::ffi::CStr::from_ptr(pw.pw_name) }
        .to_bytes()
        .to_vec()
}

fn lookup_group(gid: u32) -> Vec<u8> {
    let mut buf = vec![0 as libc::c_char; 16 * 1024];
    let mut gr: libc::group = unsafe { std::mem::zeroed() };
    let mut res: *mut libc::group = std::ptr::null_mut();
    let rc = unsafe { libc::getgrgid_r(gid, &mut gr, buf.as_mut_ptr(), buf.len(), &mut res) };
    if rc != 0 || res.is_null() || gr.gr_name.is_null() {
        return Vec::new();
    }
    unsafe { std::ffi::CStr::from_ptr(gr.gr_name) }
        .to_bytes()
        .to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pax_record_lengths() {
        // Python: "%d %s=%s\n" where %d counts itself.
        let r = pax_records(&[("path", b"a".to_vec())]);
        assert_eq!(r, b"9 path=a\n");
        let long = vec![b'x'; 95];
        let r = pax_records(&[("path", long.clone())]);
        assert_eq!(r.len(), 105);
        assert!(r.starts_with(b"105 path="));
    }

    #[test]
    fn large_size_goes_to_pax() {
        let mut t = TarStream::new(Vec::new());
        let size = 9u64 << 30;
        let m = Meta {
            kind: Kind::Reg,
            mode: 0o600,
            uid: 1,
            gid: 1,
            size,
            mtime_sec: 5,
            mtime_nsec: 0,
            linkname: Vec::new(),
            uname: Vec::new(),
            gname: Vec::new(),
        };
        t.write_header(b"big", &m).unwrap();
        let out = t.w.inner;
        assert_eq!(out.len(), 3 * BLOCK);
        assert!(out[BLOCK..2 * BLOCK].starts_with(b"19 size=9663676416\n"));
        let h = &out[2 * BLOCK..];
        assert_eq!(&h[124..136], b"00000000000\0");
        // tar crate applies the pax size
        let mut ar = tar::Archive::new(&out[..]);
        let e = ar.entries().unwrap().next().unwrap().unwrap();
        assert_eq!(e.size(), size);
        assert_eq!(&*e.path_bytes(), b"big");
    }

    #[test]
    fn mtime_format() {
        assert_eq!(fmt_mtime(10, 500_000_000), "10.5");
        assert_eq!(fmt_mtime(-2, 500_000_000), "-1.5");
        assert_eq!(round_mtime(10, 500_000_000), 10);
        assert_eq!(round_mtime(11, 500_000_000), 12);
    }

    #[test]
    fn arc_prefix_join() {
        assert_eq!(join_arc("", b"./a"), b"./a");
        assert_eq!(join_arc("x", b"."), b"x");
        assert_eq!(join_arc("x", b"./a"), b"x/a");
        assert_eq!(join_arc("x/", b"d/a"), b"x/d/a");
    }
}
