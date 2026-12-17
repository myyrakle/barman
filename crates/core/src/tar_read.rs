//! Tar extraction for restore.
//!
//! Replaces the original `CloudInterface._extract_tar_with_subprocess`, which
//! pipes the (decompressed) stream into `tar --extract --file - --directory dst`.
//! Reads ustar/GNU/PAX archives as written by Python `tarfile` (PAX format,
//! including `hdrcharset=BINARY`, long names and non-ASCII paths) and by
//! [`crate::tar_write::TarStream`].
//!
//! Like GNU tar: existing non-directories are replaced, existing directories
//! are kept, missing parents are created, directory metadata is applied after
//! all entries (deepest first), and when running as root ownership is restored
//! (by user/group name when it exists locally, else numeric id). Mode
//! (`& 0o7777`) and mtime (PAX sub-second value when present) are always
//! restored exactly (no umask), symlinks get their mtime too.
//!
//! Security: absolute names, `..` components, and any write (or hard-link
//! source) that would resolve outside `dst` through a symlink are rejected
//! with an error; nothing is written for the offending entry. Device files
//! are rejected (GNU tar running as non-root fails on them too).

use std::ffi::{CString, OsStr};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use tar::EntryType;

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Split a member name into normal components; reject absolute names and `..`.
fn sanitize(raw: &[u8]) -> io::Result<Vec<Vec<u8>>> {
    if raw.first() == Some(&b'/') {
        return Err(invalid(format!(
            "refusing to extract absolute path {}",
            String::from_utf8_lossy(raw)
        )));
    }
    let mut out = Vec::new();
    for c in raw.split(|&b| b == b'/') {
        match c {
            b"" | b"." => {}
            b".." => {
                return Err(invalid(format!(
                    "refusing to extract path with '..': {}",
                    String::from_utf8_lossy(raw)
                )))
            }
            _ => out.push(c.to_vec()),
        }
    }
    Ok(out)
}

fn join(root: &Path, comps: &[Vec<u8>]) -> PathBuf {
    let mut p = root.to_path_buf();
    for c in comps {
        p.push(OsStr::from_bytes(c));
    }
    p
}

/// Make sure every directory in `comps` exists below `root` and resolves
/// inside it (symlinks pointing inside `root` are allowed, like GNU tar).
fn prepare_dirs(root: &Path, comps: &[Vec<u8>]) -> io::Result<PathBuf> {
    let mut cur = root.to_path_buf();
    for c in comps {
        cur.push(OsStr::from_bytes(c));
        match fs::symlink_metadata(&cur) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => match fs::create_dir(&cur) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            },
            Err(e) => return Err(e),
            Ok(m) if m.is_dir() => {}
            Ok(m) if m.file_type().is_symlink() => check_inside(root, &cur, true)?,
            Ok(_) => {
                return Err(invalid(format!(
                    "{} exists and is not a directory",
                    cur.display()
                )))
            }
        }
    }
    Ok(cur)
}

/// `p` (following symlinks) must exist inside `root` (and be a dir if `dir`).
fn check_inside(root: &Path, p: &Path, dir: bool) -> io::Result<()> {
    let c = fs::canonicalize(p)?;
    if !c.starts_with(root) {
        return Err(invalid(format!(
            "refusing to write outside the destination through {}",
            p.display()
        )));
    }
    if dir && !c.is_dir() {
        return Err(invalid(format!("{} is not a directory", p.display())));
    }
    Ok(())
}

/// Remove whatever non-directory sits at `p` (GNU tar `--unlink-first`-like
/// behavior for files); an existing directory is an error.
fn clear_slot(p: &Path) -> io::Result<()> {
    match fs::symlink_metadata(p) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(m) if m.is_dir() => Err(invalid(format!(
            "{} exists and is a directory",
            p.display()
        ))),
        Ok(_) => fs::remove_file(p),
    }
}

struct Owner {
    uid: u32,
    gid: u32,
}

struct Times {
    sec: i64,
    nsec: u32,
}

fn parse_pax_time(v: &[u8]) -> Option<Times> {
    let s = std::str::from_utf8(v).ok()?;
    let (neg, s) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s),
    };
    let (w, f) = s.split_once('.').unwrap_or((s, ""));
    let whole: i64 = w.parse().ok()?;
    let mut frac = String::from(f);
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    frac.truncate(9);
    while frac.len() < 9 {
        frac.push('0');
    }
    let nsec: u32 = frac.parse().ok()?;
    if !neg {
        Some(Times { sec: whole, nsec })
    } else if nsec == 0 {
        Some(Times {
            sec: -whole,
            nsec: 0,
        })
    } else {
        Some(Times {
            sec: -whole - 1,
            nsec: 1_000_000_000 - nsec,
        })
    }
}

fn set_times(p: &Path, t: &Times) -> io::Result<()> {
    let c = CString::new(p.as_os_str().as_bytes()).map_err(|e| invalid(e.to_string()))?;
    let ts = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: t.sec as libc::time_t,
            tv_nsec: t.nsec as _,
        },
    ];
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            c.as_ptr(),
            ts.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn lookup_uid(name: &[u8]) -> Option<u32> {
    if name.is_empty() {
        return None;
    }
    let c = CString::new(name).ok()?;
    let mut buf = vec![0 as libc::c_char; 16 * 1024];
    let mut pw: libc::passwd = unsafe { std::mem::zeroed() };
    let mut res: *mut libc::passwd = std::ptr::null_mut();
    let rc =
        unsafe { libc::getpwnam_r(c.as_ptr(), &mut pw, buf.as_mut_ptr(), buf.len(), &mut res) };
    (rc == 0 && !res.is_null()).then_some(pw.pw_uid)
}

fn lookup_gid(name: &[u8]) -> Option<u32> {
    if name.is_empty() {
        return None;
    }
    let c = CString::new(name).ok()?;
    let mut buf = vec![0 as libc::c_char; 16 * 1024];
    let mut gr: libc::group = unsafe { std::mem::zeroed() };
    let mut res: *mut libc::group = std::ptr::null_mut();
    let rc =
        unsafe { libc::getgrnam_r(c.as_ptr(), &mut gr, buf.as_mut_ptr(), buf.len(), &mut res) };
    (rc == 0 && !res.is_null()).then_some(gr.gr_gid)
}

struct DirMeta {
    path: PathBuf,
    mode: u32,
    times: Times,
    owner: Option<Owner>,
}

fn apply_owner(p: &Path, o: &Option<Owner>) -> io::Result<()> {
    if let Some(o) = o {
        std::os::unix::fs::lchown(p, Some(o.uid), Some(o.gid))?;
    }
    Ok(())
}

/// Extract the tar stream `r` into `dst` (created if missing).
pub fn extract<R: Read>(r: R, dst: &Path) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    let root = fs::canonicalize(dst)?;
    let as_root = unsafe { libc::geteuid() } == 0;
    let mut dirs: Vec<DirMeta> = Vec::new();
    let mut ar = tar::Archive::new(r);
    for entry in ar.entries()? {
        let mut e = entry?;
        let et = e.header().entry_type();
        if et.is_pax_global_extensions() {
            continue;
        }
        let raw = e.path_bytes().into_owned();
        let comps = sanitize(&raw)?;
        let ctx = |err: io::Error| {
            io::Error::new(
                err.kind(),
                format!("{}: {err}", String::from_utf8_lossy(&raw)),
            )
        };

        // metadata
        let h = e.header();
        let mode = h.mode().map_err(ctx)? & 0o7777;
        let mut times = Times {
            sec: h.mtime().map_err(ctx)? as i64,
            nsec: 0,
        };
        let mut uid = h.uid().map_err(ctx)? as u32;
        let mut gid = h.gid().map_err(ctx)? as u32;
        let mut uname = h.username_bytes().map(|b| b.to_vec()).unwrap_or_default();
        let mut gname = h.groupname_bytes().map(|b| b.to_vec()).unwrap_or_default();
        if let Some(pax) = e.pax_extensions().map_err(ctx)? {
            for ext in pax {
                let ext = ext.map_err(ctx)?;
                match ext.key_bytes() {
                    b"mtime" => {
                        if let Some(t) = parse_pax_time(ext.value_bytes()) {
                            times = t;
                        }
                    }
                    b"uname" => uname = ext.value_bytes().to_vec(),
                    b"gname" => gname = ext.value_bytes().to_vec(),
                    b"uid" => {
                        if let Some(v) = std::str::from_utf8(ext.value_bytes())
                            .ok()
                            .and_then(|s| s.parse().ok())
                        {
                            uid = v
                        }
                    }
                    b"gid" => {
                        if let Some(v) = std::str::from_utf8(ext.value_bytes())
                            .ok()
                            .and_then(|s| s.parse().ok())
                        {
                            gid = v
                        }
                    }
                    _ => {}
                }
            }
        }
        let owner = as_root.then(|| Owner {
            uid: lookup_uid(&uname).unwrap_or(uid),
            gid: lookup_gid(&gname).unwrap_or(gid),
        });

        if comps.is_empty() {
            // "./": the destination directory itself
            if et.is_dir() {
                dirs.push(DirMeta {
                    path: root.clone(),
                    mode,
                    times,
                    owner,
                });
                continue;
            }
            return Err(invalid(format!(
                "refusing to extract non-directory entry {}",
                String::from_utf8_lossy(&raw)
            )));
        }
        let parent = prepare_dirs(&root, &comps[..comps.len() - 1]).map_err(ctx)?;
        let target = parent.join(OsStr::from_bytes(comps.last().unwrap()));

        match et {
            EntryType::Directory => {
                match fs::symlink_metadata(&target) {
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        fs::create_dir(&target).map_err(ctx)?
                    }
                    Err(err) => return Err(ctx(err)),
                    Ok(m) if m.is_dir() => {}
                    Ok(m) if m.file_type().is_symlink() => {
                        check_inside(&root, &target, true).map_err(ctx)?
                    }
                    Ok(_) => return Err(ctx(invalid("exists and is not a directory".into()))),
                }
                // Record the canonical path: every component is then a real
                // directory, and extract never removes a real directory, so a
                // later entry cannot swap a symlink in under this path.
                let canon = fs::canonicalize(&target).map_err(ctx)?;
                if !canon.starts_with(&root) {
                    return Err(ctx(invalid(
                        "directory resolves outside the destination".into(),
                    )));
                }
                dirs.push(DirMeta {
                    path: canon,
                    mode,
                    times,
                    owner,
                });
            }
            EntryType::Regular | EntryType::Continuous | EntryType::GNUSparse => {
                clear_slot(&target).map_err(ctx)?;
                let mut f: File = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .custom_flags(libc::O_NOFOLLOW)
                    .open(&target)
                    .map_err(ctx)?;
                io::copy(&mut e, &mut f).map_err(ctx)?;
                if let Some(o) = &owner {
                    std::os::unix::fs::fchown(&f, Some(o.uid), Some(o.gid)).map_err(ctx)?;
                }
                f.set_permissions(fs::Permissions::from_mode(mode))
                    .map_err(ctx)?;
                f.sync_all().ok();
                drop(f);
                set_times(&target, &times).map_err(ctx)?;
            }
            EntryType::Symlink => {
                let link = e
                    .link_name_bytes()
                    .ok_or_else(|| ctx(invalid("symlink without target".into())))?
                    .into_owned();
                clear_slot(&target).map_err(ctx)?;
                std::os::unix::fs::symlink(OsStr::from_bytes(&link), &target).map_err(ctx)?;
                apply_owner(&target, &owner).map_err(ctx)?;
                set_times(&target, &times).map_err(ctx)?;
            }
            EntryType::Link => {
                let link = e
                    .link_name_bytes()
                    .ok_or_else(|| ctx(invalid("hard link without target".into())))?
                    .into_owned();
                let lcomps = sanitize(&link).map_err(ctx)?;
                if lcomps.is_empty() {
                    return Err(ctx(invalid("hard link to the destination root".into())));
                }
                let src = join(&root, &lcomps);
                // the source must already exist and resolve inside root
                check_inside(&root, &src, false).map_err(ctx)?;
                if let Some(sp) = src.parent() {
                    check_inside(&root, sp, true).map_err(ctx)?;
                }
                clear_slot(&target).map_err(ctx)?;
                fs::hard_link(&src, &target).map_err(ctx)?;
            }
            EntryType::Fifo => {
                clear_slot(&target).map_err(ctx)?;
                let c = CString::new(target.as_os_str().as_bytes())
                    .map_err(|err| ctx(invalid(err.to_string())))?;
                if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
                    return Err(ctx(io::Error::last_os_error()));
                }
                apply_owner(&target, &owner).map_err(ctx)?;
                fs::set_permissions(&target, fs::Permissions::from_mode(mode)).map_err(ctx)?;
                set_times(&target, &times).map_err(ctx)?;
            }
            other => {
                return Err(ctx(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("unsupported tar entry type {:?}", other.as_byte() as char),
                )))
            }
        }
    }
    // Directory metadata last, deepest first (contents changed their mtime and
    // a read-only mode would have blocked writing into them).
    // A directory listed twice keeps the metadata of its LAST entry (as GNU tar).
    let mut seen = std::collections::HashSet::new();
    for d in dirs.iter().rev() {
        if !seen.insert(d.path.clone()) {
            continue;
        }
        apply_dir_meta(d)
            .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", d.path.display())))?;
    }
    Ok(())
}

/// Apply owner, mode and mtime to a directory through an fd opened with
/// `O_NOFOLLOW | O_DIRECTORY`, so a symlink at the final component is never
/// followed (fails with ELOOP/ENOTDIR instead).
fn apply_dir_meta(d: &DirMeta) -> io::Result<()> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(&d.path)?;
    if let Some(o) = &d.owner {
        std::os::unix::fs::fchown(&f, Some(o.uid), Some(o.gid))?;
    }
    f.set_permissions(fs::Permissions::from_mode(d.mode))?;
    let ts = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: d.times.sec as libc::time_t,
            tv_nsec: d.times.nsec as _,
        },
    ];
    if unsafe { libc::futimens(std::os::unix::io::AsRawFd::as_raw_fd(&f), ts.as_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_rules() {
        assert_eq!(
            sanitize(b"./a//b/").unwrap(),
            vec![b"a".to_vec(), b"b".to_vec()]
        );
        assert!(sanitize(b"./").unwrap().is_empty());
        assert!(sanitize(b"/etc/passwd").is_err());
        assert!(sanitize(b"a/../../b").is_err());
    }

    #[test]
    fn pax_time() {
        let t = parse_pax_time(b"1734445445.25").unwrap();
        assert_eq!((t.sec, t.nsec), (1734445445, 250_000_000));
        let t = parse_pax_time(b"-1.5").unwrap();
        assert_eq!((t.sec, t.nsec), (-2, 500_000_000));
        let t = parse_pax_time(b"7").unwrap();
        assert_eq!((t.sec, t.nsec), (7, 0));
    }
}
