//! Include/exclude rules used while copying PGDATA and tablespaces.
//!
//! Port of the original `barman.postgres_plumbing.{PGDATA_EXCLUDE_LIST,
//! EXCLUDE_LIST, get_tablespace_filters}` and `barman.fs.path_allowed` (with
//! its private `_match_path` / `_wildcard_match_path` / `_translate_to_regexp`).
//!
//! The matching semantics are reproduced exactly, quirks included:
//! - `*` matches any run of characters except `/`, `**` any run including `/`,
//!   `?` any single character (including `/`);
//! - every other character is literal: there are NO bracket classes, so the
//!   original rule `**/[0-9]*/t[0-9]*_[0-9]*` only matches a literal `[0-9]`
//!   (i.e. in practice it never matches; temporary relation files are copied,
//!   exactly like the original does);
//! - a rule starting with `/` is anchored at the walk root, otherwise it also
//!   matches as a suffix (`**/` + rule);
//! - a rule ending with `/` applies only to directories;
//! - the whole path must match (`re.match` + `\Z`).
//!
//! Paths are the relative paths produced by the original `upload_directory`:
//! the root directory is `.`, files directly under the root are `./name`,
//! anything deeper is `dir/sub/name` (no `./` prefix).

/// `PGDATA_EXCLUDE_LIST` (original order).
pub const PGDATA_EXCLUDE_LIST: &[&str] = &[
    "/pg_log/*",
    "/log/*",
    "/pg_xlog/*",
    "/pg_wal/*",
    "/global/pg_control",
];

/// `EXCLUDE_LIST` (original order).
pub const EXCLUDE_LIST: &[&str] = &[
    "pgsql_tmp*",
    "postgresql.auto.conf.tmp",
    "current_logfiles.tmp",
    "pg_internal.init",
    "postmaster.pid",
    "postmaster.opts",
    "recovery.conf",
    "standby.signal",
    "**/[0-9]*/t[0-9]*_[0-9]*",
    "pg_dynshmem/*",
    "pg_notify/*",
    "pg_replslot/*",
    "pg_serial/*",
    "pg_stat_tmp/*",
    "pg_snapshots/*",
    "pg_subtrans/*",
];

/// `PGDATA_EXCLUDE_LIST + EXCLUDE_LIST`, the base exclude list of the PGDATA copy
/// (`CloudBackupUploader._backup_data_files`). The caller appends the
/// tablespace-specific entries (`/pg_tblspc/<oid>` and in-PGDATA locations).
pub fn pgdata_excludes() -> Vec<String> {
    PGDATA_EXCLUDE_LIST
        .iter()
        .chain(EXCLUDE_LIST)
        .map(|s| s.to_string())
        .collect()
}

/// WarehousePG identity of a backup (`BackupInfo.is_whpg`): `whpg_dbid` and
/// `whpg_version` (`gp_server_version_num`, e.g. 70000).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Whpg {
    pub dbid: i64,
    pub version: i64,
}

/// `get_tablespace_filters(backup_info, server_major_version)` →
/// `(include, exclude)`.
pub fn tablespace_filters(
    server_major_version: &str,
    whpg: Option<Whpg>,
) -> (Vec<String>, Vec<String>) {
    let ex = |head: Vec<String>| -> Vec<String> {
        head.into_iter()
            .chain(EXCLUDE_LIST.iter().map(|s| s.to_string()))
            .collect()
    };
    match whpg {
        Some(w) => {
            // Python `//` floors; versions are non-negative in practice.
            let major = w.version.div_euclid(10000);
            let exclude = ex(vec!["/*".to_string(), format!("/{}/*", w.dbid)]);
            let include = vec![
                format!("/{}", w.dbid),
                format!("/{}/GPDB_{}_*", w.dbid, major),
            ];
            (include, exclude)
        }
        None => {
            let exclude = ex(vec!["/*".to_string()]);
            let include = vec![format!("/PG_{server_major_version}_*")];
            (include, exclude)
        }
    }
}

/// `barman.fs.path_allowed(exclude, include, path, is_dir)`.
///
/// Includes are checked first (a match accepts), then excludes (a match
/// rejects); otherwise the path is accepted. Empty lists behave like `None`.
/// `path` is raw bytes (Unix paths need not be UTF-8); it is matched as the
/// Python `str` the original would see (UTF-8 sequences are one character,
/// every undecodable byte is one character, as with `surrogateescape`).
pub fn path_allowed(
    exclude: &[String],
    include: Option<&[String]>,
    path: &[u8],
    is_dir: bool,
) -> bool {
    let units = to_units(path);
    if let Some(inc) = include {
        if !inc.is_empty() && match_path(inc, &units, is_dir) {
            return true;
        }
    }
    if !exclude.is_empty() && match_path(exclude, &units, is_dir) {
        return false;
    }
    true
}

/// A "character" of the path: a Unicode scalar or an undecodable byte.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unit {
    Char(char),
    Byte(u8),
}

const SLASH: Unit = Unit::Char('/');

fn to_units(b: &[u8]) -> Vec<Unit> {
    let mut v = Vec::with_capacity(b.len());
    for chunk in b.utf8_chunks() {
        v.extend(chunk.valid().chars().map(Unit::Char));
        v.extend(chunk.invalid().iter().map(|&x| Unit::Byte(x)));
    }
    v
}

fn match_path(rules: &[String], path: &[Unit], is_dir: bool) -> bool {
    for rule in rules {
        let mut rule = rule.as_str();
        // The original would raise IndexError on an empty rule; never matches here.
        if rule.is_empty() {
            continue;
        }
        if let Some(r) = rule.strip_suffix('/') {
            if !is_dir {
                continue;
            }
            rule = r;
        }
        let mut anchored = false;
        if let Some(r) = rule.strip_prefix('/') {
            rule = r;
            anchored = true;
        } else if rule.is_empty() {
            continue;
        }
        if wildcard_match(path, rule) {
            return true;
        }
        if !anchored && wildcard_match(path, &format!("**/{rule}")) {
            return true;
        }
    }
    false
}

#[derive(Clone, Copy)]
enum Tok {
    /// `**` → `.*` (with `(?s)`: anything, including `/`)
    Any,
    /// `*` → `[^/]*`
    Seg,
    /// `?` → `.` (with `(?s)`: any single character)
    One,
    Lit(char),
}

/// `_translate_to_regexp` as a token list.
fn translate(pattern: &str) -> Vec<Tok> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        if c == '*' && chars.get(i) == Some(&'*') {
            out.push(Tok::Any);
            i += 1;
        } else if c == '*' {
            out.push(Tok::Seg);
        } else if c == '?' {
            out.push(Tok::One);
        } else {
            out.push(Tok::Lit(c));
        }
    }
    out
}

/// Full match of `path` against the translated pattern (dynamic programming,
/// equivalent to the original's anchored regex).
fn wildcard_match(path: &[Unit], pattern: &str) -> bool {
    let toks = translate(pattern);
    let n = path.len();
    // reach[j] = pattern prefix consumed so far can end at path position j
    let mut reach = vec![false; n + 1];
    reach[0] = true;
    for t in &toks {
        let mut next = vec![false; n + 1];
        match t {
            Tok::Any => {
                let mut on = false;
                for j in 0..=n {
                    on |= reach[j];
                    next[j] = on;
                }
            }
            Tok::Seg => {
                let mut on = false;
                for j in 0..=n {
                    if reach[j] {
                        on = true;
                    }
                    next[j] = on;
                    if j < n && path[j] == SLASH {
                        on = false;
                    }
                }
            }
            Tok::One => {
                next[1..].copy_from_slice(&reach[..n]);
            }
            Tok::Lit(c) => {
                for j in 0..n {
                    next[j + 1] = reach[j] && path[j] == Unit::Char(*c);
                }
            }
        }
        reach = next;
    }
    reach[n]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowed(ex: &[&str], inc: Option<&[&str]>, p: &str, d: bool) -> bool {
        let ex: Vec<String> = ex.iter().map(|s| s.to_string()).collect();
        let inc: Option<Vec<String>> = inc.map(|v| v.iter().map(|s| s.to_string()).collect());
        path_allowed(&ex, inc.as_deref(), p.as_bytes(), d)
    }

    #[test]
    fn pgdata_rules() {
        let ex: Vec<&str> = PGDATA_EXCLUDE_LIST
            .iter()
            .chain(EXCLUDE_LIST)
            .copied()
            .collect();
        assert!(allowed(&ex, None, ".", true));
        assert!(allowed(&ex, None, "pg_wal", true));
        assert!(!allowed(
            &ex,
            None,
            "pg_wal/000000010000000000000001",
            false
        ));
        assert!(!allowed(&ex, None, "pg_wal/archive_status", true));
        assert!(!allowed(&ex, None, "./postmaster.pid", false));
        assert!(allowed(&ex, None, "./postmaster.pidx", false));
        assert!(!allowed(&ex, None, "global/pg_control", false));
        assert!(!allowed(&ex, None, "base/pgsql_tmp", true));
        assert!(!allowed(&ex, None, "base/1/pg_internal.init", false));
        assert!(allowed(&ex, None, "pg_replslot", true));
        assert!(!allowed(&ex, None, "pg_replslot/a", true));
        assert!(!allowed(&ex, None, "sub/pg_replslot/a", true));
        // literal brackets: temp relation files are NOT excluded by the original
        assert!(allowed(&ex, None, "base/1/t1_123", false));
        assert!(!allowed(&ex, None, "x/[0-9]/t[0-9]_[0-9]", false));
    }

    #[test]
    fn tablespace_rules() {
        let (inc, ex) = tablespace_filters("16", None);
        let inc: Vec<&str> = inc.iter().map(|s| s.as_str()).collect();
        let ex: Vec<&str> = ex.iter().map(|s| s.as_str()).collect();
        // the root itself matches `/*`: no "./" entry, but its contents are walked
        assert!(!allowed(&ex, Some(&inc), ".", true));
        assert!(allowed(&ex, Some(&inc), "PG_16_202307071", true));
        assert!(!allowed(&ex, Some(&inc), "PG_15_202209061", true));
        // `/*` is `[^/]*`: root-level files (`./x`) are NOT excluded (original quirk)
        assert!(allowed(&ex, Some(&inc), "./stray", false));
        let (inc, ex) = tablespace_filters(
            "7",
            Some(Whpg {
                dbid: 3,
                version: 70100,
            }),
        );
        assert_eq!(inc, vec!["/3", "/3/GPDB_7_*"]);
        assert_eq!(&ex[..2], &["/*".to_string(), "/3/*".to_string()]);
    }

    #[test]
    fn wildcard_semantics() {
        let u = |s: &str| to_units(s.as_bytes());
        assert!(wildcard_match(&u("a/b/c"), "a/**"));
        assert!(!wildcard_match(&u("a/b/c"), "a/*"));
        assert!(wildcard_match(&u("a/b"), "a?b"));
        assert!(wildcard_match(&u("ab"), "a*b"));
        assert!(wildcard_match(&u("é"), "?"));
        assert!(!wildcard_match(&u("ab"), "a"));
    }
}
