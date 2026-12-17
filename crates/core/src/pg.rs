//! PostgreSQL access for `barman-cloud-backup` (port of the parts of
//! `barman/postgres.py::PostgreSQLConnection` it uses).
//!
//! Every SQL statement is the original's text. Queries go through the simple
//! query protocol so every value comes back as the server's text output, like
//! psycopg2's string conversion of `pg_lsn`, `timestamptz` and `numeric`; the
//! two parameterised calls (`pg_backup_start`, `pg_create_restore_point`) get
//! their arguments inlined as SQL literals exactly as psycopg2's client-side
//! interpolation does.

use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio_postgres::config::Host;
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

use crate::backup_info::Tablespace;
use crate::log;

/// `PostgreSQL.MINIMAL_VERSION`.
pub const MINIMAL_VERSION: i64 = 90600;

#[derive(Debug, Clone, thiserror::Error)]
#[error("{0}")]
pub struct PgError(pub String);

pub type Result<T> = std::result::Result<T, PgError>;

fn pg_err(e: tokio_postgres::Error) -> PgError {
    if let Some(db) = e.as_db_error() {
        return PgError(db.message().to_string());
    }
    let mut s = e.to_string();
    let mut src = std::error::Error::source(&e);
    while let Some(x) = src {
        let m = x.to_string();
        if !s.contains(&m) {
            s.push_str(": ");
            s.push_str(&m);
        }
        src = x.source();
    }
    PgError(s)
}

/// `quote_conninfo` (`clients/cloud_backup.py`).
pub fn quote_conninfo(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    if !value.chars().any(char::is_whitespace) {
        return value.to_string();
    }
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// `build_conninfo` (`clients/cloud_backup.py`).
pub fn build_conninfo(host: Option<&str>, port: Option<&str>, user: Option<&str>, dbname: Option<&str>) -> String {
    if let Some(d) = dbname {
        if d.is_empty() || d.contains('=') {
            return d.to_string();
        }
    }
    let mut parts = Vec::new();
    for (k, v) in [("host", host), ("port", port), ("user", user), ("dbname", dbname)] {
        if let Some(v) = v.filter(|v| !v.is_empty()) {
            parts.push(format!("{k}={}", quote_conninfo(v)));
        }
    }
    parts.join(" ")
}

/// `PostgreSQL.parse_dsn`: `dict(x.split("=", 1) for x in dsn.split())`.
/// `None` when a token has no `=` (the original raises `ConninfoException`).
pub fn parse_dsn(dsn: &str) -> Option<Vec<(String, String)>> {
    dsn.split_whitespace().map(|t| t.split_once('=').map(|(k, v)| (k.to_string(), v.to_string()))).collect()
}

/// psycopg2 literal of a `str` argument.
fn quote_literal(s: &str) -> String {
    if s.contains('\\') {
        format!("E'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
    } else {
        format!("'{}'", s.replace('\'', "''"))
    }
}

fn py_bool(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
    }
}

/// `postgres_plumbing.function_name_map`.
#[derive(Debug, Clone)]
struct NameMap {
    pg_backup_start: &'static str,
    pg_backup_stop: &'static str,
    pg_switch_wal: &'static str,
    pg_walfile_name: &'static str,
    pg_walfile_name_offset: &'static str,
    pg_current_wal_insert_lsn: &'static str,
}

fn name_map(server_version: i64) -> NameMap {
    let mut m = NameMap {
        pg_backup_start: "pg_backup_start",
        pg_backup_stop: "pg_backup_stop",
        pg_switch_wal: "pg_switch_wal",
        pg_walfile_name: "pg_walfile_name",
        pg_walfile_name_offset: "pg_walfile_name_offset",
        pg_current_wal_insert_lsn: "pg_current_wal_insert_lsn",
    };
    if server_version < 150000 {
        m.pg_backup_start = "pg_start_backup";
        m.pg_backup_stop = "pg_stop_backup";
    }
    if server_version < 100000 {
        m.pg_switch_wal = "pg_switch_xlog";
        m.pg_walfile_name = "pg_xlogfile_name";
        m.pg_walfile_name_offset = "pg_xlogfile_name_offset";
        m.pg_current_wal_insert_lsn = "pg_current_xlog_insert_location";
    }
    m
}

/// Default unix socket directory: the Debian libpq default when its socket
/// exists, otherwise upstream's `/tmp`.
fn default_socket_dir(port: u16) -> &'static str {
    let deb = "/var/run/postgresql";
    if Path::new(deb).join(format!(".s.PGSQL.{port}")).exists() {
        deb
    } else {
        "/tmp"
    }
}

fn os_user() -> Option<String> {
    // SAFETY: getpwuid returns a pointer to static storage or NULL.
    unsafe {
        let pw = libc::getpwuid(libc::geteuid());
        if pw.is_null() {
            return None;
        }
        let name = std::ffi::CStr::from_ptr((*pw).pw_name);
        Some(name.to_string_lossy().into_owned())
    }
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

/// One `.pgpass` field matches (`*` or the escaped literal).
fn pgpass_field_matches(pattern: &str, value: &str) -> bool {
    pattern == "*" || pattern == value
}

/// Splits a `.pgpass` line on unescaped `:` and unescapes `\:` / `\\`.
fn pgpass_fields(line: &str) -> Vec<String> {
    let mut out = vec![String::new()];
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(n) = chars.next() {
                    out.last_mut().unwrap().push(n);
                }
            }
            ':' if out.len() < 5 => out.push(String::new()),
            c => out.last_mut().unwrap().push(c),
        }
    }
    out
}

/// libpq password file lookup (`PGPASSFILE` or `~/.pgpass`).
fn pgpass_lookup(host: &str, port: u16, db: &str, user: &str) -> Option<String> {
    let path = env("PGPASSFILE").or_else(|| env("HOME").map(|h| format!("{h}/.pgpass")))?;
    let text = std::fs::read_to_string(path).ok()?;
    // libpq matches the default unix socket directory as "localhost".
    let host = if host.starts_with('/') { "localhost" } else { host };
    let port = port.to_string();
    for line in text.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        let f = pgpass_fields(line);
        if f.len() == 5
            && pgpass_field_matches(&f[0], host)
            && pgpass_field_matches(&f[1], &port)
            && pgpass_field_matches(&f[2], db)
            && pgpass_field_matches(&f[3], user)
        {
            return Some(f[4].clone());
        }
    }
    None
}

/// Parses `conninfo` and fills what it leaves unset from the libpq
/// environment variables and defaults, like libpq does.
pub fn resolve_config(conninfo: &str) -> Result<Config> {
    let mut cfg = if conninfo.trim().is_empty() {
        Config::new()
    } else {
        Config::from_str(conninfo).map_err(|e| PgError(format!("invalid connection string: {e}")))?
    };
    if cfg.get_ports().is_empty() {
        if let Some(p) = env("PGPORT") {
            for p in p.split(',') {
                let n: u16 = p.trim().parse().map_err(|_| PgError(format!("invalid port number: \"{p}\"")))?;
                cfg.port(n);
            }
        }
    }
    let port = cfg.get_ports().first().copied().unwrap_or(5432);
    if cfg.get_hosts().is_empty() && cfg.get_hostaddrs().is_empty() {
        match env("PGHOST") {
            Some(h) => {
                for h in h.split(',') {
                    cfg.host(h.trim());
                }
            }
            None => {
                cfg.host_path(default_socket_dir(port));
            }
        }
    }
    if cfg.get_user().is_none() {
        let u = env("PGUSER").or_else(os_user).ok_or_else(|| PgError("could not determine the user name".into()))?;
        cfg.user(u);
    }
    if cfg.get_dbname().is_none() {
        let d = env("PGDATABASE").unwrap_or_else(|| cfg.get_user().unwrap_or_default().to_string());
        cfg.dbname(d);
    }
    if cfg.get_application_name().is_none() {
        if let Some(a) = env("PGAPPNAME") {
            cfg.application_name(a);
        }
    }
    if cfg.get_options().is_none() {
        if let Some(o) = env("PGOPTIONS") {
            cfg.options(o);
        }
    }
    if cfg.get_connect_timeout().is_none() {
        if let Some(t) = env("PGCONNECT_TIMEOUT").and_then(|t| t.parse::<u64>().ok()).filter(|t| *t > 0) {
            cfg.connect_timeout(std::time::Duration::from_secs(t.max(2)));
        }
    }
    if cfg.get_password().is_none() {
        let pw = env("PGPASSWORD").or_else(|| {
            let host = match cfg.get_hosts().first() {
                Some(Host::Tcp(h)) => h.clone(),
                Some(Host::Unix(p)) => p.to_string_lossy().into_owned(),
                None => "localhost".into(),
            };
            pgpass_lookup(&host, port, cfg.get_dbname().unwrap_or_default(), cfg.get_user().unwrap_or_default())
        });
        if let Some(pw) = pw {
            cfg.password(pw);
        }
    }
    Ok(cfg)
}

/// Result of `start_concurrent_backup`.
#[derive(Debug, Clone)]
pub struct StartInfo {
    pub location: String,
    pub timeline: Option<i64>,
    pub timestamp: String,
}

/// Result of `stop_concurrent_backup`.
#[derive(Debug, Clone)]
pub struct StopInfo {
    pub location: String,
    pub timeline: Option<i64>,
    pub backup_label: String,
    pub timestamp: String,
}

/// `get_configuration_files`: `(name, path)` of config/hba/ident files and the
/// included files.
#[derive(Debug, Clone, Default)]
pub struct ConfigFiles {
    pub files: Vec<(String, String)>,
    pub included_files: Vec<String>,
}

type Row = Vec<Option<String>>;

/// A `PostgreSQLConnection` (autocommit, one session).
pub struct PgConn {
    client: Arc<Client>,
    task: JoinHandle<()>,
    /// `conn.server_version` (`server_version_num`).
    pub server_version: i64,
    user: Option<String>,
    names: NameMap,
}

impl Drop for PgConn {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl PgConn {
    /// `PostgreSQLConnection(conninfo, application_name=...).connect()`.
    pub async fn connect(conninfo: &str, application_name: &str) -> Result<PgConn> {
        let cfg = resolve_config(conninfo)?;
        let (client, conn) = cfg.connect(NoTls).await.map_err(pg_err)?;
        let task = tokio::spawn(async move {
            if let Err(e) = conn.await {
                log::debug(&format!("PostgreSQL connection closed: {e}"));
            }
        });
        let mut pg = PgConn {
            client: Arc::new(client),
            task,
            server_version: 0,
            user: cfg.get_user().map(str::to_string),
            names: name_map(0),
        };
        // psycopg2 learns the version from the startup ParameterStatus.
        let v = pg.one("SHOW server_version_num").await?;
        pg.server_version = v
            .and_then(|r| r.into_iter().next().flatten())
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(|| PgError("cannot determine the server version".into()))?;
        pg.names = name_map(pg.server_version);
        let has_app = parse_dsn(conninfo).is_some_and(|p| p.iter().any(|(k, _)| k == "application_name"));
        if !has_app {
            // Do not use parameter substitution with SET
            pg.exec(&format!("SET application_name TO {application_name}")).await?;
        }
        Ok(pg)
    }

    async fn rows(&self, sql: &str) -> Result<Vec<Row>> {
        let msgs = self.client.simple_query(sql).await.map_err(pg_err)?;
        Ok(msgs
            .into_iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect()),
                _ => None,
            })
            .collect())
    }

    async fn one(&self, sql: &str) -> Result<Option<Row>> {
        Ok(self.rows(sql).await?.into_iter().next())
    }

    async fn scalar(&self, sql: &str) -> Result<Option<String>> {
        Ok(self.one(sql).await?.and_then(|r| r.into_iter().next().flatten()))
    }

    async fn exec(&self, sql: &str) -> Result<()> {
        self.client.simple_query(sql).await.map_err(pg_err).map(drop)
    }

    fn ok_or_debug<T>(what: &str, r: Result<T>) -> Option<T> {
        match r {
            Ok(v) => Some(v),
            Err(e) => {
                log::debug(&format!("{what}: {}", e.0.trim()));
                None
            }
        }
    }

    /// `is_minimal_postgres_version`.
    pub fn is_minimal_postgres_version(&self) -> bool {
        self.server_version >= MINIMAL_VERSION
    }

    /// `PostgreSQL.int_version_to_string_version(MINIMAL_VERSION)`.
    pub fn minimal_txt_version(&self) -> String {
        int_version_to_string_version(MINIMAL_VERSION)
    }

    /// `PostgreSQLConnection.server_txt_version`.
    pub async fn server_txt_version(&self) -> Option<String> {
        let v = Self::ok_or_debug("Error retrieving PostgreSQL version", self.scalar("SELECT version()").await)??;
        let mut it = v.split_whitespace();
        let platform = it.next()?;
        let version = it.next()?;
        if platform == "EnterpriseDB" {
            let parts: Vec<&str> = version.split('.').collect();
            Some(parts[..parts.len().saturating_sub(1)].join("."))
        } else {
            Some(version.to_string())
        }
    }

    /// `server_major_version` (`simplify_version(server_txt_version)`).
    pub async fn server_major_version(&self) -> Option<String> {
        self.server_txt_version().await.map(|v| simplify_version(&v))
    }

    /// `get_setting`: `SHOW "name"`, `None` on error.
    pub async fn get_setting(&self, name: &str) -> Option<String> {
        let q = format!("SHOW \"{}\"", name.replace('"', "\"\""));
        Self::ok_or_debug(
            &format!("Error retrieving PostgreSQL setting '{}'", name.replace('"', "\"\"")),
            self.scalar(&q).await,
        )
        .flatten()
    }

    /// `xlog_segment_size` (errors propagate, like the original).
    pub async fn xlog_segment_size(&self) -> Result<u64> {
        let parse = |v: Option<String>| -> Result<u64> {
            v.and_then(|s| s.trim().parse::<u64>().ok())
                .ok_or_else(|| PgError("Error retrieving current xlog segment size".into()))
        };
        let mut size = parse(self.scalar("SELECT setting FROM pg_settings WHERE name='wal_segment_size'").await?)?;
        if self.server_version < 110000 {
            size *= parse(self.scalar("SELECT setting FROM pg_settings WHERE name='wal_block_size'").await?)?;
        }
        Ok(size)
    }

    /// `get_configuration_files` (empty on error).
    pub async fn get_configuration_files(&self) -> ConfigFiles {
        let r: Result<ConfigFiles> = async {
            let mut cf = ConfigFiles::default();
            for row in self
                .rows("SELECT name, setting FROM pg_settings WHERE name IN ('config_file', 'hba_file', 'ident_file')")
                .await?
            {
                if let (Some(Some(n)), Some(Some(p))) = (row.first(), row.get(1)) {
                    cf.files.push((n.clone(), p.clone()));
                }
            }
            for row in self
                .rows(
                    "SELECT DISTINCT sourcefile AS included_file FROM pg_settings WHERE sourcefile IS NOT NULL \
                     AND sourcefile NOT IN (SELECT setting FROM pg_settings WHERE name = 'config_file') ORDER BY 1",
                )
                .await?
            {
                if let Some(Some(f)) = row.into_iter().next() {
                    cf.included_files.push(f);
                }
            }
            Ok(cf)
        }
        .await;
        Self::ok_or_debug("Error retrieving PostgreSQL configuration files location", r).unwrap_or_default()
    }

    /// `get_tablespaces` (`None` on error).
    pub async fn get_tablespaces(&self) -> Option<Vec<Tablespace>> {
        let r = self
            .rows(
                "SELECT spcname, oid, pg_tablespace_location(oid) AS spclocation FROM pg_tablespace \
                 WHERE pg_tablespace_location(oid) != ''",
            )
            .await
            .and_then(|rows| {
                rows.into_iter()
                    .map(|r| {
                        let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
                        let oid =
                            get(1).parse::<i64>().map_err(|_| PgError(format!("invalid tablespace oid {}", get(1))))?;
                        Ok(Tablespace { name: get(0), oid, location: get(2) })
                    })
                    .collect::<Result<Vec<_>>>()
            });
        Self::ok_or_debug("Error retrieving PostgreSQL tablespaces", r)
    }

    /// `is_superuser`.
    async fn is_superuser(&self) -> Option<bool> {
        Self::ok_or_debug(
            "Error calling is_superuser() function",
            self.scalar("SELECT usesuper FROM pg_user WHERE usename = CURRENT_USER").await,
        )
        .flatten()
        .map(|v| v == "t")
    }

    /// `has_backup_privileges`.
    pub async fn has_backup_privileges(&self) -> Option<bool> {
        if self.server_version < 100000 {
            return self.is_superuser().await;
        }
        let n = &self.names;
        let (start_args, stop_args, mut stop_check) = if self.server_version < 150000 {
            (
                "text,bool,bool",
                "bool,bool",
                format!("has_function_privilege(CURRENT_USER, '{}()', 'EXECUTE') OR ", n.pg_backup_stop),
            )
        } else {
            ("text,bool", "bool", String::new())
        };
        let start_check =
            format!("has_function_privilege(CURRENT_USER, '{}({start_args})', 'EXECUTE')", n.pg_backup_start);
        stop_check
            .push_str(&format!("has_function_privilege(CURRENT_USER, '{}({stop_args})', 'EXECUTE')", n.pg_backup_stop));
        let q = format!(
            "
        SELECT
          usesuper
          OR
          (
            (
              pg_has_role(CURRENT_USER, 'pg_monitor', 'USAGE')
              OR
              (
                pg_has_role(CURRENT_USER, 'pg_read_all_settings', 'USAGE')
                AND pg_has_role(CURRENT_USER, 'pg_read_all_stats', 'USAGE')
              )
            )
            AND
            (
                {start_check}
            )
            AND
            (
                {stop_check}
            )
            AND has_function_privilege(
              CURRENT_USER, 'pg_switch_wal()', 'EXECUTE')
            AND has_function_privilege(
              CURRENT_USER, 'pg_create_restore_point(text)', 'EXECUTE')
          )
        FROM
          pg_user
        WHERE
          usename = CURRENT_USER
        "
        );
        Self::ok_or_debug("Error checking privileges for functions needed for backups", self.scalar(&q).await)
            .flatten()
            .map(|v| v == "t")
    }

    /// `current_size` (the server reports `numeric`; kept as its text).
    pub async fn current_size(&self) -> Option<String> {
        if self.has_backup_privileges().await != Some(true) {
            return None;
        }
        Self::ok_or_debug(
            "Error retrieving PostgreSQL total size",
            self.scalar("SELECT sum(pg_tablespace_size(oid)) FROM pg_tablespace").await,
        )
        .flatten()
    }

    /// `get_systemid`.
    pub async fn get_systemid(&self) -> Option<String> {
        Self::ok_or_debug(
            "Error retrieving PostgreSQL system Id",
            self.scalar("SELECT system_identifier::text FROM pg_control_system()").await,
        )
        .flatten()
    }

    /// `is_in_recovery` (`None` on error).
    pub async fn is_in_recovery(&self) -> Option<bool> {
        Self::ok_or_debug("Error calling pg_is_in_recovery() function", self.scalar("SELECT pg_is_in_recovery()").await)
            .flatten()
            .map(|v| v == "t")
    }

    /// `start_concurrent_backup(label)`.
    pub async fn start_concurrent_backup(&self, label: &str, immediate_checkpoint: bool) -> Result<StartInfo> {
        let n = &self.names;
        let r: Result<StartInfo> = async {
            let args = if self.server_version >= 150000 {
                format!("{}, {}", quote_literal(label), py_bool(immediate_checkpoint))
            } else {
                format!("{}, {}, FALSE", quote_literal(label), py_bool(immediate_checkpoint))
            };
            if self.server_version >= 140000 {
                self.exec("SET idle_session_timeout TO 0").await?;
            }
            let row = self
                .one(&format!(
                    "SELECT location, (SELECT timeline_id FROM pg_control_checkpoint()) AS timeline, \
                     now() AS timestamp FROM {}({args}) AS location",
                    n.pg_backup_start
                ))
                .await?
                .ok_or_else(|| PgError("no row returned".into()))?;
            let get = |i: usize| row.get(i).cloned().flatten();
            Ok(StartInfo {
                location: get(0).ok_or_else(|| PgError("no start location".into()))?,
                timeline: get(1).and_then(|t| t.parse().ok()),
                timestamp: get(2).ok_or_else(|| PgError("no start timestamp".into()))?,
            })
        }
        .await;
        r.map_err(|e| {
            let msg = format!("{} command: {}", n.pg_backup_start, e.0.trim());
            log::debug(&msg);
            PgError(msg)
        })
    }

    /// `stop_concurrent_backup()`.
    pub async fn stop_concurrent_backup(&self) -> Result<StopInfo> {
        let n = &self.names;
        let r: Result<StopInfo> = async {
            let args = if self.server_version >= 150000 { "" } else { "FALSE" };
            if self.server_version >= 140000 {
                self.exec("RESET idle_session_timeout").await?;
            }
            let row = self
                .one(&format!(
                    "SELECT end_row.lsn AS location, (SELECT CASE WHEN pg_is_in_recovery() \
                     THEN min_recovery_end_timeline ELSE timeline_id END \
                     FROM pg_control_checkpoint(), pg_control_recovery()) AS timeline, \
                     end_row.labelfile AS backup_label, now() AS timestamp FROM {}({args}) AS end_row",
                    n.pg_backup_stop
                ))
                .await?
                .ok_or_else(|| PgError("no row returned".into()))?;
            let get = |i: usize| row.get(i).cloned().flatten();
            Ok(StopInfo {
                location: get(0).ok_or_else(|| PgError("no stop location".into()))?,
                timeline: get(1).and_then(|t| t.parse().ok()),
                backup_label: get(2).ok_or_else(|| PgError("no backup label".into()))?,
                timestamp: get(3).ok_or_else(|| PgError("no stop timestamp".into()))?,
            })
        }
        .await;
        r.map_err(|e| {
            let msg = format!("Error issuing {} command: {}", n.pg_backup_stop, e.0.trim());
            log::debug(&msg);
            PgError(msg)
        })
    }

    /// `switch_wal()`: `Err` for missing privileges, `Ok(None)` on a standby
    /// (`PostgresIsInRecovery`, which the backup strategy ignores) or when the
    /// switch itself failed (logged only, as in the original).
    pub async fn switch_wal(&self) -> Result<Option<String>> {
        if self.has_backup_privileges().await != Some(true) {
            return Err(PgError(format!(
                "Postgres user '{}' is missing required privileges (see \"Pre-requisites\" section in the Barman documentation)",
                self.user.as_deref().unwrap_or("None")
            )));
        }
        if self.is_in_recovery().await == Some(true) {
            return Ok(None);
        }
        let n = &self.names;
        let r: Result<String> = async {
            let pre_q = if self.server_version >= 170000 {
                format!(
                    "SELECT ({}(location)).* FROM {}() AS location",
                    n.pg_walfile_name_offset, n.pg_current_wal_insert_lsn
                )
            } else {
                format!("SELECT {}({}())", n.pg_walfile_name, n.pg_current_wal_insert_lsn)
            };
            let pre = self.one(&pre_q).await?.unwrap_or_default();
            let pre_name = pre.first().cloned().flatten().unwrap_or_default();
            self.exec(&format!("SELECT {}({}())", n.pg_walfile_name, n.pg_switch_wal)).await?;
            let post = self
                .scalar(&format!("SELECT {}({}())", n.pg_walfile_name, n.pg_current_wal_insert_lsn))
                .await?
                .unwrap_or_default();
            if pre_name < post {
                if self.server_version >= 170000 && pre.get(1).cloned().flatten().as_deref() == Some("0") {
                    let seg = self.xlog_segment_size().await?;
                    return crate::xlog::previous_segment_name(&pre_name, seg).map_err(|e| PgError(e.to_string()));
                }
                Ok(pre_name)
            } else {
                Ok(String::new())
            }
        }
        .await;
        Ok(Self::ok_or_debug(&format!("Error issuing {}() command", n.pg_switch_wal), r))
    }

    /// `create_restore_point(target_name)` (`None` on a standby or on error).
    pub async fn create_restore_point(&self, target_name: &str) -> Option<String> {
        if self.is_in_recovery().await == Some(true) {
            return None;
        }
        let r = self.scalar(&format!("SELECT pg_create_restore_point({})", quote_literal(target_name))).await;
        let r = Self::ok_or_debug("Error issuing pg_create_restore_point() command", r)?;
        log::info(&format!("Restore point '{target_name}' successfully created"));
        r
    }

    /// A handle for the keepalive task (shares the session).
    pub fn heartbeat_handle(&self) -> Heartbeat {
        Heartbeat { client: self.client.clone() }
    }
}

/// `send_heartbeat_query` (`HEARTBEAT_QUERY = "SELECT 1"`) on the backup
/// session, from the keepalive task.
#[derive(Clone)]
pub struct Heartbeat {
    client: Arc<Client>,
}

impl Heartbeat {
    pub async fn send(&self) -> Result<()> {
        match self.client.simple_query("SELECT 1").await {
            Ok(_) => {
                log::debug("Sent heartbeat query to maintain the current connection");
                Ok(())
            }
            Err(e) => {
                let e = pg_err(e);
                log::debug(&format!("Failed to execute heartbeat query on the current connection: {}", e.0));
                Err(e)
            }
        }
    }
}

/// `PostgreSQL.int_version_to_string_version`.
pub fn int_version_to_string_version(v: i64) -> String {
    let major = v / 10000;
    let minor = v / 100 % 100;
    let patch = v % 100;
    if major < 10 {
        format!("{major}.{minor}.{patch}")
    } else {
        format!("{major}.{patch}")
    }
}

/// `utils.simplify_version`.
pub fn simplify_version(v: &str) -> String {
    let mut parts: Vec<String> = v.split('.').map(str::to_string).collect();
    let last = parts.last().cloned().unwrap_or_default();
    if let Some(i) = last.find(|c: char| !(c.is_ascii_digit() || c == '.')) {
        parts.pop();
        parts.push(last[..i].to_string());
        parts.push(last[i..].to_string());
    }
    parts[..parts.len().saturating_sub(1)].join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conninfo_like_original() {
        assert_eq!(quote_conninfo(""), "''");
        assert_eq!(quote_conninfo("abc"), "abc");
        assert_eq!(quote_conninfo("a b'c\\"), "'a b\\'c\\\\'");
        assert_eq!(build_conninfo(None, None, Some("postgres"), Some("postgres")), "user=postgres dbname=postgres");
        assert_eq!(
            build_conninfo(Some("/run/x"), Some("5433"), Some("u"), Some("db")),
            "host=/run/x port=5433 user=u dbname=db"
        );
        // a conninfo in -d is returned as is
        assert_eq!(build_conninfo(Some("h"), None, Some("u"), Some("host=x dbname=y")), "host=x dbname=y");
        assert_eq!(build_conninfo(Some("h"), None, None, Some("")), "");
        assert_eq!(build_conninfo(Some("my host"), None, None, None), "host='my host'");
    }

    #[test]
    fn parse_dsn_like_original() {
        assert_eq!(parse_dsn("a=1 b=c=d").unwrap(), vec![("a".into(), "1".into()), ("b".into(), "c=d".into())]);
        assert!(parse_dsn("host='a b'").is_none());
        assert!(parse_dsn("").unwrap().is_empty());
    }

    #[test]
    fn versions() {
        assert_eq!(int_version_to_string_version(90600), "9.6.0");
        assert_eq!(int_version_to_string_version(170002), "17.2");
        assert_eq!(simplify_version("17.2"), "17");
        assert_eq!(simplify_version("9.6.24"), "9.6");
        assert_eq!(simplify_version("17beta1"), "17");
        assert_eq!(simplify_version("16.1rc1"), "16.1");
    }

    #[test]
    fn literals() {
        assert_eq!(quote_literal("Barman backup cloud 20261217T000000"), "'Barman backup cloud 20261217T000000'");
        assert_eq!(quote_literal("a'b"), "'a''b'");
        assert_eq!(quote_literal("a\\b"), "E'a\\\\b'");
    }

    #[test]
    fn pgpass_parsing() {
        assert_eq!(pgpass_fields("h:5432:db:u:p\\:w"), vec!["h", "5432", "db", "u", "p:w"]);
        assert_eq!(pgpass_fields("*:*:*:u:a:b"), vec!["*", "*", "*", "u", "a:b"]);
    }
}
