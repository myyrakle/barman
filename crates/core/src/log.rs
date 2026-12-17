//! Minimal stand-in for Python's `logging.basicConfig` as configured by
//! `cloud.py::configure_logging`: `%(asctime)s [%(process)s] %(levelname)s: %(message)s`
//! on stderr, level `max(WARNING - verbosity * 10, DEBUG)`.

use std::sync::atomic::{AtomicI32, Ordering};

pub const DEBUG: i32 = 10;
pub const INFO: i32 = 20;
pub const WARNING: i32 = 30;
pub const ERROR: i32 = 40;

static LEVEL: AtomicI32 = AtomicI32::new(WARNING);

/// `verbosity` is the `--verbose` count minus the `--quiet` count.
pub fn configure(verbosity: i8) {
    LEVEL.store((WARNING - i32::from(verbosity) * 10).max(DEBUG), Ordering::Relaxed);
}

fn log(level: i32, name: &str, msg: &str) {
    if level >= LEVEL.load(Ordering::Relaxed) {
        let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S,%3f");
        eprintln!("{now} [{}] {name}: {msg}", std::process::id());
    }
}

pub fn error(msg: &str) {
    log(ERROR, "ERROR", msg)
}
pub fn warning(msg: &str) {
    log(WARNING, "WARNING", msg)
}
pub fn info(msg: &str) {
    log(INFO, "INFO", msg)
}
pub fn debug(msg: &str) {
    log(DEBUG, "DEBUG", msg)
}
