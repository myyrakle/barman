use std::ffi::OsString;

/// barman-cloud-backup-list (not implemented yet).
pub fn run(args: Vec<OsString>) -> i32 {
    crate::run_stub("barman-cloud-backup-list", args)
}
