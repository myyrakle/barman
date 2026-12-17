use std::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_barman-cloud");

#[test]
fn unknown_command_exits_3() {
    let st = Command::new(BIN).arg("nope").status().unwrap();
    assert_eq!(st.code(), Some(3));
}

#[test]
fn symlink_help_exits_0() {
    let dir = std::env::temp_dir().join(format!("barman-rs-dispatch-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let link = dir.join("barman-cloud-backup");
    let _ = std::fs::remove_file(&link);
    #[cfg(unix)]
    std::os::unix::fs::symlink(BIN, &link).unwrap();
    let st = Command::new(&link).arg("--help").status().unwrap();
    assert_eq!(st.code(), Some(0));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn subcommand_form_usage_error_exits_3() {
    let st = Command::new(BIN).args(["barman-cloud-backup-delete", "x"]).status().unwrap();
    assert_eq!(st.code(), Some(3));
}
