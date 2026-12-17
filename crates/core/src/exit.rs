//! Process exit codes and CLI-level errors (mirrors `clients/cloud_cli.py`).

/// Exit codes used by the barman-cloud commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum ExitCode {
    Ok = 0,
    /// Connectivity was fine but the operation failed.
    Operation = 1,
    /// Network related errors.
    Network = 2,
    /// CLI level errors (bad arguments).
    Cli = 3,
    /// General barman cloud errors.
    General = 4,
}

impl ExitCode {
    pub fn code(self) -> i32 {
        self as i32
    }
}

/// Error raised for invalid command line input; maps to exit code 3.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct CliError(pub String);

impl CliError {
    pub fn new(msg: impl Into<String>) -> Self {
        CliError(msg.into())
    }
    pub fn exit_code(&self) -> ExitCode {
        ExitCode::Cli
    }
}
