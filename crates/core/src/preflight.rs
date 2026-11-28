//! Findings of `walle check`: what a read-only look at a config, a source or the system DB found.

/// How serious a finding is. `Fail` means walle would not start, or not work, as configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Ok,
    Warn,
    Fail,
}

impl Severity {
    /// The lowercase name, as printed and serialized.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }
}

/// One check's outcome. `message` names the object and, unless `Ok`, the fix; it never holds a
/// secret.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Finding {
    /// What was checked, e.g. `source main` or `system_db`.
    pub subject: String,
    /// Stable check id, e.g. `wal_level`.
    pub check: &'static str,
    pub severity: Severity,
    pub message: String,
}

impl Finding {
    pub fn new(
        subject: &str,
        check: &'static str,
        severity: Severity,
        message: impl Into<String>,
    ) -> Self {
        Self {
            subject: subject.to_owned(),
            check,
            severity,
            message: message.into(),
        }
    }
}

/// What a connected check of one Postgres database found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PreflightReport {
    pub findings: Vec<Finding>,
    /// `pg_control_system().system_identifier` (equal for databases of one cluster); `None` when
    /// the role may not read it.
    pub system_identifier: Option<String>,
}

impl PreflightReport {
    /// Whether the `connect` check failed (nothing else was checked).
    pub fn failed_to_connect(&self) -> bool {
        self.findings
            .iter()
            .any(|f| f.check == "connect" && f.severity == Severity::Fail)
    }

    /// Whether any finding is a `Fail`.
    pub fn failed(&self) -> bool {
        self.findings.iter().any(|f| f.severity == Severity::Fail)
    }
}

/// The oldest Postgres major version walle supports (15), as `server_version_num`.
pub const MIN_SERVER_VERSION_NUM: i32 = 150_000;
