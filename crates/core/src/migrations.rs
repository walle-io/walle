//! System-DB migration status: which of a migration set's versions a database has applied,
//! which it lacks, and which it holds that this binary does not know (it was migrated by a newer
//! walle) or that differ from this binary's (edited after they were applied).
//!
//! The backends read the applied versions; [`compare`] is the pure comparison.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

/// A migration this binary knows and the database has not applied.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Migration {
    pub version: i64,
    pub description: String,
}

/// One migration set's state in the system DB.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct MigrationStatus {
    /// `"walle"` or `"etl"`.
    pub set: &'static str,
    /// Known migrations the database has applied.
    pub applied: usize,
    /// Known migrations the database has not applied, in the order they apply.
    pub pending: Vec<Migration>,
    /// Applied in the database, not known to this binary, ascending.
    pub unknown: Vec<i64>,
    /// Known, but the database's checksum differs, ascending.
    pub modified: Vec<i64>,
}

impl MigrationStatus {
    /// Nothing pending, unknown or modified.
    pub fn is_current(&self) -> bool {
        self.pending.is_empty() && self.unknown.is_empty() && self.modified.is_empty()
    }

    /// This binary must not run on the database: it holds unknown or modified migrations.
    pub fn blocks_start(&self) -> bool {
        !self.unknown.is_empty() || !self.modified.is_empty()
    }

    /// `Err` with the matching [`MigrationError`] when [`blocks_start`](Self::blocks_start).
    pub fn guard(&self) -> Result<(), MigrationError> {
        if !self.unknown.is_empty() {
            return Err(MigrationError::NewerThanBinary {
                set: self.set,
                versions: self.unknown.clone(),
            });
        }
        if !self.modified.is_empty() {
            return Err(MigrationError::Modified {
                set: self.set,
                versions: self.modified.clone(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MigrationError {
    #[error(
        "the system DB has {set} migrations {versions:?} that this walle does not know: it was migrated by a newer walle. Run that version (or newer), or restore the system DB from a backup taken before the upgrade"
    )]
    NewerThanBinary {
        set: &'static str,
        versions: Vec<i64>,
    },
    #[error(
        "{set} migrations {versions:?} in the system DB differ from this walle's (edited after they were applied)"
    )]
    Modified {
        set: &'static str,
        versions: Vec<i64>,
    },
    #[error("another process held the system DB migration lock for more than {0:?}")]
    LockTimeout(Duration),
    #[error(
        "system DB has pending migrations and {count} walle process(es) are still running ({hostnames}); stop them first (Helm: --set suspend=true)"
    )]
    LiveInstances { count: usize, hostnames: String },
    /// `system_db_migrations: auto` met a pending migration that must not be applied while
    /// another walle process runs (0017, log namespaces, decision N5; 0020, log identity), and
    /// such a process heartbeated recently, for as long as the stale window (30 s) that was
    /// waited. The message points to the site's section on the migration ([`upgrade_doc`]); a
    /// migration added to the guard's list needs its own.
    #[error(
        "system DB migration {version:04} must not be applied while other walle processes run, and some heartbeated within the last 30 s ({hostnames}); they are running, or the heartbeats may be from a process that stopped without a clean shutdown within the last 30 s; stop every walle process (Helm: --set suspend=true), back up the system DB, then start this version (see {doc})",
        doc = upgrade_doc(*.version)
    )]
    RequiresStopped { version: i64, hostnames: String },
    #[error("system DB: {0}")]
    Backend(String),
}

/// The site's section on upgrading across walle migration `version`, for the migrations
/// `system_db_migrations: auto` applies only while no other walle process runs; any other
/// version gets the general upgrade procedure.
fn upgrade_doc(version: i64) -> &'static str {
    match version {
        17 => "operations/upgrades/#log-namespaces-migration-0017",
        20 => "operations/upgrades/#log-identity-in-exactly_once-commits-migrations-0020-and-0008",
        _ => "operations/migrations/#upgrading-to-a-new-version",
    }
}

/// Compare the `known` migrations of `set` (version, description, checksum; `None` = the
/// checksum is not compared) with the `applied` rows (version, checksum) of a database.
pub fn compare(
    set: &'static str,
    known: &[(i64, &str, Option<&[u8]>)],
    applied: &[(i64, Vec<u8>)],
) -> MigrationStatus {
    let in_db: HashMap<i64, &[u8]> = applied
        .iter()
        .map(|(version, checksum)| (*version, checksum.as_slice()))
        .collect();
    let known_versions: HashSet<i64> = known.iter().map(|(version, _, _)| *version).collect();
    let mut status = MigrationStatus {
        set,
        applied: 0,
        pending: Vec::new(),
        unknown: Vec::new(),
        modified: Vec::new(),
    };
    for (version, description, checksum) in known {
        match in_db.get(version) {
            None => status.pending.push(Migration {
                version: *version,
                description: (*description).to_owned(),
            }),
            Some(stored) => {
                status.applied += 1;
                if checksum.is_some_and(|checksum| checksum != *stored) {
                    status.modified.push(*version);
                }
            }
        }
    }
    status.unknown = in_db
        .keys()
        .copied()
        .filter(|version| !known_versions.contains(version))
        .collect();
    status.unknown.sort_unstable();
    status.modified.sort_unstable();
    status
}

#[cfg(test)]
mod tests {
    use super::*;

    const KNOWN: &[(i64, &str, Option<&[u8]>)] = &[
        (1, "log", Some(b"a")),
        (2, "writer positions", Some(b"b")),
        (3, "parking", Some(b"c")),
    ];

    fn applied(rows: &[(i64, &[u8])]) -> Vec<(i64, Vec<u8>)> {
        rows.iter().map(|(v, c)| (*v, c.to_vec())).collect()
    }

    #[test]
    fn all_pending_on_empty() {
        let status = compare("walle", KNOWN, &[]);
        assert_eq!(status.applied, 0);
        assert_eq!(
            status.pending.iter().map(|m| m.version).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(status.pending[1].description, "writer positions");
        assert!(!status.is_current());
        assert!(!status.blocks_start());
        assert!(status.guard().is_ok());
    }

    #[test]
    fn current_when_equal() {
        let status = compare("walle", KNOWN, &applied(&[(1, b"a"), (2, b"b"), (3, b"c")]));
        assert_eq!(
            status,
            MigrationStatus {
                set: "walle",
                applied: 3,
                pending: vec![],
                unknown: vec![],
                modified: vec![],
            }
        );
        assert!(status.is_current());
        assert!(!status.blocks_start());
    }

    #[test]
    fn unknown_version_blocks_start() {
        let status = compare(
            "walle",
            KNOWN,
            &applied(&[(1, b"a"), (2, b"b"), (3, b"c"), (99, b"z"), (10, b"y")]),
        );
        assert_eq!(status.unknown, [10, 99]);
        assert_eq!(status.applied, 3);
        assert!(status.blocks_start());
        assert!(!status.is_current());
        assert_eq!(
            status.guard().unwrap_err().to_string(),
            "the system DB has walle migrations [10, 99] that this walle does not know: it was \
             migrated by a newer walle. Run that version (or newer), or restore the system DB \
             from a backup taken before the upgrade"
        );
    }

    #[test]
    fn modified_checksum_blocks_start() {
        let status = compare(
            "walle",
            KNOWN,
            &applied(&[(1, b"a"), (2, b"edited"), (3, b"c")]),
        );
        assert_eq!(status.modified, [2]);
        assert!(status.blocks_start());
        assert_eq!(
            status.guard().unwrap_err().to_string(),
            "walle migrations [2] in the system DB differ from this walle's (edited after they \
             were applied)"
        );
    }

    #[test]
    fn checksum_none_is_not_compared() {
        let known: &[(i64, &str, Option<&[u8]>)] = &[(1, "base", None), (2, "next", None)];
        let status = compare("etl", known, &applied(&[(1, b"anything"), (2, b"else")]));
        assert!(status.modified.is_empty());
        assert!(status.is_current());
    }

    #[test]
    fn pending_keeps_known_order() {
        let known: &[(i64, &str, Option<&[u8]>)] =
            &[(5, "five", None), (2, "two", None), (9, "nine", None)];
        let status = compare("etl", known, &applied(&[(2, b"")]));
        assert_eq!(
            status.pending,
            [
                Migration {
                    version: 5,
                    description: "five".into()
                },
                Migration {
                    version: 9,
                    description: "nine".into()
                },
            ]
        );
        assert_eq!(status.applied, 1);
    }
}
