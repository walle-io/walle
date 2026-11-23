//! `walle dlq`: operator commands over a pipeline's parked (retrying / dead) changes.
//!
//! [`run_dlq`] works against any [`ParkingStore`] and writes to any [`Write`], so it is testable
//! without a database or a terminal. [`connect_and_run_dlq`] is the thin production wrapper.

use std::fmt::Write as _;
use std::io::Write;

use walle_core::parking::{
    ParkError, Parked, ParkedFilter, ParkedId, ParkedStatus, ParkingStore, Tombstone,
};
use walle_log_sql::PgParking;

use crate::config::{Config, ExhaustedConfig};

const SKIPPED_REASON: &str = "skipped_by_operator";
const DISCARDED_REASON: &str = "discarded_by_operator";

/// `walle dlq <action> --pipeline <id>`, as parsed: `--pipeline` may follow the action, which clap
/// only allows for a global argument, and a global argument cannot be required, so it is checked
/// by [`DlqArgs::into_command`].
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct DlqArgs {
    /// Id of the pipeline (as in the config) whose parked changes to operate on. Required.
    #[arg(long, global = true)]
    pub pipeline: Option<String>,

    #[command(subcommand)]
    pub action: DlqAction,
}

impl DlqArgs {
    pub fn into_command(self) -> Result<DlqCommand, DlqError> {
        let pipeline = self.pipeline.ok_or(DlqError::MissingPipeline)?;
        Ok(DlqCommand {
            pipeline,
            action: self.action,
        })
    }
}

/// An action on one pipeline's parked changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DlqCommand {
    pub pipeline: String,
    pub action: DlqAction,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum DlqAction {
    /// Show parked changes (without their payload; use --json for that).
    List {
        #[arg(long, value_enum)]
        status: Option<StatusArg>,
        #[arg(long)]
        partition: Option<u32>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Print one JSON array, including each full change.
        #[arg(long)]
        json: bool,
    },
    /// Make parked changes due for delivery now, with their attempts reset.
    #[command(group(clap::ArgGroup::new("target").required(true).multiple(false)))]
    Retry {
        /// Parked entry id; repeatable.
        #[arg(long, num_args = 1.., group = "target")]
        id: Vec<ParkedId>,
        /// Every dead entry of the pipeline.
        #[arg(long, group = "target")]
        all_dead: bool,
    },
    /// Drop parked changes without delivering them, leaving a tombstone.
    Skip {
        /// Parked entry id; repeatable.
        #[arg(long, num_args = 1.., required = true)]
        id: Vec<ParkedId>,
    },
    /// Delete parked changes, leaving a tombstone.
    #[command(group(clap::ArgGroup::new("target").required(true).multiple(false)))]
    Discard {
        /// Parked entry id; repeatable.
        #[arg(long, num_args = 1.., group = "target")]
        id: Vec<ParkedId>,
        /// Every dead entry of the pipeline.
        #[arg(long, group = "target")]
        all_dead: bool,
        /// Every entry of the pipeline, retrying ones included. Requires --yes.
        #[arg(long, group = "target", requires = "yes")]
        all: bool,
        /// Confirm --all.
        #[arg(long)]
        yes: bool,
    },
    /// Show what left the pipeline undelivered, most recent first.
    Tombstones {
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusArg {
    Retrying,
    Dead,
}

impl From<StatusArg> for ParkedStatus {
    fn from(s: StatusArg) -> Self {
        match s {
            StatusArg::Retrying => ParkedStatus::Retrying,
            StatusArg::Dead => ParkedStatus::Dead,
        }
    }
}

/// What the commands need to know about a configured pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineInfo {
    pub id: String,
    /// The pipeline's `on_failure.exhausted` is `skip`.
    pub exhausted_skip: bool,
}

impl PipelineInfo {
    pub fn from_config(config: &Config) -> Vec<PipelineInfo> {
        config
            .pipelines
            .iter()
            .map(|p| PipelineInfo {
                id: p.id.clone(),
                exhausted_skip: p.on_failure.exhausted == ExhaustedConfig::Skip,
            })
            .collect()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DlqError {
    #[error("--pipeline is required")]
    MissingPipeline,
    #[error("unknown pipeline {0:?}")]
    UnknownPipeline(String),
    #[error("discard --all deletes every parked change of the pipeline; pass --yes to confirm")]
    ConfirmationRequired,
    #[error(transparent)]
    Park(#[from] ParkError),
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot encode output: {0}")]
    Json(#[from] serde_json::Error),
}

/// Connect to the config's system DB and run `cmd` against it, stamped with the current time.
pub async fn connect_and_run_dlq(
    config: &Config,
    cmd: DlqCommand,
    out: &mut dyn Write,
) -> Result<(), DlqError> {
    let store = PgParking::connect(&config.system_db).await?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or_default();
    run_dlq(&store, &PipelineInfo::from_config(config), cmd, now, out).await
}

/// Run `cmd` against `store`. `now` is unix microseconds.
pub async fn run_dlq(
    store: &dyn ParkingStore,
    pipelines: &[PipelineInfo],
    cmd: DlqCommand,
    now: i64,
    out: &mut dyn Write,
) -> Result<(), DlqError> {
    let pipeline = pipelines
        .iter()
        .find(|p| p.id == cmd.pipeline)
        .ok_or_else(|| DlqError::UnknownPipeline(cmd.pipeline.clone()))?;
    let id = pipeline.id.as_str();

    match cmd.action {
        DlqAction::List {
            status,
            partition,
            limit,
            json,
        } => {
            let filter = ParkedFilter {
                status: status.map(Into::into),
                partition,
                limit,
            };
            let entries = store.list(id, filter).await?;
            if json {
                write_json(out, entries.iter().map(parked_json))?;
            } else {
                write_parked_table(out, &entries)?;
            }
        }
        DlqAction::Retry { id: ids, all_dead } => {
            if pipeline.exhausted_skip {
                writeln!(
                    out,
                    "warning: pipeline {id} uses exhausted: skip \u{2014} retried dead changes \
                     will be delivered after later changes of the same key (out of order)"
                )?;
            }
            let n = if all_dead {
                store.retry_now(id, None, now).await?
            } else {
                store.retry_now(id, Some(&ids), now).await?
            };
            writeln!(out, "retried {n}")?;
        }
        DlqAction::Skip { id: ids } => {
            let n = store.remove(id, &ids, SKIPPED_REASON, now).await?;
            writeln!(out, "skipped {n}")?;
        }
        DlqAction::Discard {
            id: ids,
            all_dead,
            all,
            yes,
        } => {
            let ids = if all {
                if !yes {
                    return Err(DlqError::ConfirmationRequired);
                }
                entry_ids(store, id, None).await?
            } else if all_dead {
                entry_ids(store, id, Some(ParkedStatus::Dead)).await?
            } else {
                ids
            };
            let n = store.remove(id, &ids, DISCARDED_REASON, now).await?;
            writeln!(out, "discarded {n}")?;
        }
        DlqAction::Tombstones { limit, json } => {
            let tombstones = store.tombstones(id, limit).await?;
            if json {
                write_json(out, tombstones.iter().map(tombstone_json))?;
            } else {
                write_tombstone_table(out, &tombstones)?;
            }
        }
    }
    Ok(())
}

/// Ids of every entry of `pipeline` with `status` (any status when `None`).
async fn entry_ids(
    store: &dyn ParkingStore,
    pipeline: &str,
    status: Option<ParkedStatus>,
) -> Result<Vec<ParkedId>, ParkError> {
    let filter = ParkedFilter {
        status,
        partition: None,
        limit: usize::MAX,
    };
    Ok(store
        .list(pipeline, filter)
        .await?
        .into_iter()
        .map(|e| e.id)
        .collect())
}

fn write_json(
    out: &mut dyn Write,
    items: impl Iterator<Item = serde_json::Value>,
) -> Result<(), DlqError> {
    let array = serde_json::Value::Array(items.collect());
    serde_json::to_writer_pretty(&mut *out, &array)?;
    writeln!(out)?;
    Ok(())
}

fn status_str(status: ParkedStatus) -> &'static str {
    match status {
        ParkedStatus::Retrying => "retrying",
        ParkedStatus::Dead => "dead",
    }
}

fn parked_json(e: &Parked) -> serde_json::Value {
    serde_json::json!({
        "id": e.id,
        "partition": e.partition,
        "offset": e.log_offset.0,
        "key": hex(&e.group_key),
        "status": status_str(e.status),
        "attempts": e.attempts,
        "next_attempt_at": e.next_attempt_at.map(format_ts),
        "last_error": e.last_error,
        "created_at": format_ts(e.created_at),
        "bytes": e.bytes,
        "change": e.change,
    })
}

fn tombstone_json(t: &Tombstone) -> serde_json::Value {
    serde_json::json!({
        "pipeline": t.pipeline,
        "partition": t.partition,
        "offset": t.log_offset.0,
        "key": hex(&t.group_key),
        "reason": t.reason,
        "at": format_ts(t.at),
    })
}

fn write_parked_table(out: &mut dyn Write, entries: &[Parked]) -> Result<(), DlqError> {
    if entries.is_empty() {
        writeln!(out, "no parked changes")?;
        return Ok(());
    }
    let mut rows = vec![
        [
            "ID",
            "PARTITION",
            "OFFSET",
            "KEY",
            "STATUS",
            "ATTEMPTS",
            "NEXT ATTEMPT",
            "LAST ERROR",
            "CREATED",
        ]
        .map(String::from),
    ];
    rows.extend(entries.iter().map(|e| {
        [
            e.id.to_string(),
            e.partition.to_string(),
            e.log_offset.0.to_string(),
            truncate(&hex(&e.group_key), 24),
            status_str(e.status).to_owned(),
            e.attempts.to_string(),
            e.next_attempt_at.map_or_else(|| "-".into(), format_ts),
            truncate(e.last_error.as_deref().unwrap_or("-"), 48),
            format_ts(e.created_at),
        ]
    }));
    write_table(out, &rows)
}

fn write_tombstone_table(out: &mut dyn Write, tombstones: &[Tombstone]) -> Result<(), DlqError> {
    if tombstones.is_empty() {
        writeln!(out, "no tombstones")?;
        return Ok(());
    }
    let mut rows = vec![["PARTITION", "OFFSET", "KEY", "REASON", "AT"].map(String::from)];
    rows.extend(tombstones.iter().map(|t| {
        [
            t.partition.to_string(),
            t.log_offset.0.to_string(),
            truncate(&hex(&t.group_key), 24),
            truncate(&t.reason, 48),
            format_ts(t.at),
        ]
    }));
    write_table(out, &rows)
}

/// Left-aligned columns padded to their widest cell; the last column is not padded.
fn write_table<const N: usize>(out: &mut dyn Write, rows: &[[String; N]]) -> Result<(), DlqError> {
    let widths: [usize; N] =
        std::array::from_fn(|c| rows.iter().map(|r| r[c].chars().count()).max().unwrap_or(0));
    for row in rows {
        let mut line = String::new();
        for (c, cell) in row.iter().enumerate() {
            if c + 1 == N {
                line.push_str(cell);
            } else {
                let _ = write!(line, "{cell:<w$}  ", w = widths[c]);
            }
        }
        writeln!(out, "{line}")?;
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// `s` on one line, cut to `max` characters with `...` when longer.
fn truncate(s: &str, max: usize) -> String {
    let flat: String = s
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if flat.chars().count() <= max {
        return flat;
    }
    let mut cut: String = flat.chars().take(max.saturating_sub(3)).collect();
    cut.push_str("...");
    cut
}

/// Unix microseconds as `YYYY-MM-DDTHH:MM:SSZ` (UTC, sub-second part dropped).
fn format_ts(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil-from-days (H. Hinnant), days since 1970-01-01.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use walle_core::log::Offset;
    use walle_core::parking::{NewParked, ParkedStatus};
    use walle_testkit::{MemoryParking, change};

    const NOW: i64 = 1_700_000_000_000_000;

    fn pipelines(exhausted_skip: bool) -> Vec<PipelineInfo> {
        vec![PipelineInfo {
            id: "users".into(),
            exhausted_skip,
        }]
    }

    fn entry(partition: u32, offset: u64, key: &[u8], status: ParkedStatus) -> NewParked {
        NewParked {
            partition,
            log_offset: Offset(offset),
            group_key: Bytes::copy_from_slice(key),
            change: change("src", 1000 + offset, offset as i64),
            status,
            attempts: 3,
            next_attempt_at: (status == ParkedStatus::Retrying).then_some(NOW + 5_000_000),
            last_error: Some("sink said no".into()),
        }
    }

    /// ids 1 (retrying, p0), 2 (dead, p1), 3 (dead, p0).
    async fn seeded() -> MemoryParking {
        let store = MemoryParking::new();
        store
            .park(
                "users",
                vec![
                    entry(0, 0, &[0xab, 0xcd], ParkedStatus::Retrying),
                    entry(1, 1, b"k2", ParkedStatus::Dead),
                    entry(0, 2, b"k3", ParkedStatus::Dead),
                ],
                NOW,
            )
            .await
            .unwrap();
        store
    }

    fn cmd(action: DlqAction) -> DlqCommand {
        DlqCommand {
            pipeline: "users".into(),
            action,
        }
    }

    fn list(json: bool) -> DlqAction {
        DlqAction::List {
            status: None,
            partition: None,
            limit: 50,
            json,
        }
    }

    async fn run(store: &MemoryParking, skip: bool, action: DlqAction) -> String {
        let mut out = Vec::new();
        run_dlq(store, &pipelines(skip), cmd(action), NOW, &mut out)
            .await
            .unwrap();
        String::from_utf8(out).unwrap()
    }

    async fn statuses(store: &MemoryParking) -> Vec<(i64, ParkedStatus, u32)> {
        let filter = ParkedFilter {
            status: None,
            partition: None,
            limit: 100,
        };
        store
            .list("users", filter)
            .await
            .unwrap()
            .into_iter()
            .map(|e| (e.id, e.status, e.attempts))
            .collect()
    }

    #[tokio::test]
    async fn list_prints_entries() {
        let store = seeded().await;
        let out = run(&store, false, list(false)).await;
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 4, "{out}");
        for column in [
            "ID",
            "PARTITION",
            "OFFSET",
            "KEY",
            "STATUS",
            "ATTEMPTS",
            "NEXT ATTEMPT",
            "LAST ERROR",
            "CREATED",
        ] {
            assert!(lines[0].contains(column), "{column} in {}", lines[0]);
        }
        assert!(lines[1].contains("abcd"), "{}", lines[1]);
        assert!(lines[1].contains("retrying"), "{}", lines[1]);
        assert!(lines[1].contains("2023-11-14T22:13:25Z"), "{}", lines[1]);
        assert!(lines[1].contains("sink said no"), "{}", lines[1]);
        assert!(lines[2].contains("dead"), "{}", lines[2]);
        assert!(
            !out.contains("schema_version"),
            "table must not hold the change"
        );
    }

    #[tokio::test]
    async fn list_truncates_long_keys_and_errors() {
        let store = MemoryParking::new();
        let mut e = entry(0, 0, &[0x11; 40], ParkedStatus::Dead);
        e.last_error = Some(format!("first line\n{}", "x".repeat(200)));
        store.park("users", vec![e], NOW).await.unwrap();
        let out = run(&store, false, list(false)).await;
        let row = out.lines().nth(1).unwrap();
        assert!(!row.contains(&"11".repeat(40)), "{row}");
        assert!(row.contains("..."), "{row}");
        assert!(!row.contains(&"x".repeat(100)), "{row}");
        assert_eq!(
            out.lines().count(),
            2,
            "newlines in errors must not split rows"
        );
    }

    #[tokio::test]
    async fn list_filters() {
        let store = seeded().await;
        let out = run(
            &store,
            false,
            DlqAction::List {
                status: Some(StatusArg::Dead),
                partition: Some(0),
                limit: 50,
                json: true,
            },
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        let ids: Vec<i64> = v
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, [3]);
    }

    #[tokio::test]
    async fn list_empty_says_so() {
        let out = run(&MemoryParking::new(), false, list(false)).await;
        assert_eq!(out.trim(), "no parked changes");
        let out = run(&MemoryParking::new(), false, list(true)).await;
        assert_eq!(out.trim(), "[]");
    }

    #[tokio::test]
    async fn retry_all_dead() {
        let store = seeded().await;
        let out = run(
            &store,
            false,
            DlqAction::Retry {
                id: vec![],
                all_dead: true,
            },
        )
        .await;
        assert_eq!(out.trim(), "retried 2");
        let all = statuses(&store).await;
        assert_eq!(
            all,
            [
                (1, ParkedStatus::Retrying, 3),
                (2, ParkedStatus::Retrying, 0),
                (3, ParkedStatus::Retrying, 0),
            ]
        );
    }

    #[tokio::test]
    async fn retry_by_id() {
        let store = seeded().await;
        let out = run(
            &store,
            false,
            DlqAction::Retry {
                id: vec![3],
                all_dead: false,
            },
        )
        .await;
        assert_eq!(out.trim(), "retried 1");
        let all = statuses(&store).await;
        assert_eq!(all[1], (2, ParkedStatus::Dead, 3));
        assert_eq!(all[2], (3, ParkedStatus::Retrying, 0));
    }

    #[tokio::test]
    async fn retry_warns_when_exhausted_skip() {
        let store = seeded().await;
        let action = || DlqAction::Retry {
            id: vec![],
            all_dead: true,
        };
        let out = run(&store, true, action()).await;
        let mut lines = out.lines();
        assert_eq!(
            lines.next().unwrap(),
            "warning: pipeline users uses exhausted: skip \u{2014} retried dead changes will be \
             delivered after later changes of the same key (out of order)"
        );
        assert_eq!(lines.next().unwrap(), "retried 2");
        let out = run(&MemoryParking::new(), false, action()).await;
        assert!(!out.contains("warning"), "{out}");
    }

    #[tokio::test]
    async fn skip_tombstones() {
        let store = seeded().await;
        let out = run(&store, false, DlqAction::Skip { id: vec![2, 3] }).await;
        assert_eq!(out.trim(), "skipped 2");
        assert_eq!(statuses(&store).await.len(), 1);
        let tombstones = store.tombstones("users", 10).await.unwrap();
        assert_eq!(tombstones.len(), 2);
        assert!(tombstones.iter().all(|t| t.reason == "skipped_by_operator"));
        assert!(tombstones.iter().all(|t| t.at == NOW));

        let out = run(
            &store,
            false,
            DlqAction::Tombstones {
                limit: 50,
                json: false,
            },
        )
        .await;
        assert_eq!(out.lines().count(), 3, "{out}");
        assert!(out.contains("skipped_by_operator"), "{out}");
        assert!(out.contains("2023-11-14T22:13:20Z"), "{out}");
    }

    #[tokio::test]
    async fn discard_variants() {
        let store = seeded().await;
        let out = run(
            &store,
            false,
            DlqAction::Discard {
                id: vec![1],
                all_dead: false,
                all: false,
                yes: false,
            },
        )
        .await;
        assert_eq!(out.trim(), "discarded 1");
        let out = run(
            &store,
            false,
            DlqAction::Discard {
                id: vec![],
                all_dead: true,
                all: false,
                yes: false,
            },
        )
        .await;
        assert_eq!(out.trim(), "discarded 2");
        assert!(statuses(&store).await.is_empty());
        let reasons: Vec<String> = store
            .tombstones("users", 10)
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.reason)
            .collect();
        assert_eq!(reasons, ["discarded_by_operator"; 3]);
    }

    #[tokio::test]
    async fn discard_all_removes_every_status() {
        let store = seeded().await;
        let out = run(
            &store,
            false,
            DlqAction::Discard {
                id: vec![],
                all_dead: false,
                all: true,
                yes: true,
            },
        )
        .await;
        assert_eq!(out.trim(), "discarded 3");
        assert!(statuses(&store).await.is_empty());
    }

    #[tokio::test]
    async fn discard_all_without_yes_is_refused() {
        let store = seeded().await;
        let mut out = Vec::new();
        let err = run_dlq(
            &store,
            &pipelines(false),
            cmd(DlqAction::Discard {
                id: vec![],
                all_dead: false,
                all: true,
                yes: false,
            }),
            NOW,
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, DlqError::ConfirmationRequired), "{err}");
        assert_eq!(statuses(&store).await.len(), 3);
    }

    #[tokio::test]
    async fn unknown_pipeline_errors() {
        let store = seeded().await;
        let mut out = Vec::new();
        let command = DlqCommand {
            pipeline: "nope".into(),
            action: list(false),
        };
        let err = run_dlq(&store, &pipelines(false), command, NOW, &mut out)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn json_output_is_valid() {
        let store = seeded().await;
        let out = run(&store, false, list(true)).await;
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        let entries = v.as_array().unwrap();
        assert_eq!(entries.len(), 3);
        let first = &entries[0];
        assert_eq!(first["id"], 1);
        assert_eq!(first["partition"], 0);
        assert_eq!(first["offset"], 0);
        assert_eq!(first["key"], "abcd");
        assert_eq!(first["status"], "retrying");
        assert_eq!(first["attempts"], 3);
        assert_eq!(first["next_attempt_at"], "2023-11-14T22:13:25Z");
        assert_eq!(first["last_error"], "sink said no");
        assert_eq!(first["created_at"], "2023-11-14T22:13:20Z");
        assert_eq!(first["change"]["table"], "t");
        assert_eq!(entries[1]["next_attempt_at"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn tombstones_json_is_valid() {
        let store = seeded().await;
        run(&store, false, DlqAction::Skip { id: vec![2] }).await;
        let out = run(
            &store,
            false,
            DlqAction::Tombstones {
                limit: 50,
                json: true,
            },
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        let t = &v.as_array().unwrap()[0];
        assert_eq!(t["pipeline"], "users");
        assert_eq!(t["partition"], 1);
        assert_eq!(t["offset"], 1);
        assert_eq!(t["key"], hex(b"k2"));
        assert_eq!(t["reason"], "skipped_by_operator");
        assert_eq!(t["at"], "2023-11-14T22:13:20Z");
    }

    #[test]
    fn timestamps_format_as_utc() {
        assert_eq!(format_ts(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_ts(NOW), "2023-11-14T22:13:20Z");
        assert_eq!(format_ts(951_782_400_000_000), "2000-02-29T00:00:00Z");
        assert_eq!(format_ts(-1_000_000), "1969-12-31T23:59:59Z");
    }
}
