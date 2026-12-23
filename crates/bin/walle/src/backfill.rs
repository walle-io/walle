//! `walle backfill`: operator commands over a source's table backfills.
//!
//! [`run_backfill`] works against any [`BackfillStore`] and writes to any [`Write`], so it is
//! testable without a database or a terminal. [`connect_and_run_backfill`] is the thin production
//! wrapper. The commands only record intent in the system DB; the source's reader picks a backfill
//! up (or stops a cancelled one) within a poll interval. Nothing here connects to the source.

use std::fmt::Write as _;
use std::io::Write;
use std::time::{Duration, UNIX_EPOCH};

use walle_api::ops::backfill as ops;
use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, KeySource, RangeState, ThrottleView,
};

use crate::config::Config;
use crate::run::RunError;
use crate::system::{PoolRole, Purpose, SystemDb};

/// `walle backfill <action>`, as parsed.
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct BackfillArgs {
    #[command(subcommand)]
    pub action: BackfillAction,
}

/// A backfill action.
#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum BackfillAction {
    /// Copy tables of a source to its pipelines as `read` changes: one backfill per table.
    Start {
        /// Id of the source (as in the config).
        #[arg(long)]
        source: String,
        /// Table to copy, as `schema.table`; repeatable. It must be published and have a key (its
        /// primary key, its replica identity index, or `--key`), or its backfill fails with the
        /// reason.
        #[arg(long, num_args = 1.., required = true)]
        table: Vec<String>,
        /// SQL boolean expression restricting the copied rows (checked by the reader).
        #[arg(long)]
        filter: Option<String>,
        /// Deliver only to this pipeline (of the source); repeatable. Default: every pipeline.
        #[arg(long, num_args = 1..)]
        pipeline: Vec<String>,
        /// Key columns to read the tables in, comma-separated and in order (`--key a,b`): exactly
        /// the key columns of a valid, non-partial, non-expression, non-deferrable unique btree
        /// index over NOT NULL columns. Default: the primary key, else the replica identity index.
        #[arg(long, value_delimiter = ',')]
        key: Option<Vec<String>>,
        /// Key ranges to read each table in at once (1 to 64); default: the source's
        /// `backfill.parallelism`. Above the source's `backfill.max_connections` is accepted:
        /// reads are capped by the connection permits, so extra ranges wait for one.
        #[arg(long)]
        parallelism: Option<u32>,
    },
    /// Show backfills, in id order.
    List {
        /// Only this source's.
        #[arg(long)]
        source: Option<String>,
        /// Only backfills in this state; repeatable.
        #[arg(long, value_enum, num_args = 1..)]
        state: Vec<StateArg>,
        /// Print one JSON array.
        #[arg(long)]
        json: bool,
    },
    /// Show one backfill with its progress: its key ranges when it has more than one, and the
    /// throttle of its source's backfill reads.
    Status {
        id: String,
        /// Print one JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Stop a pending or running backfill. Rows already copied stay delivered.
    Cancel { id: String },
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateArg {
    Pending,
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl From<StateArg> for BackfillState {
    fn from(s: StateArg) -> Self {
        match s {
            StateArg::Pending => Self::Pending,
            StateArg::Running => Self::Running,
            StateArg::Completed => Self::Completed,
            StateArg::Cancelled => Self::Cancelled,
            StateArg::Failed => Self::Failed,
        }
    }
}

pub use ops::SourceInfo;

/// The configured sources, each with the pipelines that read it.
pub fn source_infos(config: &Config) -> Vec<SourceInfo> {
    config
        .sources
        .iter()
        .map(|s| SourceInfo {
            id: s.id.clone(),
            pipelines: config
                .pipelines
                .iter()
                .filter(|p| p.source == s.id)
                .map(|p| p.id.clone())
                .collect(),
        })
        .collect()
}

#[derive(Debug, thiserror::Error)]
pub enum BackfillCliError {
    #[error(transparent)]
    Op(#[from] ops::OpError),
    #[error(transparent)]
    Store(#[from] BackfillError),
    #[error(transparent)]
    System(#[from] RunError),
    #[error("cannot write output: {0}")]
    Io(#[from] std::io::Error),
    #[error("cannot encode output: {0}")]
    Json(#[from] serde_json::Error),
}

/// Connect to the config's system DB and run `action` against it.
pub async fn connect_and_run_backfill(
    config: &Config,
    action: BackfillAction,
    out: &mut dyn Write,
) -> Result<(), BackfillCliError> {
    let store = SystemDb::connect(config, Purpose::Cli)
        .await?
        .backfills(PoolRole::Api)
        .await?;
    run_backfill(store.as_ref(), &source_infos(config), action, out).await
}

/// Run `action` against `store`; `sources` are the configured sources.
pub async fn run_backfill(
    store: &dyn BackfillStore,
    sources: &[SourceInfo],
    action: BackfillAction,
    out: &mut dyn Write,
) -> Result<(), BackfillCliError> {
    match action {
        BackfillAction::Start {
            source,
            table,
            filter,
            pipeline,
            key,
            parallelism,
        } => {
            let request = ops::StartRequest {
                source,
                tables: table,
                filter,
                pipelines: pipeline,
                key,
                parallelism,
            };
            start(store, sources, &request, out).await?;
        }
        BackfillAction::List {
            source,
            state,
            json,
        } => {
            if let Some(source) = &source
                && !sources.iter().any(|s| s.id == *source)
            {
                return Err(ops::OpError::UnknownSource(source.clone()).into());
            }
            let states: Vec<BackfillState> = state.into_iter().map(Into::into).collect();
            let source_id = source.map(SourceId);
            let backfills = store.list(source_id.as_ref(), &states).await?;
            if json {
                let items: Vec<_> = backfills.iter().map(to_json).collect();
                writeln!(out, "{}", serde_json::to_string(&items)?)?;
            } else {
                for b in &backfills {
                    writeln!(
                        out,
                        "{}\t{}\t{}.{}\t{}\t{}",
                        b.id,
                        b.source_id,
                        b.namespace,
                        b.table,
                        state_name(b.state),
                        b.rows
                    )?;
                }
            }
        }
        BackfillAction::Status { id, json } => {
            let backfill = store
                .get(&id)
                .await?
                .ok_or(BackfillError::NotFound(id.clone()))?;
            let throttle = store.throttle(&backfill.source_id).await?;
            if json {
                let mut value = to_json(&backfill);
                value["throttle"] = throttle.as_ref().map_or(serde_json::Value::Null, |t| {
                    serde_json::json!({
                        "state": t.state.as_str(),
                        "reasons": t.reasons,
                        "limit": t.limit,
                        "max": t.max,
                        "updated_at": t.updated_at,
                    })
                });
                writeln!(out, "{}", serde_json::to_string(&value)?)?;
            } else {
                out.write_all(describe(&backfill, throttle.as_ref()).as_bytes())?;
            }
        }
        BackfillAction::Cancel { id } => {
            let cancelled = store.cancel(&id).await?;
            writeln!(out, "{}\t{}", cancelled.id, state_name(cancelled.state))?;
        }
    }
    Ok(())
}

/// Creates one backfill per table of `request` and prints each.
async fn start(
    store: &dyn BackfillStore,
    sources: &[SourceInfo],
    request: &ops::StartRequest,
    out: &mut dyn Write,
) -> Result<(), BackfillCliError> {
    // All inputs are checked before the first backfill is created.
    let plan = ops::plan_start(sources, request)?;
    let (created, failure) = match ops::start(store, plan).await {
        Ok(created) => (created, None),
        Err(failed) => (failed.created, Some(failed.error)),
    };
    // The backfills created before a store failure are printed, then the error returned.
    for created in created {
        writeln!(
            out,
            "{}\t{}.{}\t{}",
            created.id,
            created.namespace,
            created.table,
            state_name(created.state)
        )?;
    }
    match failure {
        Some(error) => Err(error.into()),
        None => Ok(()),
    }
}

fn state_name(state: BackfillState) -> &'static str {
    match state {
        BackfillState::Pending => "pending",
        BackfillState::Running => "running",
        BackfillState::Completed => "completed",
        BackfillState::Cancelled => "cancelled",
        BackfillState::Failed => "failed",
    }
}

/// Percent of the estimate copied, once known. The estimate is the planner's (`reltuples`), so a
/// running backfill is capped at 100.
fn progress_percent(b: &Backfill) -> Option<f64> {
    if b.state == BackfillState::Completed {
        return Some(100.0);
    }
    let estimate = b.estimated_rows.filter(|e| *e > 0)?;
    #[expect(clippy::cast_precision_loss, reason = "a display percentage")]
    Some((b.rows as f64 * 100.0 / estimate as f64).min(100.0))
}

fn rfc3339(micros: i64) -> String {
    let micros = u64::try_from(micros).unwrap_or_default();
    humantime::format_rfc3339_seconds(UNIX_EPOCH + Duration::from_micros(micros)).to_string()
}

/// The key a backfill reads in: `primary_key (id)`, or the declared columns before the reader
/// resolved them, or `unresolved`.
fn key_text(b: &Backfill) -> String {
    match (&b.key_source, &b.key_columns, &b.key) {
        (Some(source), Some(columns), _) => format!("{} ({})", source.as_str(), columns.join(", ")),
        (_, _, Some(declared)) => format!("declared ({}), not resolved yet", declared.join(", ")),
        (Some(source), None, None) => source.as_str().to_owned(),
        (None, _, None) => "unresolved".to_owned(),
    }
}

/// `running (4 of 4 reads)`, `throttled by slot_lag (2 of 4 reads)`, `paused by log_blocked (0 of
/// 4 reads)`.
fn throttle_text(t: &ThrottleView) -> String {
    let by = match t.reasons.is_empty() {
        true => String::new(),
        false => format!(" by {}", t.reasons.join(", ")),
    };
    format!("{}{by} ({} of {} reads)", t.state.as_str(), t.limit, t.max)
}

/// Where a range is: reading its key space, re-reading keys it could not settle, or done.
fn range_state(r: &RangeState) -> &'static str {
    match (r.exhausted, r.followups.is_empty()) {
        (true, true) => "done",
        (true, false) => "re-reading",
        (false, _) => "reading",
    }
}

/// The range table: one tab-separated row per range, `-` for an open bound.
fn range_table(ranges: &[RangeState]) -> String {
    let bound = |b: &Option<String>| b.clone().unwrap_or_else(|| "-".to_owned());
    let mut s =
        String::from("ranges:\nno\tlo\thi\trows\tchunks\tevicted\tfollowups\tgave up\tstate\n");
    for r in ranges {
        let _ = writeln!(
            s,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            r.spec.no,
            bound(&r.spec.lo),
            bound(&r.spec.hi),
            r.rows,
            r.chunks,
            r.evicted,
            r.followups.len(),
            r.gave_up,
            range_state(r)
        );
    }
    s
}

/// Follow-up keys waiting to be read again, over all ranges.
fn pending_followups(b: &Backfill) -> usize {
    b.ranges.iter().map(|r| r.followups.len()).sum()
}

fn describe(b: &Backfill, throttle: Option<&ThrottleView>) -> String {
    let mut s = String::new();
    let mut line = |key: &str, value: String| {
        let _ = writeln!(s, "{key}: {value}");
    };
    line("id", b.id.clone());
    line("source", b.source_id.to_string());
    line("table", format!("{}.{}", b.namespace, b.table));
    line("state", state_name(b.state).to_owned());
    line("filter", b.filter.clone().unwrap_or_else(|| "none".into()));
    line(
        "pipelines",
        b.pipelines
            .as_ref()
            .map_or_else(|| "all".to_owned(), |p| p.join(", ")),
    );
    line("initial", b.initial.clone().unwrap_or_else(|| "no".into()));
    line("key", key_text(b));
    line("rows", b.rows.to_string());
    line("chunks", b.chunks.to_string());
    line("evicted", b.evicted.to_string());
    line("followups", pending_followups(b).to_string());
    line("gave up", b.gave_up.to_string());
    line(
        "parallelism",
        b.parallelism
            .map_or_else(|| "default".to_owned(), |n| n.to_string()),
    );
    if let Some(throttle) = throttle {
        line("throttle", throttle_text(throttle));
    }
    line(
        "estimated_rows",
        b.estimated_rows
            .map_or_else(|| "unknown".to_owned(), |e| e.to_string()),
    );
    line(
        "progress",
        progress_percent(b).map_or_else(|| "unknown".to_owned(), |p| format!("{p:.1}%")),
    );
    line(
        "cursor",
        b.cursor
            .as_ref()
            .map_or_else(|| "none".to_owned(), |c| serde_json::json!(c).to_string()),
    );
    if let Some(error) = &b.error {
        line("error", error.clone());
    }
    if b.ranges.len() > 1 {
        s.push_str(&range_table(&b.ranges));
    }
    if !b.gave_up_keys.is_empty() {
        let shown = b.gave_up_keys.len() as u64;
        let heading = if shown < b.gave_up {
            format!("gave up keys (last {shown} of {})", b.gave_up)
        } else {
            "gave up keys".to_owned()
        };
        let _ = writeln!(s, "{heading}:");
        for key in &b.gave_up_keys {
            let parts: Vec<&str> = key.iter().map(|c| c.as_deref().unwrap_or("NULL")).collect();
            let _ = writeln!(s, "  ({})", parts.join(", "));
        }
    }
    let mut line = |key: &str, value: String| {
        let _ = writeln!(s, "{key}: {value}");
    };
    line("created", rfc3339(b.created_at));
    line("updated", rfc3339(b.updated_at));
    if let Some(finished) = b.finished_at {
        line("finished", rfc3339(finished));
    }
    s
}

fn range_json(r: &RangeState) -> serde_json::Value {
    serde_json::json!({
        "no": r.spec.no,
        "lo": r.spec.lo,
        "hi": r.spec.hi,
        "exhausted": r.exhausted,
        "rows": r.rows,
        "chunks": r.chunks,
        "evicted": r.evicted,
        "followups": r.followups.len(),
        "gave_up": r.gave_up,
    })
}

fn to_json(b: &Backfill) -> serde_json::Value {
    serde_json::json!({
        "id": b.id,
        "source": b.source_id.to_string(),
        "namespace": b.namespace,
        "table": b.table,
        "filter": b.filter,
        "pipelines": b.pipelines,
        "initial": b.initial,
        "state": state_name(b.state),
        "key": b.key,
        "key_source": b.key_source.map(KeySource::as_str),
        "key_columns": b.key_columns,
        "cursor": b.cursor,
        "rows": b.rows,
        "chunks": b.chunks,
        "evicted": b.evicted,
        "parallelism": b.parallelism,
        "ranges": b.ranges.iter().map(range_json).collect::<Vec<_>>(),
        "followups": pending_followups(b),
        "gave_up": {"count": b.gave_up, "recent_keys": b.gave_up_keys},
        "estimated_rows": b.estimated_rows,
        "progress_percent": progress_percent(b),
        "error": b.error,
        "created_at": b.created_at,
        "updated_at": b.updated_at,
        "finished_at": b.finished_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_core::backfill::{self as ops_new, ChunkDone, KeySource, RangeSpec, StartPlan};
    use walle_testkit::MemoryBackfills;

    fn sources() -> Vec<SourceInfo> {
        vec![
            SourceInfo {
                id: "pg".into(),
                pipelines: vec!["p1".into(), "p2".into()],
            },
            SourceInfo {
                id: "other".into(),
                pipelines: vec!["q".into()],
            },
        ]
    }

    fn start(tables: &[&str]) -> BackfillAction {
        BackfillAction::Start {
            source: "pg".into(),
            table: tables.iter().map(|t| (*t).to_owned()).collect(),
            filter: None,
            pipeline: Vec::new(),
            key: None,
            parallelism: None,
        }
    }

    async fn run(store: &MemoryBackfills, action: BackfillAction) -> String {
        let mut out = Vec::new();
        run_backfill(store, &sources(), action, &mut out)
            .await
            .expect("command succeeds");
        String::from_utf8(out).unwrap()
    }

    async fn fails(store: &MemoryBackfills, action: BackfillAction) -> BackfillCliError {
        let mut out = Vec::new();
        run_backfill(store, &sources(), action, &mut out)
            .await
            .expect_err("command fails")
    }

    #[tokio::test]
    async fn start_creates_one_per_table_and_prints_ids() {
        let store = MemoryBackfills::new();
        let out = run(
            &store,
            BackfillAction::Start {
                source: "pg".into(),
                table: vec!["public.orders".into(), "sales.items".into()],
                filter: Some("id > 5".into()),
                pipeline: vec!["p2".into()],
                key: Some(vec!["id".into()]),
                parallelism: Some(8),
            },
        )
        .await;
        assert_eq!(
            out,
            "bf-1\tpublic.orders\tpending\nbf-2\tsales.items\tpending\n"
        );
        let all = store.list(None, &[]).await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[1].namespace, "sales");
        assert_eq!(all[1].table, "items");
        assert_eq!(all[1].filter.as_deref(), Some("id > 5"));
        assert_eq!(all[1].pipelines, Some(vec!["p2".to_owned()]));
        assert_eq!(all[1].initial, None);
        assert_eq!(all[1].source_id, SourceId::from("pg"));
        assert_eq!(all[1].key, Some(vec!["id".to_owned()]));
        assert_eq!(all[1].parallelism, Some(8));
    }

    #[tokio::test]
    async fn start_rejects_parallelism_outside_1_to_64_naming_the_field() {
        let store = MemoryBackfills::new();
        for bad in [0, 65] {
            let action = BackfillAction::Start {
                source: "pg".into(),
                table: vec!["public.t".into()],
                filter: None,
                pipeline: Vec::new(),
                key: None,
                parallelism: Some(bad),
            };
            let err = fails(&store, action).await;
            assert!(
                matches!(err, BackfillCliError::Op(ops::OpError::BadParallelism(n)) if n == bad),
                "{bad}"
            );
            assert!(err.to_string().contains("parallelism"), "{err}");
        }
        assert!(store.list(None, &[]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn start_without_pipeline_targets_every_pipeline() {
        let store = MemoryBackfills::new();
        run(&store, start(&["public.orders"])).await;
        assert_eq!(store.get("bf-1").await.unwrap().unwrap().pipelines, None);
    }

    #[tokio::test]
    async fn start_rejects_unknown_source() {
        let store = MemoryBackfills::new();
        let action = BackfillAction::Start {
            source: "nope".into(),
            table: vec!["public.t".into()],
            filter: None,
            pipeline: Vec::new(),
            key: None,
            parallelism: None,
        };
        assert!(matches!(
            fails(&store, action).await,
            BackfillCliError::Op(ops::OpError::UnknownSource(s)) if s == "nope"
        ));
        assert!(store.list(None, &[]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn start_rejects_unknown_pipeline_target() {
        let store = MemoryBackfills::new();
        // `q` exists, but reads another source.
        for bad in ["ghost", "q"] {
            let action = BackfillAction::Start {
                source: "pg".into(),
                table: vec!["public.t".into()],
                filter: None,
                pipeline: vec!["p1".into(), bad.into()],
                key: None,
                parallelism: None,
            };
            assert!(matches!(
                fails(&store, action).await,
                BackfillCliError::Op(ops::OpError::UnknownPipeline { pipeline, .. }) if pipeline == bad
            ));
        }
        assert!(store.list(None, &[]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn start_rejects_bad_table_names_before_creating_any() {
        let store = MemoryBackfills::new();
        for bad in ["orders", ".orders", "public.", "a.b.c", ""] {
            let err = fails(&store, start(&["public.ok", bad])).await;
            assert!(
                matches!(err, BackfillCliError::Op(ops::OpError::BadTable(t)) if t == bad),
                "{bad}"
            );
        }
        assert!(matches!(
            fails(&store, start(&["public.a", "public.a"])).await,
            BackfillCliError::Op(ops::OpError::DuplicateTable(_))
        ));
        assert!(store.list(None, &[]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn status_prints_progress() {
        let store = MemoryBackfills::new();
        run(&store, start(&["public.orders"])).await;
        let plan = StartPlan {
            key_source: KeySource::PrimaryKey,
            key_columns: Vec::new(),
            ranges: vec![RangeSpec {
                no: 0,
                lo: None,
                hi: None,
            }],
        };
        store.start("bf-1", Some(200), plan, None).await.unwrap();
        store
            .chunk_done(
                "bf-1",
                0,
                ChunkDone {
                    cursor: Some(vec![Some("50".into())]),
                    rows: 50,
                    evicted: 3,
                    last: false,
                    requeue: Vec::new(),
                    settled: Vec::new(),
                    gave_up: 0,
                    gave_up_keys: Vec::new(),
                },
                None,
            )
            .await
            .unwrap();
        let out = run(
            &store,
            BackfillAction::Status {
                id: "bf-1".into(),
                json: false,
            },
        )
        .await;
        for expected in [
            "id: bf-1\n",
            "source: pg\n",
            "table: public.orders\n",
            "state: running\n",
            "rows: 50\n",
            "chunks: 1\n",
            "evicted: 3\n",
            "gave up: 0\n",
            "estimated_rows: 200\n",
            "progress: 25.0%\n",
            "cursor: [\"50\"]\n",
            "pipelines: all\n",
        ] {
            assert!(out.contains(expected), "missing {expected:?} in\n{out}");
        }
        assert!(!out.contains("error:"), "{out}");
        assert!(!out.contains("finished:"), "{out}");
        assert!(!out.contains("gave up keys"), "{out}");

        let json = run(
            &store,
            BackfillAction::Status {
                id: "bf-1".into(),
                json: true,
            },
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["progress_percent"], 25.0);
        assert_eq!(v["state"], "running");
        assert_eq!(
            v["gave_up"],
            serde_json::json!({"count": 0, "recent_keys": []})
        );
    }

    /// A backfill of two ranges prints a table of them, and the source's throttle line; one range
    /// prints neither table nor throttle line (nothing recorded).
    #[tokio::test]
    async fn status_prints_ranges() {
        use walle_core::backfill::{FollowUp, ThrottleMode, ThrottleView};

        let store = MemoryBackfills::new();
        run(&store, start(&["public.orders", "public.items"])).await;
        let plan = |ranges: Vec<(Option<&str>, Option<&str>)>| StartPlan {
            key_source: KeySource::PrimaryKey,
            key_columns: vec!["id".into()],
            ranges: ranges
                .into_iter()
                .enumerate()
                .map(|(no, (lo, hi))| RangeSpec {
                    no: no as u32,
                    lo: lo.map(Into::into),
                    hi: hi.map(Into::into),
                })
                .collect(),
        };
        store
            .start(
                "bf-1",
                Some(2000),
                plan(vec![(None, Some("1000")), (Some("1000"), None)]),
                None,
            )
            .await
            .unwrap();
        store
            .start("bf-2", Some(10), plan(vec![(None, None)]), None)
            .await
            .unwrap();
        let chunk = |cursor: &str, rows, last, requeue: Vec<FollowUp>| ChunkDone {
            cursor: Some(vec![Some(cursor.into())]),
            rows,
            evicted: 2,
            last,
            requeue,
            settled: Vec::new(),
            gave_up: 0,
            gave_up_keys: Vec::new(),
        };
        let follow = FollowUp {
            key: vec![Some("17".into())],
            attempts: 1,
        };
        store
            .chunk_done("bf-1", 0, chunk("999", 900, true, vec![follow]), None)
            .await
            .unwrap();
        store
            .chunk_done("bf-1", 1, chunk("1500", 500, false, Vec::new()), None)
            .await
            .unwrap();
        let status = |id: &str, json| BackfillAction::Status {
            id: id.into(),
            json,
        };

        let out = run(&store, status("bf-1", false)).await;
        assert!(out.contains("parallelism: default\n"), "{out}");
        assert!(out.contains("followups: 1\n"), "{out}");
        assert!(
            out.contains(
                "ranges:\n\
                 no\tlo\thi\trows\tchunks\tevicted\tfollowups\tgave up\tstate\n\
                 0\t-\t1000\t900\t1\t2\t1\t0\tre-reading\n\
                 1\t1000\t-\t500\t1\t2\t0\t0\treading\n"
            ),
            "{out}"
        );
        // No throttle recorded yet, and a single range has no table.
        assert!(!out.contains("throttle:"), "{out}");
        let single = run(&store, status("bf-2", false)).await;
        assert!(!single.contains("ranges:"), "{single}");

        let throttle = |state, reasons: &[&str], limit| ThrottleView {
            state,
            reasons: reasons.iter().map(|r| (*r).to_owned()).collect(),
            limit,
            max: 4,
            updated_at: 0,
        };
        let source = SourceId::from("pg");
        store
            .record_throttle(&source, &throttle(ThrottleMode::Running, &[], 4), None)
            .await
            .unwrap();
        assert!(
            run(&store, status("bf-1", false))
                .await
                .contains("throttle: running (4 of 4 reads)\n")
        );
        store
            .record_throttle(
                &source,
                &throttle(ThrottleMode::Throttled, &["slot_lag"], 2),
                None,
            )
            .await
            .unwrap();
        assert!(
            run(&store, status("bf-2", false))
                .await
                .contains("throttle: throttled by slot_lag (2 of 4 reads)\n")
        );
        store
            .record_throttle(
                &source,
                &throttle(ThrottleMode::Paused, &["log_blocked", "source_load"], 0),
                None,
            )
            .await
            .unwrap();
        assert!(
            run(&store, status("bf-1", false))
                .await
                .contains("throttle: paused by log_blocked, source_load (0 of 4 reads)\n")
        );

        let v: serde_json::Value =
            serde_json::from_str(&run(&store, status("bf-1", true)).await).unwrap();
        assert_eq!(v["parallelism"], serde_json::Value::Null);
        assert_eq!(v["followups"], 1);
        assert_eq!(v["ranges"].as_array().unwrap().len(), 2);
        assert_eq!(
            v["ranges"][0],
            serde_json::json!({"no": 0, "lo": null, "hi": "1000", "exhausted": true, "rows": 900,
                "chunks": 1, "evicted": 2, "followups": 1, "gave_up": 0})
        );
        assert_eq!(v["throttle"]["state"], "paused");
        assert_eq!(
            v["throttle"]["reasons"],
            serde_json::json!(["log_blocked", "source_load"])
        );
        assert_eq!(
            (
                v["throttle"]["limit"].as_u64(),
                v["throttle"]["max"].as_u64()
            ),
            (Some(0), Some(4))
        );
    }

    #[tokio::test]
    async fn status_lists_the_given_up_keys_and_notes_truncation() {
        let store = MemoryBackfills::new();
        run(&store, start(&["public.orders"])).await;
        let plan = StartPlan {
            key_source: KeySource::PrimaryKey,
            key_columns: Vec::new(),
            ranges: vec![RangeSpec {
                no: 0,
                lo: None,
                hi: None,
            }],
        };
        store.start("bf-1", Some(200), plan, None).await.unwrap();
        let chunk = |keys: Vec<Vec<Option<String>>>| ChunkDone {
            cursor: None,
            rows: 0,
            evicted: 0,
            last: false,
            requeue: Vec::new(),
            settled: Vec::new(),
            gave_up: keys.len() as u64,
            gave_up_keys: keys,
        };
        store
            .chunk_done(
                "bf-1",
                0,
                chunk(vec![vec![Some("7".into())], vec![Some("ada".into()), None]]),
                None,
            )
            .await
            .unwrap();
        let status = |json| BackfillAction::Status {
            id: "bf-1".into(),
            json,
        };
        let out = run(&store, status(false)).await;
        assert!(out.contains("gave up: 2\n"), "{out}");
        assert!(
            out.contains("gave up keys:\n  (7)\n  (ada, NULL)\n"),
            "{out}"
        );

        // 120 more: the list holds the last 100 and says so.
        let many: Vec<_> = (0..120).map(|i| vec![Some(format!("k{i}"))]).collect();
        store
            .chunk_done("bf-1", 0, chunk(many), None)
            .await
            .unwrap();
        let out = run(&store, status(false)).await;
        assert!(out.contains("gave up: 122\n"), "{out}");
        assert!(out.contains("gave up keys (last 100 of 122):\n"), "{out}");
        assert!(
            out.ends_with("  (k119)\n") || out.contains("  (k119)\n"),
            "{out}"
        );
        assert!(!out.contains("(ada, NULL)"), "{out}");

        let v: serde_json::Value = serde_json::from_str(&run(&store, status(true)).await).unwrap();
        assert_eq!(v["gave_up"]["count"], 122);
        assert_eq!(v["gave_up"]["recent_keys"].as_array().unwrap().len(), 100);
        assert_eq!(v["gave_up"]["recent_keys"][99], serde_json::json!(["k119"]));
    }

    #[tokio::test]
    async fn status_of_failed_backfill_shows_the_error_and_unknown_id_is_an_error() {
        let store = MemoryBackfills::new();
        run(&store, start(&["public.orders"])).await;
        store.fail("bf-1", "no primary key", None).await.unwrap();
        let out = run(
            &store,
            BackfillAction::Status {
                id: "bf-1".into(),
                json: false,
            },
        )
        .await;
        assert!(out.contains("state: failed\n"), "{out}");
        assert!(out.contains("error: no primary key\n"), "{out}");
        assert!(out.contains("progress: unknown\n"), "{out}");
        assert!(out.contains("finished: "), "{out}");
        assert!(matches!(
            fails(
                &store,
                BackfillAction::Status {
                    id: "bf-9".into(),
                    json: false
                }
            )
            .await,
            BackfillCliError::Store(BackfillError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn cancel_of_finished_backfill_is_an_error() {
        let store = MemoryBackfills::new();
        run(&store, start(&["public.a", "public.b"])).await;
        let out = run(&store, BackfillAction::Cancel { id: "bf-1".into() }).await;
        assert_eq!(out, "bf-1\tcancelled\n");
        // Already terminal: cancelled, and failed.
        store.fail("bf-2", "boom", None).await.unwrap();
        for id in ["bf-1", "bf-2"] {
            assert!(matches!(
                fails(&store, BackfillAction::Cancel { id: id.into() }).await,
                BackfillCliError::Store(BackfillError::InvalidTransition { .. })
            ));
        }
    }

    #[tokio::test]
    async fn list_filters_and_json_is_an_array() {
        let store = MemoryBackfills::new();
        run(&store, start(&["public.a", "public.b"])).await;
        store.cancel("bf-2").await.unwrap();

        let all = run(
            &store,
            BackfillAction::List {
                source: Some("pg".into()),
                state: Vec::new(),
                json: false,
            },
        )
        .await;
        assert_eq!(
            all,
            "bf-1\tpg\tpublic.a\tpending\t0\nbf-2\tpg\tpublic.b\tcancelled\t0\n"
        );

        let json = run(
            &store,
            BackfillAction::List {
                source: None,
                state: vec![StateArg::Pending, StateArg::Failed],
                json: true,
            },
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let items = v.as_array().expect("an array");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["id"], "bf-1");
        assert_eq!(items[0]["state"], "pending");

        let empty = run(
            &store,
            BackfillAction::List {
                source: None,
                state: vec![StateArg::Completed],
                json: true,
            },
        )
        .await;
        assert_eq!(empty, "[]\n");

        assert!(matches!(
            fails(
                &store,
                BackfillAction::List {
                    source: Some("nope".into()),
                    state: Vec::new(),
                    json: false
                }
            )
            .await,
            BackfillCliError::Op(ops::OpError::UnknownSource(_))
        ));
    }

    /// Fails the `n`th `create` (from 1) and delegates everything else.
    struct FailingCreate {
        inner: MemoryBackfills,
        fail_on: usize,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl BackfillStore for FailingCreate {
        async fn create(&self, new: ops_new::NewBackfill) -> Result<Backfill, BackfillError> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if n == self.fail_on {
                return Err(BackfillError::Backend("boom".into()));
            }
            self.inner.create(new).await
        }
        async fn create_initial(
            &self,
            source: &SourceId,
            initial: &str,
            pipelines: Option<Vec<String>>,
            tables: Vec<(String, String)>,
        ) -> Result<Vec<Backfill>, BackfillError> {
            self.inner
                .create_initial(source, initial, pipelines, tables)
                .await
        }
        async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError> {
            self.inner.get(id).await
        }
        async fn list(
            &self,
            source: Option<&SourceId>,
            states: &[BackfillState],
        ) -> Result<Vec<Backfill>, BackfillError> {
            self.inner.list(source, states).await
        }
        async fn start(
            &self,
            id: &str,
            e: Option<u64>,
            plan: StartPlan,
            fence: Option<&walle_core::log::WriterLease>,
        ) -> Result<Backfill, BackfillError> {
            self.inner.start(id, e, plan, fence).await
        }
        async fn chunk_done(
            &self,
            id: &str,
            range: u32,
            d: ChunkDone,
            fence: Option<&walle_core::log::WriterLease>,
        ) -> Result<Backfill, BackfillError> {
            self.inner.chunk_done(id, range, d, fence).await
        }
        async fn record_key(
            &self,
            id: &str,
            key_source: walle_core::backfill::KeySource,
            key_columns: Vec<String>,
            fence: Option<&walle_core::log::WriterLease>,
        ) -> Result<Backfill, BackfillError> {
            self.inner
                .record_key(id, key_source, key_columns, fence)
                .await
        }
        async fn note_error(
            &self,
            id: &str,
            e: &str,
            fence: Option<&walle_core::log::WriterLease>,
        ) -> Result<Backfill, BackfillError> {
            self.inner.note_error(id, e, fence).await
        }
        async fn fail(
            &self,
            id: &str,
            e: &str,
            fence: Option<&walle_core::log::WriterLease>,
        ) -> Result<Backfill, BackfillError> {
            self.inner.fail(id, e, fence).await
        }
        async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError> {
            self.inner.cancel(id).await
        }
        async fn record_throttle(
            &self,
            source: &SourceId,
            view: &walle_core::backfill::ThrottleView,
            fence: Option<&walle_core::log::WriterLease>,
        ) -> Result<(), BackfillError> {
            self.inner.record_throttle(source, view, fence).await
        }
        async fn throttle(
            &self,
            source: &SourceId,
        ) -> Result<Option<walle_core::backfill::ThrottleView>, BackfillError> {
            self.inner.throttle(source).await
        }
    }

    #[tokio::test]
    async fn store_failure_part_way_prints_the_created_ones_then_errors() {
        let store = FailingCreate {
            inner: MemoryBackfills::new(),
            fail_on: 2,
            calls: 0.into(),
        };
        let mut out = Vec::new();
        let err = run_backfill(
            &store,
            &sources(),
            start(&["public.a", "public.b", "public.c"]),
            &mut out,
        )
        .await
        .expect_err("the second create fails");
        assert!(matches!(
            err,
            BackfillCliError::Store(BackfillError::Backend(_))
        ));
        assert_eq!(String::from_utf8(out).unwrap(), "bf-1\tpublic.a\tpending\n");
    }
}
