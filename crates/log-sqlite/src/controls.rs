//! `ControlStore` on SQLite (table `pipeline_controls`, migration `0003_stores.sql`) and the
//! per-process [`SqliteControlWatcher`] that turns it into [`PauseGate`]s (D19), ported from
//! `PgControls` and `ControlWatcher`.
//!
//! **Changes.** [`SqliteControls::set_paused`] upserts the row in one `BEGIN IMMEDIATE`
//! transaction and signals [`CONTROLS_KEY`] on the database's in-process notifier after the
//! commit, so a watcher never hears of a change before it can read it.
//!
//! **Watching.** [`SqliteControls::watch`] subscribes to the notifier, reads every row once, then
//! keeps one `watch` channel per pipeline current: it re-reads every row
//! ([`ControlStore::all`]) on every notification and every `poll`. A change written by another
//! process on the file (a CLI command beside `walle run`) sends no in-process signal and is
//! applied by the poll. The notification carries nothing: any signal triggers a full re-read.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle_core::control::{ControlError, ControlStore, PauseGate, PipelineControl};

use crate::db::SqliteDb;
use crate::log::{BEGIN, now_micros};

/// The [`Notifier`](crate::Notifier) key controls signal (the reserved [`u32::MAX`]).
pub const CONTROLS_KEY: u32 = u32::MAX;

/// SQLite-backed `ControlStore`.
#[derive(Clone, Debug)]
pub struct SqliteControls {
    db: SqliteDb,
}

impl SqliteControls {
    /// Use an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteControls { db }
    }

    /// Start watching the pause state of `pipelines` until `shutdown` fires (see the module
    /// docs). Returns once every row has been read once, so a pipeline paused before the start
    /// is paused in its first [`SqliteControlWatcher::gate`].
    pub async fn watch(
        &self,
        pipelines: &[String],
        poll: Duration,
        shutdown: CancellationToken,
    ) -> Result<SqliteControlWatcher, ControlError> {
        self.watch_with(pipelines, poll, shutdown, std::future::ready(()))
            .await
    }

    /// [`watch`](Self::watch), awaiting `after_first_read` once the first read has returned its
    /// rows and before they are applied: a change committed and signalled there is not in the
    /// rows, so only the signal can deliver it (a seam for tests).
    async fn watch_with(
        &self,
        pipelines: &[String],
        poll: Duration,
        shutdown: CancellationToken,
        after_first_read: impl Future<Output = ()>,
    ) -> Result<SqliteControlWatcher, ControlError> {
        // Subscribe before the first read, so no change after it goes unnoticed.
        // A fresh receiver ignores earlier notifications; one sent while the first read is in
        // flight stays pending and costs one redundant re-read, never a lost change.
        let signals = self.db.notifier().subscribe(CONTROLS_KEY);
        let channels = Arc::new(Channels {
            gates: pipelines
                .iter()
                .map(|p| (p.clone(), watch::Sender::new(false)))
                .collect(),
            observed: watch::Sender::new(pipelines.iter().map(|p| (p.clone(), false)).collect()),
        });
        let rows = self.all().await?;
        after_first_read.await;
        channels.apply(&rows);

        let task = tokio::spawn(refresh_loop(
            self.clone(),
            Arc::clone(&channels),
            signals,
            poll,
            shutdown,
        ));
        Ok(SqliteControlWatcher { channels, task })
    }
}

/// The pause state of the pipelines of one process, kept current from `pipeline_controls`.
/// Dropping it stops the watching; gates taken from it then keep their last state.
pub struct SqliteControlWatcher {
    channels: Arc<Channels>,
    task: JoinHandle<()>,
}

/// One gate channel per watched pipeline, and every pipeline's state in one map.
struct Channels {
    gates: BTreeMap<String, watch::Sender<bool>>,
    observed: watch::Sender<BTreeMap<String, bool>>,
}

impl SqliteControlWatcher {
    /// The gate of `pipeline`; [`PauseGate::never`] for a pipeline it was not asked to watch.
    pub fn gate(&self, pipeline: &str) -> PauseGate {
        self.channels
            .gates
            .get(pipeline)
            .map_or_else(PauseGate::never, |sender| {
                PauseGate::new(sender.subscribe())
            })
    }

    /// Every watched pipeline and whether it is paused now, as its gates see it.
    pub fn observed(&self) -> BTreeMap<String, bool> {
        self.channels.observed.borrow().clone()
    }

    /// [`SqliteControlWatcher::observed`], marked changed whenever a pipeline is paused or
    /// resumed.
    pub fn subscribe(&self) -> watch::Receiver<BTreeMap<String, bool>> {
        self.channels.observed.subscribe()
    }
}

impl Drop for SqliteControlWatcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Channels {
    /// Sets each watched pipeline's state from `rows`; a pipeline without a row is not paused.
    fn apply(&self, rows: &[PipelineControl]) {
        let mut any = false;
        for (pipeline, sender) in &self.gates {
            let row = rows.iter().find(|r| &r.pipeline == pipeline);
            let paused = row.is_some_and(|r| r.paused);
            let changed = sender.send_if_modified(|current| {
                let changed = *current != paused;
                *current = paused;
                changed
            });
            if changed {
                any = true;
                let by = row.map_or("", |r| r.changed_by.as_str());
                match paused {
                    true => tracing::info!(pipeline, by, "pipeline paused"),
                    false => tracing::info!(pipeline, by, "pipeline resumed"),
                }
            }
        }
        if any {
            self.observed.send_replace(
                self.gates
                    .iter()
                    .map(|(pipeline, sender)| (pipeline.clone(), *sender.borrow()))
                    .collect(),
            );
        }
    }
}

/// Re-reads every row when signalled and every `poll`, until `shutdown`.
async fn refresh_loop(
    store: SqliteControls,
    channels: Arc<Channels>,
    mut signals: watch::Receiver<u64>,
    poll: Duration,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(poll);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick is immediate, and `watch` has just read.
    ticker.tick().await;
    let mut failing = false;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticker.tick() => {}
            // The notifier lives as long as the database handle this task owns.
            _ = signals.changed() => {}
        }
        let rows = tokio::select! {
            () = shutdown.cancelled() => return,
            rows = store.all() => rows,
        };
        match rows {
            Ok(rows) => {
                if std::mem::take(&mut failing) {
                    tracing::info!("pipeline controls are readable again");
                }
                channels.apply(&rows);
            }
            Err(error) if !failing => {
                failing = true;
                tracing::warn!(%error, "cannot read the pipeline controls; keeping the last state");
            }
            Err(_) => {}
        }
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> ControlError {
    ControlError::Backend(Box::new(e))
}

/// The selected columns.
macro_rules! columns {
    () => {
        "pipeline, paused, reason, changed_by, changed_at"
    };
}

fn control_row(row: &SqliteRow) -> Result<PipelineControl, ControlError> {
    Ok(PipelineControl {
        pipeline: row.try_get("pipeline").map_err(backend)?,
        paused: row.try_get("paused").map_err(backend)?,
        reason: row.try_get("reason").map_err(backend)?,
        changed_by: row.try_get("changed_by").map_err(backend)?,
        changed_at: row.try_get("changed_at").map_err(backend)?,
    })
}

#[async_trait]
impl ControlStore for SqliteControls {
    async fn set_paused(
        &self,
        pipeline: &str,
        paused: bool,
        reason: Option<&str>,
        by: &str,
    ) -> Result<PipelineControl, ControlError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let row = sqlx::query(concat!(
            "INSERT INTO pipeline_controls (pipeline, paused, reason, changed_by, changed_at) \
             VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT (pipeline) DO UPDATE SET \
                 paused = excluded.paused, reason = excluded.reason, \
                 changed_by = excluded.changed_by, changed_at = excluded.changed_at \
             RETURNING ",
            columns!()
        ))
        .bind(pipeline)
        .bind(paused)
        .bind(reason)
        .bind(by)
        .bind(now_micros())
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let control = control_row(&row)?;
        tx.commit().await.map_err(backend)?;
        // After the commit, so a woken watcher finds the row.
        self.db.notifier().notify(CONTROLS_KEY);
        Ok(control)
    }

    async fn get(&self, pipeline: &str) -> Result<Option<PipelineControl>, ControlError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM pipeline_controls WHERE pipeline = ?1"
        ))
        .bind(pipeline)
        .fetch_optional(self.db.reader())
        .await
        .map_err(backend)?
        .as_ref()
        .map(control_row)
        .transpose()
    }

    async fn all(&self) -> Result<Vec<PipelineControl>, ControlError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM pipeline_controls ORDER BY pipeline"
        ))
        .fetch_all(self.db.reader())
        .await
        .map_err(backend)?
        .iter()
        .map(control_row)
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OpenOptions, SqliteUrl, migrations};

    /// A change committed and signalled after the first read returned its rows (so not in them) must be
    /// applied by the signal, not left for the next poll (an hour away here).
    #[tokio::test]
    async fn a_set_between_the_first_read_and_the_wait_is_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let url = SqliteUrl {
            path: dir.path().join("walle.db"),
        };
        let db = SqliteDb::open(
            &url,
            OpenOptions {
                create: true,
                readers: 2,
            },
        )
        .await
        .unwrap();
        migrations::apply(&db).await.unwrap();
        let store = SqliteControls::new(db);
        let shutdown = CancellationToken::new();
        let watcher = store
            .watch_with(
                &["orders".to_owned()],
                Duration::from_secs(3600),
                shutdown.clone(),
                async {
                    store.set_paused("orders", true, None, "a").await.unwrap();
                },
            )
            .await
            .unwrap();
        let gate = watcher.gate("orders");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while !gate.is_paused() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the change signalled during the first read was lost"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        shutdown.cancel();
    }
}
