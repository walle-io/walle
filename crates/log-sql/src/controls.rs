//! `ControlStore` on Postgres, in schema `walle` of walle's system DB (table
//! `walle.pipeline_controls`, migration `0013_pipeline_controls.sql`), and the per-process
//! [`ControlWatcher`] that turns it into [`PauseGate`]s (D19).
//!
//! **Changes.** [`PgControls::set_paused`] upserts the row and sends
//! `NOTIFY walle_control, '<pipeline>'` in the same transaction, so a watcher never hears of a
//! change before it can read it.
//!
//! **Watching.** [`PgControls::watch`] holds one `LISTEN walle_control` connection of its own
//! (outside the store's pool, `application_name` `walle-control-listener`) and keeps one
//! `watch` channel per pipeline. It re-reads every row ([`ControlStore::all`]) on start, on
//! every notification, after its listener reconnects, and every `poll`. The payload is not
//! trusted for anything: any notification triggers a full re-read, so a lost or coalesced one
//! costs nothing but the wait for the next poll.
//!
//! **Reconnects.** Like the log's listener, a lost connection loses the notifications sent
//! meanwhile. Unlike it, the watcher reconnects explicitly: after a lost connection or any
//! listener error it drops the listener and builds a new one (`LISTEN` on a new connection,
//! retried every second), so it knows when its LISTEN is back and re-reads right after; a change
//! made while it was down is then applied at once instead of at the next poll.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgListener, PgPool, PgPoolOptions, PgRow};
use sqlx::{Connection, Row};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle_core::control::{ControlError, ControlStore, PauseGate, PipelineControl};

use crate::postgres::migrate;

/// `LISTEN`/`NOTIFY` channel; the payload is the pipeline id (informational only).
pub const CONTROL_CHANNEL: &str = "walle_control";
/// `application_name` of the watcher's listener connection.
pub const LISTENER_APPLICATION: &str = "walle-control-listener";
/// How long the listener waits between reconnect attempts, and after an error.
const RETRY: Duration = Duration::from_secs(1);

/// Postgres-backed `ControlStore`.
pub struct PgControls {
    pool: PgPool,
}

impl PgControls {
    /// Use an existing pool and apply walle's migrations if they are not applied yet. The
    /// pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgControls, ControlError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgControls { pool })
    }

    /// Start watching the pause state of `pipelines` until `shutdown` fires (see the module
    /// docs). Returns once the LISTEN is up and every row has been read once, so a pipeline
    /// paused before the start is paused in its first [`ControlWatcher::gate`].
    pub async fn watch(
        &self,
        pipelines: &[String],
        poll: Duration,
        shutdown: CancellationToken,
    ) -> Result<ControlWatcher, ControlError> {
        let options: PgConnectOptions = (*self.pool.connect_options())
            .clone()
            .application_name(LISTENER_APPLICATION);
        // One connection, never retired: PgListener reconnects through this pool.
        let listener_pool = PgPoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .connect_lazy_with(options);
        // Listen before the first read, so no change after it goes unnoticed.
        let listener = new_listener(&listener_pool).await.map_err(backend)?;

        let channels = Arc::new(Channels {
            gates: pipelines
                .iter()
                .map(|p| (p.clone(), watch::Sender::new(false)))
                .collect(),
            observed: watch::Sender::new(pipelines.iter().map(|p| (p.clone(), false)).collect()),
        });
        let rows = self.all().await?;
        channels.apply(&rows);

        let wake = Arc::new(Notify::new());
        let listening = tokio::spawn(listen(
            listener,
            listener_pool,
            Arc::clone(&wake),
            shutdown.clone(),
        ));
        let refreshing = tokio::spawn(refresh_loop(
            self.pool.clone(),
            Arc::clone(&channels),
            wake,
            poll,
            shutdown,
        ));
        Ok(ControlWatcher {
            channels,
            tasks: [listening, refreshing],
        })
    }
}

/// The pause state of the pipelines of one process, kept current from `walle.pipeline_controls`.
/// Dropping it stops the watching; gates taken from it then keep their last state.
pub struct ControlWatcher {
    channels: Arc<Channels>,
    tasks: [JoinHandle<()>; 2],
}

/// One gate channel per watched pipeline, and every pipeline's state in one map.
struct Channels {
    gates: BTreeMap<String, watch::Sender<bool>>,
    observed: watch::Sender<BTreeMap<String, bool>>,
}

impl ControlWatcher {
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

    /// [`ControlWatcher::observed`], marked changed whenever a pipeline is paused or resumed.
    pub fn subscribe(&self) -> watch::Receiver<BTreeMap<String, bool>> {
        self.channels.observed.subscribe()
    }
}

impl Drop for ControlWatcher {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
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

/// Re-reads every row when woken and every `poll`, until `shutdown`.
async fn refresh_loop(
    pool: PgPool,
    channels: Arc<Channels>,
    wake: Arc<Notify>,
    poll: Duration,
    shutdown: CancellationToken,
) {
    let store = PgControls { pool };
    let mut ticker = tokio::time::interval(poll);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick is immediate, and `watch` has just read.
    ticker.tick().await;
    let mut failing = false;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticker.tick() => {}
            () = wake.notified() => {}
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

/// Wakes the refresher on every notification and once a new listener is up after a lost
/// connection or an error, until `shutdown`.
async fn listen(
    mut listener: PgListener,
    pool: PgPool,
    wake: Arc<Notify>,
    shutdown: CancellationToken,
) {
    loop {
        let received = tokio::select! {
            () = shutdown.cancelled() => return,
            received = listener.try_recv() => received,
        };
        match received {
            Ok(Some(_)) => {
                wake.notify_one();
                continue;
            }
            Ok(None) => {
                tracing::warn!("pipeline control listener lost its connection; reconnecting");
            }
            Err(error) => {
                tracing::warn!(%error, "pipeline control listener error; reconnecting");
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(RETRY) => {}
                }
            }
        }
        // Dropped first: it may still hold the pool's only connection.
        drop(listener);
        listener = tokio::select! {
            () = shutdown.cancelled() => return,
            fresh = reconnect(&pool) => fresh,
        };
        // Notifications sent while it was down are lost: re-read now.
        wake.notify_one();
    }
}

/// A listener on `pool` with `LISTEN walle_control` done.
async fn new_listener(pool: &PgPool) -> Result<PgListener, sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    // Reconnects are explicit ([`reconnect`]), so the watcher knows when to re-read.
    listener.eager_reconnect(false);
    listener.ignore_pool_close_event(true);
    listener.listen(CONTROL_CHANNEL).await?;
    Ok(listener)
}

/// A fresh listener, retried every [`RETRY`]. Each attempt starts from a new `PgListener`: one
/// whose `LISTEN` failed may keep a dead connection, on which every later attempt would fail.
async fn reconnect(pool: &PgPool) -> PgListener {
    let mut warned = false;
    loop {
        match new_listener(pool).await {
            Ok(listener) => {
                tracing::info!("pipeline control listener reconnected");
                return listener;
            }
            Err(error) if !warned => {
                warned = true;
                tracing::warn!(%error, "pipeline control listener cannot reconnect; retrying");
            }
            Err(_) => {}
        }
        tokio::time::sleep(RETRY).await;
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> ControlError {
    ControlError::Backend(Box::new(e))
}

/// The selected columns, with `changed_at` as unix microseconds.
macro_rules! columns {
    () => {
        "pipeline, paused, reason, changed_by, \
         (extract(epoch FROM changed_at) * 1000000)::int8 AS changed_at"
    };
}

fn control_row(row: &PgRow) -> Result<PipelineControl, ControlError> {
    Ok(PipelineControl {
        pipeline: row.try_get("pipeline").map_err(backend)?,
        paused: row.try_get("paused").map_err(backend)?,
        reason: row.try_get("reason").map_err(backend)?,
        changed_by: row.try_get("changed_by").map_err(backend)?,
        changed_at: row.try_get("changed_at").map_err(backend)?,
    })
}

#[async_trait]
impl ControlStore for PgControls {
    async fn set_paused(
        &self,
        pipeline: &str,
        paused: bool,
        reason: Option<&str>,
        by: &str,
    ) -> Result<PipelineControl, ControlError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let row = sqlx::query(concat!(
            "INSERT INTO walle.pipeline_controls (pipeline, paused, reason, changed_by) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (pipeline) DO UPDATE SET \
                 paused = excluded.paused, reason = excluded.reason, \
                 changed_by = excluded.changed_by, changed_at = now() \
             RETURNING ",
            columns!()
        ))
        .bind(pipeline)
        .bind(paused)
        .bind(reason)
        .bind(by)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(CONTROL_CHANNEL)
            .bind(pipeline)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        control_row(&row)
    }

    async fn get(&self, pipeline: &str) -> Result<Option<PipelineControl>, ControlError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.pipeline_controls WHERE pipeline = $1"
        ))
        .bind(pipeline)
        .fetch_optional(&self.pool)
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
            " FROM walle.pipeline_controls ORDER BY pipeline"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .iter()
        .map(control_row)
        .collect()
    }
}
