//! `LogNamespaces` for [`PgLog`] and its views, [`PgNamespace`] (decisions N1, N2, N13, N14).
//! Physical and logical partitions, the frozen shared range and the locks are in the module docs
//! of `postgres.rs` ("Namespaces", "Lock order").

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;
use walle_core::Change;
use walle_core::SourceId;
use walle_core::log::{
    AppendObserver, AppendPhase, ConsumerGroup, ConsumerLease, Deleted, Floor, LogEntry, LogError,
    LogIdentity, LogNamespaces, LogStore, Namespace, Offset, OffsetRange, OldestRetained,
    SHARED_NAMESPACE, WriterLease,
};
use walle_core::retention::LimitKind;

use crate::postgres::{
    BEGIN, Dedupe, EPOCH_LOCK_CLASS, FALLBACK_POLL, INIT_LOCK_KEY, Inner, PgLog, backend,
    epoch_param, fenced, offset, offset_param, position_text, skip_replayed, truncated,
};

/// The start of a stream (module docs of `postgres.rs`, "Namespaces"), given its two `log_starts`
/// rows, `s` (the shared partition's) and `n` (the namespace's), and `E_i` as `$e`: the shared
/// start while the shared partition holds entries and the namespace's partition starts at `E_i`,
/// else the namespace's (a namespace trimmed above `E_i` leaves a gap no stream crosses). The one
/// definition every statement that needs a stream's start uses.
macro_rules! stream_start {
    ($e:literal) => {
        concat!(
            "CASE WHEN s.start_offset < ",
            $e,
            " AND n.start_offset = ",
            $e,
            " THEN s.start_offset ELSE n.start_offset END"
        )
    };
}
pub(crate) use stream_start;

/// CTEs `s` and `n`: the stream's two `log_starts` rows (`$2` its logical, `$6` its physical
/// partition), read `FOR SHARE`: the shared one first (`s`, whose row is locked before `n`'s join
/// can produce a row to lock), then the namespace's.
macro_rules! lock_stream_starts {
    () => {
        "s AS MATERIALIZED ( \
             SELECT start_offset FROM walle.log_starts WHERE partition = $2 FOR SHARE), \
         n AS MATERIALIZED ( \
             SELECT l.start_offset FROM walle.log_starts l, s \
             WHERE l.partition = $6 FOR SHARE OF l)"
    };
}

/// The row of [`LogStore::oldest`]: the stream's start and the append time there, what the trims of
/// its two partitions recorded, and the newest append time left in a shared partition that the
/// stream does not reach.
#[derive(sqlx::FromRow)]
struct OldestRow {
    start: i64,
    append_us: Option<i64>,
    shared_start: i64,
    shared_trimmed_to: Option<i64>,
    shared_newest: Option<i64>,
    shared_unrecorded: Option<i64>,
    own_start: i64,
    own_trimmed_to: Option<i64>,
    own_newest: Option<i64>,
    own_unrecorded: Option<i64>,
    unreachable: Option<i64>,
}

/// The view of one namespace of a [`PgLog`]: its logical partitions, each the frozen shared
/// partition up to its end `E_i`, then the namespace's own physical partition (decision N2).
/// Created by [`LogNamespaces::open`]; shares the root's pools, wakeups and epoch cache.
pub struct PgNamespace {
    inner: Arc<Inner>,
    observer: Option<Arc<dyn AppendObserver>>,
    ns: Namespace,
    /// Per logical partition: `(E_i, end_byte)` of the shared range (`log_legacy`), loaded at
    /// `open`; the shared range never changes after migration 0017.
    shared: Arc<[(i64, i64)]>,
}

impl PgLog {
    /// The view of `namespace`, creating it on first use (module docs of `postgres.rs`,
    /// "Namespaces").
    pub(crate) async fn view(&self, namespace: &SourceId) -> Result<PgNamespace, LogError> {
        if namespace.0 == SHARED_NAMESPACE {
            return Err(LogError::Backend(
                "the shared range cannot be opened: nothing appends to it".into(),
            ));
        }
        let inner = &self.inner;
        let count = i32::try_from(inner.partitions).map_err(backend)?;
        let existing: Option<(i32, i32)> = sqlx::query_as(
            "SELECT base, partitions FROM walle.log_namespaces WHERE namespace = $1",
        )
        .bind(&namespace.0)
        .fetch_optional(&inner.read_pool)
        .await
        .map_err(backend)?;
        let (base, partitions) = match existing {
            Some(found) => found,
            None => create(inner, &namespace.0, count).await?,
        };
        if partitions != count {
            return Err(LogError::Backend(
                format!(
                    "namespace {} has {partitions} partitions, not {count}",
                    namespace.0
                )
                .into(),
            ));
        }
        let shared: Vec<(i64, i64)> = sqlx::query_as(
            "SELECT end_offset, end_byte FROM walle.log_legacy WHERE partition < $1 \
             ORDER BY partition",
        )
        .bind(count)
        .fetch_all(&inner.read_pool)
        .await
        .map_err(backend)?;
        if shared.len() != inner.partitions as usize {
            return Err(LogError::Backend(
                format!(
                    "log_legacy has {} rows for a log of {count} partitions",
                    shared.len()
                )
                .into(),
            ));
        }
        Ok(PgNamespace {
            inner: Arc::clone(inner),
            observer: self.observer.clone(),
            ns: Namespace {
                id: namespace.0.clone(),
                base: u32::try_from(base).map_err(backend)?,
                partitions: inner.partitions,
            },
            shared: shared.into(),
        })
    }
}

/// Create namespace `id` unless a concurrent `open` did: under the initialization lock, its row
/// in the next slot and its head and start rows at the shared range's ends. Returns its base and
/// partition count.
async fn create(inner: &Inner, id: &str, count: i32) -> Result<(i32, i32), LogError> {
    let mut tx = inner.read_pool.begin_with(BEGIN).await.map_err(backend)?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(INIT_LOCK_KEY)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    let existing: Option<(i32, i32)> =
        sqlx::query_as("SELECT base, partitions FROM walle.log_namespaces WHERE namespace = $1")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
    if let Some(found) = existing {
        tx.rollback().await.map_err(backend)?;
        return Ok(found);
    }
    let (base, partitions): (i32, i32) = sqlx::query_as(
        "INSERT INTO walle.log_namespaces (namespace, slot, base, partitions) \
         SELECT $1, next.slot, next.slot * $2, $2 \
         FROM (SELECT COALESCE(max(slot), 0) + 1 AS slot FROM walle.log_namespaces) next \
         RETURNING base, partitions",
    )
    .bind(id)
    .bind(count)
    .fetch_one(&mut *tx)
    .await
    .map_err(backend)?;
    sqlx::query(
        "INSERT INTO walle.log_heads (partition, next_offset, next_byte) \
         SELECT $1 + partition, end_offset, end_byte FROM walle.log_legacy WHERE partition < $2",
    )
    .bind(base)
    .bind(count)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    sqlx::query(
        "INSERT INTO walle.log_starts (partition, start_offset) \
         SELECT $1 + partition, end_offset FROM walle.log_legacy WHERE partition < $2",
    )
    .bind(base)
    .bind(count)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    tx.commit().await.map_err(backend)?;
    tracing::info!(namespace = id, base, partitions, "created log namespace");
    Ok((base, partitions))
}

#[async_trait]
impl LogNamespaces for PgLog {
    async fn open(&self, namespace: &SourceId) -> Result<Arc<dyn LogStore>, LogError> {
        Ok(Arc::new(self.view(namespace).await?))
    }

    async fn namespaces(&self) -> Result<Vec<Namespace>, LogError> {
        let rows: Vec<(String, i32, i32)> = sqlx::query_as(
            "SELECT namespace, base, partitions FROM walle.log_namespaces ORDER BY base",
        )
        .fetch_all(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|(id, base, partitions)| {
                Ok(Namespace {
                    id,
                    base: u32::try_from(base).map_err(backend)?,
                    partitions: u32::try_from(partitions).map_err(backend)?,
                })
            })
            .collect()
    }

    fn partitions(&self) -> u32 {
        self.inner.partitions
    }
}

impl PgNamespace {
    /// The namespace this view reads and writes.
    pub fn namespace(&self) -> &Namespace {
        &self.ns
    }

    /// `partition` (logical) and its physical partition.
    fn partitions_of(&self, partition: u32) -> Result<(i32, i32), LogError> {
        let logical = self.inner.check(partition)?;
        let physical = i32::try_from(self.ns.physical(partition)).map_err(backend)?;
        Ok((logical, physical))
    }

    /// `E_i` of logical partition `partition` (checked).
    fn shared_end_of(&self, partition: u32) -> i64 {
        self.shared[partition as usize].0
    }

    /// Report the time since `*since` as `phase` and restart the clock. A no-op without an
    /// observer.
    fn observe(&self, phase: AppendPhase, since: &mut Option<Instant>) {
        if let (Some(observer), Some(started)) = (&self.observer, since.as_mut()) {
            let now = Instant::now();
            observer.phase(phase, now.saturating_duration_since(*started));
            *started = now;
        }
    }

    /// The start of a phase clock: `None` without an observer, so appends read no clock.
    fn clock(&self) -> Option<Instant> {
        self.observer.as_ref().map(|_| Instant::now())
    }

    /// The time since `since`, or zero without a clock.
    fn elapsed(since: Option<Instant>) -> Duration {
        since.map_or(Duration::ZERO, |started| {
            Instant::now().saturating_duration_since(started)
        })
    }

    /// Report `elapsed` as `phase`. A no-op without an observer.
    fn report(&self, phase: AppendPhase, elapsed: Duration) {
        if let Some(observer) = &self.observer {
            observer.phase(phase, elapsed);
        }
    }

    /// Begin an append's transaction and check fencing in it (module docs, "Fencing"): the
    /// writer's shared advisory lock (lock 0), then the stored epoch, bumping first when this
    /// `PgLog` has not recorded `lease.epoch`. Reports the `Acquire` and `Fence` phases, the
    /// latter including any bump.
    async fn fenced_tx(
        &self,
        lease: &WriterLease,
        epoch: i64,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, LogError> {
        let mut acquire = Duration::ZERO;
        let mut fence = Duration::ZERO;
        let mut rebumped = false;
        let result = loop {
            if !self.inner.is_confirmed(lease) {
                let clock = self.clock();
                let bumped = self.inner.bump(lease, epoch).await;
                fence += Self::elapsed(clock);
                if let Err(e) = bumped {
                    break Err(e);
                }
            }

            let clock = self.clock();
            let mut tx = match self.inner.append_pool.begin_with(BEGIN).await {
                Ok(tx) => tx,
                Err(e) => break Err(backend(e)),
            };
            acquire += Self::elapsed(clock);
            let clock = self.clock();
            let stored = async {
                sqlx::query("SELECT pg_advisory_xact_lock_shared($1, hashtext($2))")
                    .bind(EPOCH_LOCK_CLASS)
                    .bind(&lease.writer)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query_scalar::<_, i64>(
                    "SELECT epoch FROM walle.writer_epochs WHERE writer = $1",
                )
                .bind(&lease.writer)
                .fetch_optional(&mut *tx)
                .await
            }
            .await;
            fence += Self::elapsed(clock);
            match stored {
                Err(e) => break Err(backend(e)),
                Ok(Some(current)) if current > epoch => break Err(fenced(lease, current)),
                Ok(Some(current)) if current == epoch => break Ok(tx),
                // Lower or missing: our record is stale. Release the shared lock before bumping
                // (the bump needs it exclusively), then try once more.
                Ok(stored) => {
                    let clock = self.clock();
                    let rolled_back = tx.rollback().await;
                    self.inner.unconfirm(&lease.writer);
                    fence += Self::elapsed(clock);
                    if let Err(e) = rolled_back {
                        break Err(backend(e));
                    }
                    if rebumped {
                        break Err(LogError::Backend(
                            format!(
                                "writer {} epoch {} not recorded after bumping it (stored: {stored:?})",
                                lease.writer, lease.epoch
                            )
                            .into(),
                        ));
                    }
                    rebumped = true;
                }
            }
        };
        self.report(AppendPhase::Acquire, acquire);
        self.report(AppendPhase::Fence, fence);
        result
    }

    /// The first retained offset of logical partition `logical`'s stream ([`stream_start!`]).
    async fn stream_start(&self, logical: i32, physical: i32) -> Result<i64, LogError> {
        let start: Option<i64> = sqlx::query_scalar(concat!(
            "SELECT ",
            stream_start!("$3"),
            " FROM walle.log_starts s, walle.log_starts n \
             WHERE s.partition = $1 AND n.partition = $2"
        ))
        .bind(logical)
        .bind(physical)
        .bind(self.shared[logical as usize].0)
        .fetch_optional(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        start.ok_or_else(|| no_start(logical))
    }

    /// Whether both `log_starts` rows of logical partition `logical`'s stream exist.
    async fn has_log_starts(&self, logical: i32, physical: i32) -> Result<bool, LogError> {
        sqlx::query_scalar("SELECT count(*) = 2 FROM walle.log_starts WHERE partition IN ($1, $2)")
            .bind(logical)
            .bind(physical)
            .fetch_one(&self.inner.read_pool)
            .await
            .map_err(backend)
    }

    fn consumer_fenced(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        current: i64,
    ) -> LogError {
        LogError::ConsumerFenced {
            group: group.0.clone(),
            partition,
            member: lease.member.clone(),
            epoch: lease.epoch,
            current: current as u64,
        }
    }

    /// The offset of `group`'s row in `partition`, checked for a caller at `epoch` as `join`
    /// does: `ConsumerFenced` below the stored epoch, then `NamespaceMismatch`. `None` without a
    /// row.
    async fn checked_row(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        logical: i32,
        epoch: i64,
    ) -> Result<Option<Offset>, LogError> {
        let stored: Option<(i64, i64, Option<String>)> = sqlx::query_as(
            "SELECT next_offset, epoch, namespace FROM walle.consumer_offsets \
             WHERE grp = $1 AND partition = $2",
        )
        .bind(&group.0)
        .bind(logical)
        .fetch_optional(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        match stored {
            Some((_, current, _)) if epoch < current => {
                Err(self.consumer_fenced(group, lease, partition, current))
            }
            Some((_, _, stored)) if self.foreign(stored.as_deref()) => {
                Err(self.mismatch(group, partition, stored.unwrap_or_default()))
            }
            Some((next, _, _)) => Ok(Some(offset(next))),
            None => Ok(None),
        }
    }

    /// Why a commit of `next` was refused, in the trait's documented order. Epochs and committed
    /// offsets only grow, and a row's namespace never changes once set, so a fencing, namespace or
    /// regression reason seen here is still true. `Ok` when no reason holds any more: the log grew
    /// past `next` since the attempt (or the row went or came), so try again. `existing`: a missing
    /// row is a reason too ([`LogStore::commit_existing`]).
    async fn commit_refusal(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
        existing: bool,
    ) -> Result<(), LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        let next_param = offset_param(next);
        let (end, current, committed, stored): (i64, Option<i64>, Option<i64>, Option<String>) =
            sqlx::query_as(
                "SELECT (SELECT next_offset FROM walle.log_heads WHERE partition = $3), \
                        c.epoch, c.next_offset, c.namespace \
                 FROM (SELECT 1) AS one \
                 LEFT JOIN walle.consumer_offsets AS c ON c.grp = $1 AND c.partition = $2",
            )
            .bind(&group.0)
            .bind(logical)
            .bind(physical)
            .fetch_one(&self.inner.read_pool)
            .await
            .map_err(backend)?;
        if let Some(current) = current
            && epoch < current
        {
            return Err(self.consumer_fenced(group, lease, partition, current));
        }
        if self.foreign(stored.as_deref()) {
            return Err(self.mismatch(group, partition, stored.unwrap_or_default()));
        }
        match committed {
            Some(committed) if next_param < committed => Err(LogError::CommitRegression {
                group: group.0.clone(),
                partition,
                committed: committed as u64,
                next: next.0,
            }),
            None if existing => Err(LogError::GroupMissing {
                group: group.0.clone(),
                partition,
            }),
            _ if next_param > end => Err(LogError::OffsetOutOfRange {
                partition,
                offset: next.0,
            }),
            _ => Ok(()),
        }
    }

    fn mismatch(&self, group: &ConsumerGroup, partition: u32, stored: String) -> LogError {
        LogError::NamespaceMismatch {
            group: group.0.clone(),
            partition,
            stored,
            requested: self.ns.id.clone(),
        }
    }

    /// Whether a consumer row's stored namespace is another than this view's.
    fn foreign(&self, stored: Option<&str>) -> bool {
        stored.is_some_and(|stored| stored != self.ns.id)
    }
}

fn no_start(partition: impl std::fmt::Display) -> LogError {
    LogError::Backend(format!("partition {partition} has no log start").into())
}

/// Insert a fresh consumer row at its stream's start (`$1..$7`: group, logical partition, epoch,
/// member, namespace, physical partition, `E_i`), under [`lock_stream_starts!`]. `ON CONFLICT`
/// follows.
macro_rules! insert_at_stream_start {
    ($on_conflict:literal) => {
        concat!(
            "WITH ",
            lock_stream_starts!(),
            " INSERT INTO walle.consumer_offsets AS c \
                 (grp, partition, next_offset, epoch, member, namespace) \
             SELECT $1, $2, ",
            stream_start!("$7"),
            ", $3, $4, $5 \
             FROM s, n ",
            $on_conflict
        )
    };
}

#[async_trait]
impl LogStore for PgNamespace {
    fn partitions(&self) -> u32 {
        self.inner.partitions
    }

    async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError> {
        let accepts_legacy: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM walle.log_identity_legacy WHERE grp = $1)",
        )
        .bind(&group.0)
        .fetch_one(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        Ok(LogIdentity {
            id: self.inner.log_id,
            accepts_legacy,
        })
    }

    async fn shared_end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.check(partition)?;
        Ok(offset(self.shared_end_of(partition)))
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;

        let mut tx = self.fenced_tx(lease, epoch).await?;
        let mut clock = self.clock();

        if batch.is_empty() {
            let next: i64 =
                sqlx::query_scalar("SELECT next_offset FROM walle.log_heads WHERE partition = $1")
                    .bind(physical)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(backend)?;
            tx.commit().await.map_err(backend)?;
            self.observe(AppendPhase::Commit, &mut clock);
            return Ok(OffsetRange {
                start: offset(next),
                end: offset(next),
            });
        }

        // Lock 1: the physical partition's head, held until commit (see module docs).
        let (head, next_byte): (i64, i64) = sqlx::query_as(
            "SELECT next_offset, next_byte FROM walle.log_heads WHERE partition = $1 FOR UPDATE",
        )
        .bind(physical)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;

        // Lock 2: the writer's dedupe state for this logical partition (absent on its first
        // append), which spans the shared end (decision N2).
        let last: Option<Dedupe> = sqlx::query_as(
            "SELECT position, keys FROM walle.writer_positions \
             WHERE writer = $1 AND partition = $2 FOR UPDATE",
        )
        .bind(&lease.writer)
        .bind(logical)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        self.observe(AppendPhase::Head, &mut clock);
        let stored = last.as_ref().map(|(position, _)| position_text(position));
        let replay = skip_replayed(last, batch);
        if let Some(skipped) = &replay.skipped
            && self.inner.replay_warnings.should_warn(
                &lease.writer,
                partition,
                std::time::Instant::now(),
            )
        {
            tracing::warn!(
                writer = %lease.writer,
                partition,
                skipped = skipped.count,
                stored_position = stored.as_deref().unwrap_or("none"),
                first_skipped = %position_text(&skipped.first),
                "append skipped changes at or below the writer's stored position as replayed; \
                 if the source's positions went backwards (point-in-time restore, standby \
                 promotion, another cluster), these changes are lost: see the Known limitations, \
                 https://walle-io.github.io/walle/limitations/#postgres-sources"
            );
        }
        let (kept, Some((position, keys))) = (replay.kept, replay.state) else {
            // Every change was already appended: nothing to write.
            self.observe(AppendPhase::Encode, &mut clock);
            tx.commit().await.map_err(backend)?;
            self.observe(AppendPhase::Commit, &mut clock);
            return Ok(OffsetRange {
                start: offset(head),
                end: offset(head),
            });
        };

        let start = head;
        let end = head + kept.len() as i64;
        let payload = serde_json::to_vec(&kept).map_err(backend)?;
        // `octet_length(payload)`, which the backfill of migration 0015 summed.
        let length = i64::try_from(payload.len()).map_err(backend)?;
        self.observe(AppendPhase::Encode, &mut clock);
        sqlx::query(
            "UPDATE walle.log_heads SET next_offset = $2, next_byte = $3 WHERE partition = $1",
        )
        .bind(physical)
        .bind(end)
        .bind(next_byte + length)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.log_batches (partition, start_offset, end_offset, payload, start_byte) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(physical)
        .bind(start)
        .bind(end)
        .bind(payload)
        .bind(next_byte)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.writer_positions (writer, partition, position, keys) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (writer, partition) \
             DO UPDATE SET position = EXCLUDED.position, keys = EXCLUDED.keys",
        )
        .bind(&lease.writer)
        .bind(logical)
        .bind(position)
        .bind(keys)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        self.observe(AppendPhase::Write, &mut clock);
        tx.commit().await.map_err(backend)?;
        self.observe(AppendPhase::Commit, &mut clock);
        self.inner.wake(self.ns.physical(partition));

        Ok(OffsetRange {
            start: offset(start),
            end: offset(end),
        })
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let from_param = offset_param(from);
        let max_param = i64::try_from(max).unwrap_or(i64::MAX);
        let upper = from_param.saturating_add(max_param);
        // One segment per read: below `E_i` the shared partition (whose head is `E_i`, so the
        // read stops there), from it on the namespace's (module docs, "Namespaces").
        let segment = if from_param < self.shared_end_of(partition) {
            logical
        } else {
            physical
        };
        // One statement: the head and the rows come from one snapshot, so there is no second round
        // trip and no window in which the head moves between them. `head` is one row; the batches
        // are joined only when there is something to read (`from < head`, `max > 0`), so an empty
        // read yields the head alone (`start_offset` and `payload` NULL) and `from > head` is told
        // apart by the head column.
        // Batches overlapping [from, from + max): the one containing `from` (the last starting at
        // or before it) onwards, so the primary key bounds the scan on both sides.
        let rows: Vec<(i64, Option<i64>, Option<Vec<u8>>)> = sqlx::query_as(
            "WITH head AS (SELECT next_offset FROM walle.log_heads WHERE partition = $1) \
             SELECT head.next_offset, b.start_offset, b.payload \
             FROM head LEFT JOIN LATERAL ( \
                 SELECT start_offset, payload FROM walle.log_batches \
                 WHERE partition = $1 \
                   AND start_offset >= COALESCE( \
                       (SELECT start_offset FROM walle.log_batches \
                        WHERE partition = $1 AND start_offset <= $2 \
                        ORDER BY start_offset DESC LIMIT 1), 0) \
                   AND start_offset < $3 \
                   AND end_offset > $2 \
             ) b ON $2 < head.next_offset AND $4 > 0 \
             ORDER BY b.start_offset",
        )
        .bind(segment)
        .bind(from_param)
        .bind(upper)
        .bind(max_param)
        .fetch_all(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        let Some(&(end, _, _)) = rows.first() else {
            return Err(LogError::Backend(
                format!("partition {partition} has no log head").into(),
            ));
        };
        // Only the namespace's head can be below `from`: the shared one is `E_i > from`.
        if from_param > end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from.0,
            });
        }
        if from_param < end && max > 0 {
            // Below the head, batches form a gap-free range from the log start (module docs,
            // "Retention"), so the one containing `from` is returned unless it was trimmed.
            match rows.first() {
                Some(&(_, Some(first), _)) if first <= from_param => {}
                Some(&(_, Some(first), _)) => return Err(truncated(partition, from, first)),
                // No retained batch starts below `from + max`: ask the stream's start, which the
                // trim that deleted the batch containing `from` moved above it (or a later one
                // did).
                _ => {
                    let start = self.stream_start(logical, physical).await?;
                    return Err(truncated(partition, from, start));
                }
            }
        }

        let mut entries = Vec::new();
        for (start, payload) in rows
            .into_iter()
            .filter_map(|(_, start, payload)| Some((start?, payload?)))
        {
            let changes: Vec<Change> = serde_json::from_slice(&payload).map_err(backend)?;
            for (i, change) in changes.into_iter().enumerate() {
                let at = Offset(start as u64 + i as u64);
                if at < from {
                    continue;
                }
                if entries.len() == max {
                    return Ok(entries);
                }
                entries.push(LogEntry { offset: at, change });
            }
        }
        Ok(entries)
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        let (_, physical) = self.partitions_of(partition)?;
        Ok(offset(self.inner.head(physical).await?))
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        let (_, physical) = self.partitions_of(partition)?;
        let deadline = Instant::now() + timeout;
        // Only the namespace's partition grows (the shared segment is frozen), so only its
        // wakeups matter.
        let wakeup = self.inner.wakeups.of(self.ns.physical(partition));
        // Register before the first check so a notification between check and await is not
        // missed.
        let notified = wakeup.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if offset(self.inner.head(physical).await?) > after {
            return Ok(true);
        }
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            // A wakeup (an append in this process, or a NOTIFY from another) means data was
            // committed, so it is reported without asking the head again. It can be spurious for
            // this `after` (another reader consumed it first, a coalesced NOTIFY, or the echo of
            // this process's own NOTIFY arriving after its direct wakeup): the caller then reads
            // an empty batch and waits again. The fallback poll has no wakeup behind
            // it, so it checks the head.
            if tokio::time::timeout((deadline - now).min(FALLBACK_POLL), notified.as_mut())
                .await
                .is_ok()
            {
                return Ok(true);
            }
            // Re-registered before the check, as above.
            notified.set(wakeup.notified());
            notified.as_mut().enable();
            if offset(self.inner.head(physical).await?) > after {
                return Ok(true);
            }
        }
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        let next_param = offset_param(next);
        loop {
            // One statement enforces every rule; the epoch is recorded only if the commit applies.
            // ON CONFLICT checks the latest committed row version (and locks it), so concurrent
            // commits cannot slip a stale epoch, a regression or another namespace past each
            // other. A fresh row, or one with no namespace yet (written before 0017), records
            // this view's namespace: a worker that only commits (`exactly_once` in single mode
            // reads its offset with `committed`) adopts it too (decision N9).
            let applied: Option<i32> = sqlx::query_scalar(
                "WITH head AS (SELECT next_offset FROM walle.log_heads WHERE partition = $6) \
                 INSERT INTO walle.consumer_offsets AS c \
                     (grp, partition, next_offset, epoch, member, namespace) \
                 SELECT $1, $2, $3, $4, $5, $7 FROM head WHERE $3 <= head.next_offset \
                 ON CONFLICT (grp, partition) DO UPDATE \
                   SET next_offset = EXCLUDED.next_offset, epoch = EXCLUDED.epoch, member = EXCLUDED.member, \
                       namespace = COALESCE(c.namespace, EXCLUDED.namespace) \
                   WHERE c.epoch <= EXCLUDED.epoch AND c.next_offset <= EXCLUDED.next_offset \
                     AND (c.namespace IS NULL OR c.namespace = EXCLUDED.namespace) \
                 RETURNING 1",
            )
            .bind(&group.0)
            .bind(logical)
            .bind(next_param)
            .bind(epoch)
            .bind(&lease.member)
            .bind(physical)
            .bind(&self.ns.id)
            .fetch_optional(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            if applied.is_some() {
                return Ok(());
            }

            self.commit_refusal(group, lease, partition, next, false)
                .await?;
        }
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        let (logical, _) = self.partitions_of(partition)?;
        let committed: Option<i64> = sqlx::query_scalar(
            "SELECT next_offset FROM walle.consumer_offsets WHERE grp = $1 AND partition = $2",
        )
        .bind(&group.0)
        .bind(logical)
        .fetch_optional(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        Ok(committed.map(offset))
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        loop {
            // A fresh group is committed at the stream start, both log starts read `FOR SHARE` so
            // a trim moving one (which holds the row `FOR UPDATE`) either commits first, and this
            // sees its new start, or waits for this insert to commit, and then counts the group
            // (module docs, "Retention"). An existing row only records this view's namespace if
            // it has none and the epoch is not fenced; its offset is left as it is.
            let inserted = sqlx::query(insert_at_stream_start!(
                "ON CONFLICT (grp, partition) DO UPDATE SET namespace = EXCLUDED.namespace \
                 WHERE c.namespace IS NULL AND c.epoch <= EXCLUDED.epoch"
            ))
            .bind(&group.0)
            .bind(logical)
            .bind(epoch)
            .bind(&lease.member)
            .bind(&self.ns.id)
            .bind(physical)
            .bind(self.shared_end_of(partition))
            .execute(&self.inner.read_pool)
            .await
            .map_err(backend)?
            .rows_affected();
            let stored: Option<(i64, i64, Option<String>)> = sqlx::query_as(
                "SELECT next_offset, epoch, namespace FROM walle.consumer_offsets \
                 WHERE grp = $1 AND partition = $2",
            )
            .bind(&group.0)
            .bind(logical)
            .fetch_optional(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            match stored {
                Some((_, current, _)) if epoch < current => {
                    return Err(LogError::ConsumerFenced {
                        group: group.0.clone(),
                        partition,
                        member: lease.member.clone(),
                        epoch: lease.epoch,
                        current: current as u64,
                    });
                }
                Some((_, _, stored)) if self.foreign(stored.as_deref()) => {
                    return Err(self.mismatch(group, partition, stored.unwrap_or_default()));
                }
                Some((next, _, _)) => return Ok(offset(next)),
                // Nothing inserted and nothing stored: without both log starts the insert selects
                // nothing, and retrying would loop forever.
                None if inserted == 0 && !self.has_log_starts(logical, physical).await? => {
                    return Err(LogError::Backend(
                        format!("partition {partition} has no log start").into(),
                    ));
                }
                // The group was forgotten between the two statements: join it afresh.
                None => {}
            }
        }
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        loop {
            // `join`'s insert (a fresh group is committed at the stream start, both log starts
            // read `FOR SHARE` against trims), and on an existing row the epoch, member and
            // namespace are recorded unless the stored epoch is higher or the row belongs to
            // another namespace. The conflicting row is locked either way (module docs, "Lock
            // order"). The offset is never changed.
            let recorded = sqlx::query(insert_at_stream_start!(
                "ON CONFLICT (grp, partition) DO UPDATE \
                   SET epoch = EXCLUDED.epoch, member = EXCLUDED.member, \
                       namespace = EXCLUDED.namespace \
                   WHERE c.epoch <= EXCLUDED.epoch \
                     AND (c.namespace IS NULL OR c.namespace = EXCLUDED.namespace)"
            ))
            .bind(&group.0)
            .bind(logical)
            .bind(epoch)
            .bind(&lease.member)
            .bind(&self.ns.id)
            .bind(physical)
            .bind(self.shared_end_of(partition))
            .execute(&self.inner.read_pool)
            .await
            .map_err(backend)?
            .rows_affected();
            let stored: Option<(i64, i64, Option<String>)> = sqlx::query_as(
                "SELECT next_offset, epoch, namespace FROM walle.consumer_offsets \
                 WHERE grp = $1 AND partition = $2",
            )
            .bind(&group.0)
            .bind(logical)
            .fetch_optional(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            match stored {
                // Epochs only grow: refused, or a newer claim committed since.
                Some((_, current, _)) if epoch < current => {
                    return Err(LogError::ConsumerFenced {
                        group: group.0.clone(),
                        partition,
                        member: lease.member.clone(),
                        epoch: lease.epoch,
                        current: current as u64,
                    });
                }
                // A row's namespace never changes once set: refused.
                Some((_, _, stored)) if self.foreign(stored.as_deref()) => {
                    return Err(self.mismatch(group, partition, stored.unwrap_or_default()));
                }
                // Recorded; an operator's forget-group between the two statements can only have
                // deleted the row, which the read would have shown as `None`.
                Some((next, _, _)) if recorded > 0 => return Ok(offset(next)),
                // Nothing recorded and not fenced: without both log starts the insert selects
                // nothing (so its conflict never fires), and retrying would loop forever.
                _ if recorded == 0 && !self.has_log_starts(logical, physical).await? => {
                    return Err(LogError::Backend(
                        format!("partition {partition} has no log start").into(),
                    ));
                }
                // The row changed between the two statements (the group was forgotten, and
                // perhaps joined again): claim afresh.
                _ => {}
            }
        }
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        let at_param = offset_param(at);
        loop {
            // An existing row is `join`'s: it records this view's namespace if it has none and
            // the epoch is not fenced, and keeps its offset, whatever `at` is.
            sqlx::query(
                "UPDATE walle.consumer_offsets SET namespace = $4 \
                 WHERE grp = $1 AND partition = $2 AND namespace IS NULL AND epoch <= $3",
            )
            .bind(&group.0)
            .bind(logical)
            .bind(epoch)
            .bind(&self.ns.id)
            .execute(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            if let Some(next) = self
                .checked_row(group, lease, partition, logical, epoch)
                .await?
            {
                return Ok(next);
            }
            // No row: `join`'s insert at `at`, if the stream still holds it. Both log starts are
            // locked `FOR SHARE` first, so a trim either committed before and its start is the
            // one compared, or waits for this statement and then counts the group. The head is
            // the statement snapshot's; it only grows.
            let checked: Option<(i64, i64, bool)> = sqlx::query_as(concat!(
                "WITH ",
                lock_stream_starts!(),
                ", stream AS MATERIALIZED (SELECT ",
                stream_start!("$7"),
                " AS start, h.next_offset AS head \
                  FROM s, n, walle.log_heads h WHERE h.partition = $6), \
                 inserted AS ( \
                     INSERT INTO walle.consumer_offsets \
                         (grp, partition, next_offset, epoch, member, namespace) \
                     SELECT $1, $2, $8, $3, $4, $5 FROM stream \
                     WHERE stream.start <= $8 AND $8 <= stream.head \
                     ON CONFLICT (grp, partition) DO NOTHING \
                     RETURNING 1) \
                 SELECT start, head, EXISTS (SELECT 1 FROM inserted) FROM stream"
            ))
            .bind(&group.0)
            .bind(logical)
            .bind(epoch)
            .bind(&lease.member)
            .bind(&self.ns.id)
            .bind(physical)
            .bind(self.shared_end_of(partition))
            .bind(at_param)
            .fetch_optional(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            match checked {
                None => return Err(no_start(partition)),
                Some((_, _, true)) => return Ok(at),
                Some((start, _, _)) if at_param < start => {
                    return Err(truncated(partition, at, start));
                }
                Some((_, head, _)) if at_param > head => {
                    return Err(LogError::OffsetOutOfRange {
                        partition,
                        offset: at.0,
                    });
                }
                // The group got a row between the two statements: it keeps that one.
                Some(_) => {}
            }
        }
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        let (logical, _) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        loop {
            // `claim`'s update of an existing row, with no insert: it locks that row only.
            let recorded: Option<i64> = sqlx::query_scalar(
                "UPDATE walle.consumer_offsets SET epoch = $3, member = $4, namespace = $5 \
                 WHERE grp = $1 AND partition = $2 AND epoch <= $3 \
                   AND (namespace IS NULL OR namespace = $5) \
                 RETURNING next_offset",
            )
            .bind(&group.0)
            .bind(logical)
            .bind(epoch)
            .bind(&lease.member)
            .bind(&self.ns.id)
            .fetch_optional(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            if let Some(next) = recorded {
                return Ok(Some(offset(next)));
            }
            // Refused, or no row. A row that passes the checks now appeared since: claim it.
            if self
                .checked_row(group, lease, partition, logical, epoch)
                .await?
                .is_none()
            {
                return Ok(None);
            }
        }
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        loop {
            // `commit`'s update of an existing row, with no insert: a row deleted meanwhile (the
            // statement waits for that transaction) stays deleted. It locks that row only.
            let applied: Option<i32> = sqlx::query_scalar(
                "UPDATE walle.consumer_offsets AS c \
                 SET next_offset = $3, epoch = $4, member = $5, namespace = $7 \
                 FROM walle.log_heads AS head \
                 WHERE c.grp = $1 AND c.partition = $2 \
                   AND head.partition = $6 AND $3 <= head.next_offset \
                   AND c.epoch <= $4 AND c.next_offset <= $3 \
                   AND (c.namespace IS NULL OR c.namespace = $7) \
                 RETURNING 1",
            )
            .bind(&group.0)
            .bind(logical)
            .bind(offset_param(next))
            .bind(epoch)
            .bind(&lease.member)
            .bind(physical)
            .bind(&self.ns.id)
            .fetch_optional(&self.inner.read_pool)
            .await
            .map_err(backend)?;
            if applied.is_some() {
                return Ok(());
            }
            self.commit_refusal(group, lease, partition, next, true)
                .await?;
        }
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        // One statement, so one snapshot: the stream's start, its batches (the shared
        // partition's are left out when the stream starts past them) and its head. Times compare
        // as whole microseconds, so no `at_us` is out of range. No index serves this: it scans
        // the retained rows.
        let first: Option<i64> = sqlx::query_scalar(concat!(
            "WITH stream AS (SELECT ",
            stream_start!("$3"),
            " AS start FROM walle.log_starts s, walle.log_starts n \
              WHERE s.partition = $1 AND n.partition = $2) \
             SELECT COALESCE( \
                 (SELECT min(b.start_offset) FROM walle.log_batches b \
                  WHERE b.partition IN ($1, $2) AND b.start_offset >= stream.start \
                    AND (extract(epoch FROM b.created_at) * 1000000)::int8 >= $4), \
                 h.next_offset) \
             FROM stream, walle.log_heads h WHERE h.partition = $2"
        ))
        .bind(logical)
        .bind(physical)
        .bind(self.shared_end_of(partition))
        .bind(at_us)
        .fetch_optional(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        first.map(offset).ok_or_else(|| no_start(partition))
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        // One statement, so one snapshot. A stream that starts in the shared partition has its
        // first batch there; one that does not starts past every batch of it.
        let row: Option<OldestRow> = sqlx::query_as(concat!(
            "WITH stream AS (SELECT ",
            stream_start!("$3"),
            " AS start, s.start_offset AS shared_start, s.trimmed_to AS shared_trimmed_to, \
                    s.trimmed_newest_us AS shared_newest, \
                    s.trimmed_unrecorded_us AS shared_unrecorded, \
                    n.start_offset AS own_start, n.trimmed_to AS own_trimmed_to, \
                    n.trimmed_newest_us AS own_newest, \
                    n.trimmed_unrecorded_us AS own_unrecorded \
              FROM walle.log_starts s, walle.log_starts n \
              WHERE s.partition = $1 AND n.partition = $2) \
             SELECT stream.*, (extract(epoch FROM COALESCE( \
                 (SELECT b.created_at FROM walle.log_batches b \
                  WHERE b.partition = $1 AND b.start_offset >= stream.start \
                  ORDER BY b.start_offset LIMIT 1), \
                 (SELECT b.created_at FROM walle.log_batches b \
                  WHERE b.partition = $2 AND b.start_offset >= stream.start \
                  ORDER BY b.start_offset LIMIT 1))) * 1000000)::int8 AS append_us, \
                 (SELECT (extract(epoch FROM max(b.created_at)) * 1000000)::int8 \
                  FROM walle.log_batches b \
                  WHERE b.partition = $1 AND b.start_offset >= stream.shared_start \
                    AND b.start_offset < stream.start) AS unreachable \
             FROM stream"
        ))
        .bind(logical)
        .bind(physical)
        .bind(self.shared_end_of(partition))
        .fetch_optional(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        let row = row.ok_or_else(|| no_start(partition))?;
        // The shared partition while the stream cannot reach it: what it retains is as good as
        // deleted, by its newest append time.
        let shared = Deleted::of_partition(
            Offset(0),
            offset(row.shared_start),
            row.shared_trimmed_to.map(offset),
            row.shared_newest.max(row.unreachable),
            row.shared_unrecorded,
        );
        let own = Deleted::of_partition(
            offset(self.shared_end_of(partition)),
            offset(row.own_start),
            row.own_trimmed_to.map(offset),
            row.own_newest,
            row.own_unrecorded,
        );
        Ok(OldestRetained {
            start: offset(row.start),
            append_us: row.append_us,
            deleted: shared.and(own),
        })
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        let (logical, _) = self.partitions_of(partition)?;
        let floor: Option<(i64, String)> = sqlx::query_as(
            "SELECT floor_offset, reason FROM walle.log_floors WHERE grp = $1 AND partition = $2",
        )
        .bind(&group.0)
        .bind(logical)
        .fetch_optional(&self.inner.read_pool)
        .await
        .map_err(backend)?;
        floor
            .map(|(floor, reason)| {
                let reason = LimitKind::parse(&reason).ok_or_else(|| {
                    LogError::Backend(format!("log_floors has an unknown reason {reason:?}").into())
                })?;
                Ok(Floor {
                    offset: offset(floor),
                    reason,
                })
            })
            .transpose()
    }
}
