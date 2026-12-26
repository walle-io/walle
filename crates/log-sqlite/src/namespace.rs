//! `LogNamespaces` for [`SqliteLog`] and its views, [`SqliteNamespace`]. The concurrency design
//! is in the module docs of `log.rs`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::{Sqlite, SqliteConnection, Transaction};
use tokio::time::Instant;
use walle_core::log::{
    AppendObserver, AppendPhase, ConsumerGroup, ConsumerLease, Deleted, Floor, LogEntry, LogError,
    LogIdentity, LogNamespaces, LogStore, Namespace, Offset, OffsetRange, OldestRetained,
    SHARED_NAMESPACE, WriterLease,
};
use walle_core::retention::LimitKind;
use walle_core::{Change, SourceId};

use crate::log::{
    BEGIN, Dedupe, FALLBACK_POLL, Inner, SqliteLog, backend, epoch_param, no_head, now_micros,
    offset, offset_param, position_text, skip_replayed,
};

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

/// The view of one namespace of a [`SqliteLog`]: its logical partitions, each the (empty) shared
/// partition up to its end, then the namespace's own physical partition. Created by
/// [`LogNamespaces::open`]; shares the root's database.
pub struct SqliteNamespace {
    inner: Arc<Inner>,
    observer: Option<Arc<dyn AppendObserver>>,
    ns: Namespace,
    /// Per logical partition: the shared range's end offset (`log_legacy`), loaded at `open`.
    /// Always 0 on SQLite.
    shared: Arc<[i64]>,
}

impl SqliteLog {
    /// The view of `namespace`, creating it on first use.
    pub async fn view(&self, namespace: &SourceId) -> Result<SqliteNamespace, LogError> {
        if namespace.0 == SHARED_NAMESPACE {
            return Err(LogError::Backend(
                "the shared range cannot be opened: nothing appends to it".into(),
            ));
        }
        let inner = &self.inner;
        let count = i64::from(inner.partitions);
        let existing: Option<(i64, i64)> =
            sqlx::query_as("SELECT base, partitions FROM log_namespaces WHERE namespace = ?1")
                .bind(&namespace.0)
                .fetch_optional(inner.db.reader())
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
        let shared: Vec<i64> = sqlx::query_scalar(
            "SELECT end_offset FROM log_legacy WHERE partition < ?1 ORDER BY partition",
        )
        .bind(count)
        .fetch_all(inner.db.reader())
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
        Ok(SqliteNamespace {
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

/// Create namespace `id` unless another handle did: its row in the next slot and its head and
/// start rows at the shared range's ends, in one write transaction. Returns its base and
/// partition count.
async fn create(inner: &Inner, id: &str, count: i64) -> Result<(i64, i64), LogError> {
    let mut tx = inner.db.writer().begin_with(BEGIN).await.map_err(backend)?;
    let existing: Option<(i64, i64)> =
        sqlx::query_as("SELECT base, partitions FROM log_namespaces WHERE namespace = ?1")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
    if let Some(found) = existing {
        tx.rollback().await.map_err(backend)?;
        return Ok(found);
    }
    let (base, partitions): (i64, i64) = sqlx::query_as(
        "INSERT INTO log_namespaces (namespace, slot, base, partitions, created_at) \
         SELECT ?1, next.slot, next.slot * ?2, ?2, ?3 \
         FROM (SELECT COALESCE(max(slot), 0) + 1 AS slot FROM log_namespaces) AS next \
         RETURNING base, partitions",
    )
    .bind(id)
    .bind(count)
    .bind(now_micros())
    .fetch_one(&mut *tx)
    .await
    .map_err(backend)?;
    if u32::try_from(base + count).is_err() {
        // Physical partitions are u32 (and u32::MAX is the notifier's controls key).
        return Err(LogError::Backend(
            format!("no physical partitions left for namespace {id}").into(),
        ));
    }
    sqlx::query(
        "INSERT INTO log_heads (partition, next_offset, next_byte) \
         SELECT ?1 + partition, end_offset, end_byte FROM log_legacy WHERE partition < ?2",
    )
    .bind(base)
    .bind(count)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    sqlx::query(
        "INSERT INTO log_starts (partition, start_offset) \
         SELECT ?1 + partition, end_offset FROM log_legacy WHERE partition < ?2",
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
impl LogNamespaces for SqliteLog {
    async fn open(&self, namespace: &SourceId) -> Result<Arc<dyn LogStore>, LogError> {
        Ok(Arc::new(self.view(namespace).await?))
    }

    async fn namespaces(&self) -> Result<Vec<Namespace>, LogError> {
        let rows: Vec<(String, i64, i64)> =
            sqlx::query_as("SELECT namespace, base, partitions FROM log_namespaces ORDER BY base")
                .fetch_all(self.inner.db.reader())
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

/// A consumer row: `(next_offset, epoch, namespace)`.
type ConsumerRow = (i64, i64, Option<String>);

impl SqliteNamespace {
    /// The namespace this view reads and writes.
    pub fn namespace(&self) -> &Namespace {
        &self.ns
    }

    /// `partition` (logical) and its physical partition.
    fn partitions_of(&self, partition: u32) -> Result<(i64, i64), LogError> {
        let logical = self.inner.check(partition)?;
        Ok((logical, i64::from(self.ns.physical(partition))))
    }

    /// The shared end of logical partition `partition` (checked).
    fn shared_end_of(&self, partition: u32) -> i64 {
        self.shared[partition as usize]
    }

    /// The start of a phase clock: `None` without an observer, so appends read no clock.
    fn clock(&self) -> Option<Instant> {
        self.observer.as_ref().map(|_| Instant::now())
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

    fn fenced_consumer(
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

    /// [`stream_start`] of logical partition `logical`.
    async fn stream_start(
        &self,
        conn: &mut SqliteConnection,
        logical: i64,
        physical: i64,
    ) -> Result<Option<i64>, LogError> {
        stream_start(conn, logical, physical, self.shared[logical as usize]).await
    }

    /// The consumer row of `(group, logical)`.
    async fn consumer_row(
        conn: &mut SqliteConnection,
        group: &ConsumerGroup,
        logical: i64,
    ) -> Result<Option<ConsumerRow>, LogError> {
        sqlx::query_as(
            "SELECT next_offset, epoch, namespace FROM consumer_offsets \
             WHERE grp = ?1 AND partition = ?2",
        )
        .bind(&group.0)
        .bind(logical)
        .fetch_optional(conn)
        .await
        .map_err(backend)
    }

    /// `commit`, or with `existing` `commit_existing` (a missing row is refused), in one write
    /// transaction.
    async fn commit_row(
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
        let mut tx = self
            .inner
            .db
            .writer()
            .begin_with(BEGIN)
            .await
            .map_err(backend)?;
        let row = Self::consumer_row(&mut tx, group, logical).await?;
        // The trait's order: fenced, namespace, regression, missing, past the end.
        if let Some((_, current, _)) = row
            && epoch < current
        {
            return Err(self.fenced_consumer(group, lease, partition, current));
        }
        if let Some((_, _, stored)) = &row
            && self.foreign(stored.as_deref())
        {
            return Err(self.mismatch(group, partition, stored.clone().unwrap_or_default()));
        }
        if let Some((committed, _, _)) = row
            && next_param < committed
        {
            return Err(LogError::CommitRegression {
                group: group.0.clone(),
                partition,
                committed: committed as u64,
                next: next.0,
            });
        }
        if row.is_none() && existing {
            return Err(LogError::GroupMissing {
                group: group.0.clone(),
                partition,
            });
        }
        let end = head_in(&mut tx, physical).await?;
        if next_param > end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: next.0,
            });
        }
        // A fresh row, or one with no namespace yet, records this view's namespace (N9).
        sqlx::query(
            "INSERT INTO consumer_offsets AS c \
                 (grp, partition, next_offset, epoch, member, namespace) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT (grp, partition) DO UPDATE \
               SET next_offset = excluded.next_offset, epoch = excluded.epoch, \
                   member = excluded.member, namespace = COALESCE(c.namespace, excluded.namespace)",
        )
        .bind(&group.0)
        .bind(logical)
        .bind(next_param)
        .bind(epoch)
        .bind(&lease.member)
        .bind(&self.ns.id)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    /// [`enter`](Self::enter) for every `how` but `ClaimExisting`: the group has a row afterwards.
    async fn start(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        how: Enter,
    ) -> Result<Offset, LogError> {
        self.enter(group, lease, partition, how)
            .await?
            .ok_or_else(|| LogError::Backend(format!("group {} was given no row", group.0).into()))
    }

    /// `join`, `join_at`, `claim` or `claim_existing` (`how`) in one write transaction: an
    /// existing row is checked (fenced, then namespace), records this view's namespace if it has
    /// none, and with a claim the lease's epoch and member; a missing row is inserted at the
    /// stream start or the given offset. Returns where the group starts; `None` only from
    /// `ClaimExisting` without a row.
    async fn enter(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        how: Enter,
    ) -> Result<Option<Offset>, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        let mut tx = self
            .inner
            .db
            .writer()
            .begin_with(BEGIN)
            .await
            .map_err(backend)?;
        let next = match Self::consumer_row(&mut tx, group, logical).await? {
            Some((_, current, _)) if epoch < current => {
                return Err(self.fenced_consumer(group, lease, partition, current));
            }
            Some((_, _, stored)) if self.foreign(stored.as_deref()) => {
                return Err(self.mismatch(group, partition, stored.unwrap_or_default()));
            }
            Some((next, _, stored)) => {
                if matches!(how, Enter::Claim | Enter::ClaimExisting) {
                    sqlx::query(
                        "UPDATE consumer_offsets SET epoch = ?3, member = ?4, namespace = ?5 \
                         WHERE grp = ?1 AND partition = ?2",
                    )
                    .bind(&group.0)
                    .bind(logical)
                    .bind(epoch)
                    .bind(&lease.member)
                    .bind(&self.ns.id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                } else if stored.is_none() {
                    sqlx::query(
                        "UPDATE consumer_offsets SET namespace = ?3 \
                         WHERE grp = ?1 AND partition = ?2",
                    )
                    .bind(&group.0)
                    .bind(logical)
                    .bind(&self.ns.id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                }
                next
            }
            None if how == Enter::ClaimExisting => return Ok(None),
            None => {
                let Some(start) = self.stream_start(&mut tx, logical, physical).await? else {
                    return Err(LogError::Backend(
                        format!("partition {partition} has no log start").into(),
                    ));
                };
                let from = match how {
                    Enter::JoinAt(at) => {
                        let from = offset_param(at);
                        if from < start {
                            return Err(LogError::Truncated {
                                partition,
                                offset: at.0,
                                start: start as u64,
                            });
                        }
                        if from > head_in(&mut tx, physical).await? {
                            return Err(LogError::OffsetOutOfRange {
                                partition,
                                offset: at.0,
                            });
                        }
                        from
                    }
                    _ => start,
                };
                sqlx::query(
                    "INSERT INTO consumer_offsets \
                         (grp, partition, next_offset, epoch, member, namespace) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .bind(&group.0)
                .bind(logical)
                .bind(from)
                .bind(epoch)
                .bind(&lease.member)
                .bind(&self.ns.id)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
                from
            }
        };
        tx.commit().await.map_err(backend)?;
        Ok(Some(offset(next)))
    }
}

/// The start of a stream, given its two `log_starts` rows, `s` (the shared partition's) and `n`
/// (the namespace's), and the shared end as `$e`: the shared start while the shared partition
/// holds entries and the namespace's partition starts at its end, else the namespace's. The one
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

/// The first retained offset of the stream of logical partition `logical` with shared end
/// `shared_end`, then the namespace's `physical` ([`stream_start!`]). `None` when a `log_starts`
/// row is missing. In a write transaction no trim moves it until the transaction ends.
pub(crate) async fn stream_start(
    conn: &mut SqliteConnection,
    logical: i64,
    physical: i64,
    shared_end: i64,
) -> Result<Option<i64>, LogError> {
    sqlx::query_scalar(concat!(
        "SELECT ",
        stream_start!("?3"),
        " FROM log_starts s, log_starts n WHERE s.partition = ?1 AND n.partition = ?2"
    ))
    .bind(logical)
    .bind(physical)
    .bind(shared_end)
    .fetch_optional(conn)
    .await
    .map_err(backend)
}

/// The head of physical partition `partition`, read on `conn`.
pub(crate) async fn head_in(conn: &mut SqliteConnection, partition: i64) -> Result<i64, LogError> {
    sqlx::query_scalar("SELECT next_offset FROM log_heads WHERE partition = ?1")
        .bind(partition)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or_else(|| no_head(partition))
}

/// How a group takes a partition ([`SqliteNamespace::enter`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Enter {
    /// `join`: a missing row starts at the stream start.
    Join,
    /// `join_at`: a missing row starts here, if the stream holds it.
    JoinAt(Offset),
    /// `claim`: a join that records the lease on an existing row too.
    Claim,
    /// `claim_existing`: a claim that leaves a missing row missing.
    ClaimExisting,
}

/// Read the writer's stored epoch in `tx` and record `epoch` when it is higher (or the writer has
/// none). `Err(Fenced)` when the stored epoch is above `epoch`.
async fn fence(
    tx: &mut Transaction<'static, Sqlite>,
    lease: &WriterLease,
    epoch: i64,
) -> Result<(), LogError> {
    let stored: Option<i64> =
        sqlx::query_scalar("SELECT epoch FROM writer_epochs WHERE writer = ?1")
            .bind(&lease.writer)
            .fetch_optional(&mut **tx)
            .await
            .map_err(backend)?;
    match stored {
        Some(current) if current > epoch => Err(LogError::Fenced {
            writer: lease.writer.clone(),
            epoch: lease.epoch,
            current: current as u64,
        }),
        Some(current) if current == epoch => Ok(()),
        _ => {
            sqlx::query(
                "INSERT INTO writer_epochs (writer, epoch) VALUES (?1, ?2) \
                 ON CONFLICT (writer) DO UPDATE SET epoch = excluded.epoch",
            )
            .bind(&lease.writer)
            .bind(epoch)
            .execute(&mut **tx)
            .await
            .map_err(backend)?;
            Ok(())
        }
    }
}

#[async_trait]
impl LogStore for SqliteNamespace {
    fn partitions(&self) -> u32 {
        self.inner.partitions
    }

    async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError> {
        let accepts_legacy: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM log_identity_legacy WHERE grp = ?1)")
                .bind(&group.0)
                .fetch_one(self.inner.db.reader())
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

        let mut clock = self.clock();
        let mut tx = self
            .inner
            .db
            .writer()
            .begin_with(BEGIN)
            .await
            .map_err(backend)?;
        self.observe(AppendPhase::Acquire, &mut clock);
        // Dropping `tx` on an error rolls back: a fenced append writes nothing.
        fence(&mut tx, lease, epoch).await?;
        self.observe(AppendPhase::Fence, &mut clock);

        let (head, next_byte): (i64, i64) =
            sqlx::query_as("SELECT next_offset, next_byte FROM log_heads WHERE partition = ?1")
                .bind(physical)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?
                .ok_or_else(|| no_head(physical))?;

        if batch.is_empty() {
            tx.commit().await.map_err(backend)?;
            self.observe(AppendPhase::Commit, &mut clock);
            return Ok(OffsetRange {
                start: offset(head),
                end: offset(head),
            });
        }

        // The writer's dedupe state for this logical partition (absent on its first append).
        let last: Option<(Vec<u8>, String)> = sqlx::query_as(
            "SELECT position, keys FROM writer_positions WHERE writer = ?1 AND partition = ?2",
        )
        .bind(&lease.writer)
        .bind(logical)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let last: Option<Dedupe> = last
            .map(|(position, keys)| Ok((position, serde_json::from_str(&keys)?)))
            .transpose()
            .map_err(|e: serde_json::Error| backend(e))?;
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
        // The encoding `PgLog` writes, so `walle log` shows the same entries.
        let payload = serde_json::to_vec(&kept).map_err(backend)?;
        let length = i64::try_from(payload.len()).map_err(backend)?;
        let keys = serde_json::to_string(&keys).map_err(backend)?;
        self.observe(AppendPhase::Encode, &mut clock);
        sqlx::query("UPDATE log_heads SET next_offset = ?2, next_byte = ?3 WHERE partition = ?1")
            .bind(physical)
            .bind(end)
            .bind(next_byte + length)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query(
            "INSERT INTO log_batches \
                 (partition, start_offset, end_offset, payload, created_at, start_byte) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .bind(physical)
        .bind(start)
        .bind(end)
        .bind(payload)
        .bind(now_micros())
        .bind(next_byte)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO writer_positions (writer, partition, position, keys) \
             VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT (writer, partition) \
             DO UPDATE SET position = excluded.position, keys = excluded.keys",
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
        // After the commit: a woken waiter finds the batch.
        self.inner.db.notifier().notify(self.ns.physical(partition));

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
        // One segment per read: below the shared end the shared partition, from it on the
        // namespace's (always the latter on SQLite, whose shared range is empty).
        let segment = if from_param < self.shared_end_of(partition) {
            logical
        } else {
            physical
        };
        // One statement, so the head and the rows come from one snapshot. The head is one row;
        // the batches are joined only when there is something to read (`from < head`,
        // `max > 0`), so an empty read yields the head alone (`start_offset` and `payload` NULL)
        // and `from > head` is told apart by the head column. Batches overlapping
        // [from, from + max): the one containing `from` (the last starting at or before it)
        // onwards, so the primary key bounds the scan on both sides.
        let rows: Vec<(i64, Option<i64>, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT h.next_offset, b.start_offset, b.payload \
             FROM log_heads h LEFT JOIN log_batches b \
               ON b.partition = h.partition \
              AND ?2 < h.next_offset AND ?4 > 0 \
              AND b.start_offset >= COALESCE( \
                  (SELECT start_offset FROM log_batches \
                   WHERE partition = ?1 AND start_offset <= ?2 \
                   ORDER BY start_offset DESC LIMIT 1), 0) \
              AND b.start_offset < ?3 \
              AND b.end_offset > ?2 \
             WHERE h.partition = ?1 \
             ORDER BY b.start_offset",
        )
        .bind(segment)
        .bind(from_param)
        .bind(upper)
        .bind(max_param)
        .fetch_all(self.inner.db.reader())
        .await
        .map_err(backend)?;
        let Some(&(end, _, _)) = rows.first() else {
            return Err(LogError::Backend(
                format!("partition {partition} has no log head").into(),
            ));
        };
        if from_param > end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from.0,
            });
        }
        if from_param < end && max > 0 {
            // Below the head, batches form a gap-free range from the log start, so the one
            // containing `from` is returned unless it was trimmed.
            let truncated = |start: i64| LogError::Truncated {
                partition,
                offset: from.0,
                start: start as u64,
            };
            match rows.first() {
                Some(&(_, Some(first), _)) if first <= from_param => {}
                Some(&(_, Some(first), _)) => return Err(truncated(first)),
                // No retained batch starts below `from + max`: ask the stream's start, which the
                // trim that deleted the batch containing `from` moved above it.
                _ => {
                    let mut conn = self.inner.db.reader().acquire().await.map_err(backend)?;
                    let start = self
                        .stream_start(&mut conn, logical, physical)
                        .await?
                        .ok_or_else(|| {
                            LogError::Backend(
                                format!("partition {partition} has no log start").into(),
                            )
                        })?;
                    return Err(truncated(start));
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
        // Subscribe before the first check, so an append committing between the check and the
        // wait is not missed. Only the namespace's partition grows.
        let mut signal = self
            .inner
            .db
            .notifier()
            .subscribe(self.ns.physical(partition));
        if offset(self.inner.head(physical).await?) > after {
            return Ok(true);
        }
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let tick = (deadline - now).min(FALLBACK_POLL);
            tokio::select! {
                changed = signal.changed() => match changed {
                    // An append committed to the partition: report it without asking the head
                    // again. It can be spurious for this `after`; the caller then reads nothing
                    // and waits again.
                    Ok(()) => return Ok(true),
                    // The notifier keeps its senders for its lifetime; if one is gone anyway,
                    // fall back to polling.
                    Err(_) => tokio::time::sleep(tick).await,
                },
                () = tokio::time::sleep(tick) => {}
            }
            // The poll: an append from another process on the file sends no signal here.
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
        self.commit_row(group, lease, partition, next, false).await
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        let (logical, _) = self.partitions_of(partition)?;
        let committed: Option<i64> = sqlx::query_scalar(
            "SELECT next_offset FROM consumer_offsets WHERE grp = ?1 AND partition = ?2",
        )
        .bind(&group.0)
        .bind(logical)
        .fetch_optional(self.inner.db.reader())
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
        self.start(group, lease, partition, Enter::Join).await
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.start(group, lease, partition, Enter::JoinAt(at)).await
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.start(group, lease, partition, Enter::Claim).await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.enter(group, lease, partition, Enter::ClaimExisting)
            .await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.commit_row(group, lease, partition, next, true).await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        // One statement, so one snapshot: the stream's start, its batches (the shared
        // partition's are left out when the stream starts past them) and its head. No index
        // serves this: it scans the retained rows.
        let first: Option<i64> = sqlx::query_scalar(concat!(
            "SELECT coalesce( \
                 (SELECT min(b.start_offset) FROM log_batches b \
                  WHERE b.partition IN (?1, ?2) AND b.start_offset >= stream.start \
                    AND b.created_at >= ?4), \
                 h.next_offset) \
             FROM (SELECT ",
            stream_start!("?3"),
            " AS start FROM log_starts s, log_starts n \
              WHERE s.partition = ?1 AND n.partition = ?2) AS stream, log_heads h \
             WHERE h.partition = ?2"
        ))
        .bind(logical)
        .bind(physical)
        .bind(self.shared_end_of(partition))
        .bind(at_us)
        .fetch_optional(self.inner.db.reader())
        .await
        .map_err(backend)?;
        first.map(offset).ok_or_else(|| {
            LogError::Backend(format!("partition {partition} has no log start").into())
        })
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        let (logical, physical) = self.partitions_of(partition)?;
        // One statement, so one snapshot. A stream that starts in the shared partition has its
        // first batch there; one that does not starts past every batch of it.
        let row: Option<OldestRow> = sqlx::query_as(concat!(
            "SELECT stream.*, coalesce( \
                 (SELECT b.created_at FROM log_batches b \
                  WHERE b.partition = ?1 AND b.start_offset >= stream.start \
                  ORDER BY b.start_offset LIMIT 1), \
                 (SELECT b.created_at FROM log_batches b \
                  WHERE b.partition = ?2 AND b.start_offset >= stream.start \
                  ORDER BY b.start_offset LIMIT 1)) AS append_us, \
                 (SELECT max(b.created_at) FROM log_batches b \
                  WHERE b.partition = ?1 AND b.start_offset >= stream.shared_start \
                    AND b.start_offset < stream.start) AS unreachable \
             FROM (SELECT ",
            stream_start!("?3"),
            " AS start, s.start_offset AS shared_start, s.trimmed_to AS shared_trimmed_to, \
                    s.trimmed_newest_us AS shared_newest, \
                    s.trimmed_unrecorded_us AS shared_unrecorded, \
                    n.start_offset AS own_start, n.trimmed_to AS own_trimmed_to, \
                    n.trimmed_newest_us AS own_newest, \
                    n.trimmed_unrecorded_us AS own_unrecorded \
              FROM log_starts s, log_starts n \
              WHERE s.partition = ?1 AND n.partition = ?2) AS stream"
        ))
        .bind(logical)
        .bind(physical)
        .bind(self.shared_end_of(partition))
        .fetch_optional(self.inner.db.reader())
        .await
        .map_err(backend)?;
        let row = row.ok_or_else(|| {
            LogError::Backend(format!("partition {partition} has no log start").into())
        })?;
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
            "SELECT floor_offset, reason FROM log_floors WHERE grp = ?1 AND partition = ?2",
        )
        .bind(&group.0)
        .bind(logical)
        .fetch_optional(self.inner.db.reader())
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
