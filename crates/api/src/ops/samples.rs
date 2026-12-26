//! The newest changes the log still retains for a pipeline (decision D3), read the same way for
//! the API's dry run and export and for `walle dev`.
//!
//! [`latest_with`] reads each partition of the source's view of the log backwards from its end,
//! in windows of `min(limit * 4, 1000)` entries, and merges the partitions newest first: by
//! commit time, then partition, then offset. A change without a commit time (a backfill row) has
//! no place in that order, so while any partition's next entry is one, the partitions take turns
//! (each newest offset first), the next entries with a commit time going first among equals: a
//! partition of backfill rows neither hides the newer changes beneath it nor takes every sample.
//! It keeps the entries the pipeline would read (the
//! same rule as the live tail's [`PipelineView`](crate::tail::PipelineView): its source, the
//! backfill rows meant for it, its table and op selection) that match the query's `table` and
//! `op`, and stops at `limit` matches or `scan` entries read. A read below the log start, which
//! retention trimmed meanwhile, goes on from the start.
//!
//! When it finds fewer than `limit`, a [`Waiter`] waits for changes appended after the ends it
//! read, until `wait` has passed since the call began: [`HubWaiter`] through the API's
//! [`TailHub`], [`PollWaiter`] straight from the log. The waiter is armed before the ends are
//! read, so no append after them is missed, as long as a [`HubWaiter`] keeps up with the hub: one
//! that falls more than the hub's buffer behind loses the oldest entries (`Lagged`). The waiter
//! is released before [`latest_with`] returns, so a caller holds no hub readers while it runs
//! the samples through the pipeline.
//!
//! Each sample's schema is resolved through the [`SchemaCache`]. A schema the registry cannot
//! give does not fail the read: the sample comes back unresolved, and the dry run reports it
//! failed at stage `schema` (D7).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::Instant;
use walle_core::log::{LogEntry, LogError, LogStore, Offset};
use walle_core::{Change, Op, SourceId};
use walle_transform::Transform;
use walle_worker::SchemaCache;

use crate::tail::{TailEntry, TailHub, TailItem, shows};

/// Most log entries one read scans looking for matches (D10).
pub const SCAN_BOUND: usize = 50_000;

/// How long a read waits for new changes when it finds too few, unless told otherwise (D3).
pub const DEFAULT_WAIT: Duration = Duration::from_secs(10);

/// Most entries read from a partition per backward read.
const MAX_WINDOW: usize = 1000;

/// Most entries [`PollWaiter`] reads from a partition per call.
const WAIT_BATCH: usize = 500;

/// What to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SampleQuery {
    /// Most samples returned.
    pub limit: usize,
    /// Only changes of this table: (namespace, table).
    pub table: Option<(String, String)>,
    /// Only changes with this op.
    pub op: Option<Op>,
    /// Only row changes (insert, update, delete, read): an export's samples, so `limit` counts
    /// changes it can export (ruling P14). A dry run takes every op.
    pub rows_only: bool,
    /// How long to wait for new changes when the log holds fewer than `limit`, from the call.
    pub wait: Duration,
    /// Most log entries read looking for matches, backwards and while waiting.
    pub scan: usize,
}

/// One change the pipeline reads, where it is in the log.
#[derive(Debug, Clone)]
pub struct Sample {
    pub partition: u32,
    pub offset: Offset,
    /// The change as logged, with its schema resolved, or `None` when the registry cannot give
    /// it.
    pub change: Change,
}

/// What [`latest_with`] found.
#[derive(Debug, Clone, Default)]
pub struct Samples {
    /// Newest first.
    pub items: Vec<Sample>,
    /// How many of `items` the log held when the call began.
    pub from_log: usize,
    /// How many of `items` were appended while it waited.
    pub waited: usize,
    /// Log entries read, matching or not.
    pub scanned: usize,
}

/// Waits for log entries appended after given per-partition offsets.
#[async_trait]
pub trait Waiter: Send {
    /// Called once before the partitions' ends are read, so that what is appended after them can
    /// be waited for. Does nothing by default.
    async fn arm(&mut self) {}

    /// Called once when the waiting is over, to give back what [`Waiter::arm`] took. Does
    /// nothing by default.
    fn release(&mut self) {}

    /// The entries appended at or after `after` (the next offset of each partition), waiting
    /// until `deadline` for at least one. Advances `after` past what it returns and past what
    /// retention trimmed meanwhile. Empty only once `deadline` has passed, or when it cannot wait
    /// any more. What it returns may miss entries when it cannot keep up with the appends (a
    /// [`HubWaiter`] whose receiver lagged).
    async fn wait(
        &mut self,
        after: &mut [Offset],
        deadline: Instant,
    ) -> Result<Vec<TailEntry>, LogError>;
}

/// Never waits.
pub struct NoWait;

#[async_trait]
impl Waiter for NoWait {
    async fn wait(&mut self, _: &mut [Offset], _: Instant) -> Result<Vec<TailEntry>, LogError> {
        Ok(Vec::new())
    }
}

/// Waits through the process's [`TailHub`], sharing its readers with the live tail.
pub struct HubWaiter {
    hub: Arc<TailHub>,
    source: SourceId,
    receiver: Option<broadcast::Receiver<Arc<TailItem>>>,
}

impl HubWaiter {
    /// A waiter for what `hub` reads of `source`.
    pub fn new(hub: Arc<TailHub>, source: SourceId) -> Self {
        Self {
            hub,
            source,
            receiver: None,
        }
    }
}

#[async_trait]
impl Waiter for HubWaiter {
    async fn arm(&mut self) {
        match self.hub.subscribe(&self.source).await {
            Ok(receiver) => self.receiver = Some(receiver),
            // Not waiting is a smaller answer, not a failed one.
            Err(error) => {
                tracing::debug!(source = %self.source, %error, "samples cannot wait for changes");
            }
        }
    }

    fn release(&mut self) {
        self.receiver = None;
    }

    async fn wait(
        &mut self,
        after: &mut [Offset],
        deadline: Instant,
    ) -> Result<Vec<TailEntry>, LogError> {
        let Some(receiver) = self.receiver.as_mut() else {
            return Ok(Vec::new());
        };
        let mut found = Vec::new();
        loop {
            let item = if found.is_empty() {
                match tokio::time::timeout_at(deadline, receiver.recv()).await {
                    Ok(item) => item,
                    Err(_) => return Ok(found),
                }
            } else {
                // Take what is already there without waiting again.
                match receiver.try_recv() {
                    Ok(item) => Ok(item),
                    Err(_) => return Ok(found),
                }
            };
            match item {
                Ok(item) => {
                    let Some(tail) = item.entry() else { continue };
                    let Some(next) = after.get_mut(tail.partition as usize) else {
                        continue;
                    };
                    // The hub's readers may have started before the ends were read.
                    if tail.entry.offset >= *next {
                        *next = Offset(tail.entry.offset.0 + 1);
                        found.push(TailEntry {
                            partition: tail.partition,
                            entry: tail.entry.clone(),
                        });
                    }
                }
                // The entries it lost are not samples; the next ones are.
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => {
                    self.receiver = None;
                    return Ok(found);
                }
            }
        }
    }
}

/// Waits by reading the log itself (`LogStore::wait_for` on every partition), for a process
/// without a [`TailHub`].
pub struct PollWaiter {
    log: Arc<dyn LogStore>,
}

impl PollWaiter {
    pub fn new(log: Arc<dyn LogStore>) -> Self {
        Self { log }
    }

    /// What each partition holds at or after `after`, at most [`WAIT_BATCH`] per partition.
    async fn read_new(&self, after: &mut [Offset]) -> Result<Vec<TailEntry>, LogError> {
        let mut found = Vec::new();
        for (partition, next) in (0..).zip(after.iter_mut()) {
            let entries = loop {
                match self.log.read(partition, *next, WAIT_BATCH).await {
                    Err(LogError::Truncated { start, .. }) if start > next.0 => {
                        *next = Offset(start);
                    }
                    read => break read?,
                }
            };
            if let Some(last) = entries.last() {
                *next = Offset(last.offset.0 + 1);
            }
            found.extend(
                entries
                    .into_iter()
                    .map(|entry| TailEntry { partition, entry }),
            );
        }
        Ok(found)
    }
}

#[async_trait]
impl Waiter for PollWaiter {
    async fn wait(
        &mut self,
        after: &mut [Offset],
        deadline: Instant,
    ) -> Result<Vec<TailEntry>, LogError> {
        loop {
            let found = self.read_new(after).await?;
            let left = deadline.saturating_duration_since(Instant::now());
            if !found.is_empty() || left.is_zero() {
                return Ok(found);
            }
            // Until any partition may hold more, or the deadline.
            let mut waits = tokio::task::JoinSet::new();
            for (partition, next) in (0..).zip(after.iter()) {
                let log = Arc::clone(&self.log);
                let next = *next;
                waits.spawn(async move { log.wait_for(partition, next, left).await });
            }
            while let Some(waited) = waits.join_next().await {
                match waited {
                    Ok(Ok(true)) => break,
                    Ok(Ok(false)) | Err(_) => {}
                    // Fewer samples, not a failed read: stop waiting.
                    Ok(Err(error)) => {
                        tracing::debug!(%error, "samples cannot wait for changes");
                        return Ok(Vec::new());
                    }
                }
            }
        }
    }
}

/// [`latest_with`], waiting through `hub` when there is one and not at all otherwise.
#[allow(clippy::too_many_arguments)]
pub async fn latest(
    log: &Arc<dyn LogStore>,
    hub: Option<&Arc<TailHub>>,
    schemas: &SchemaCache,
    source: &SourceId,
    pipeline: &str,
    transform: &Transform,
    query: &SampleQuery,
) -> Result<Samples, LogError> {
    let mut waiter: Box<dyn Waiter> = match hub {
        Some(hub) => Box::new(HubWaiter::new(Arc::clone(hub), source.clone())),
        None => Box::new(NoWait),
    };
    latest_with(
        log,
        schemas,
        source,
        pipeline,
        transform,
        query,
        &mut *waiter,
    )
    .await
}

/// The newest `query.limit` changes `pipeline` reads from `log` (`source`'s view of the log,
/// through `transform`), newest first, waiting through `waiter` for new ones when the log holds
/// fewer; see the module docs.
pub async fn latest_with(
    log: &Arc<dyn LogStore>,
    schemas: &SchemaCache,
    source: &SourceId,
    pipeline: &str,
    transform: &Transform,
    query: &SampleQuery,
    waiter: &mut dyn Waiter,
) -> Result<Samples, LogError> {
    let read = read_samples(log, schemas, source, pipeline, transform, query, waiter).await;
    waiter.release();
    read
}

/// [`latest_with`] but for releasing the waiter.
async fn read_samples(
    log: &Arc<dyn LogStore>,
    schemas: &SchemaCache,
    source: &SourceId,
    pipeline: &str,
    transform: &Transform,
    query: &SampleQuery,
    waiter: &mut dyn Waiter,
) -> Result<Samples, LogError> {
    let deadline = Instant::now() + query.wait;
    let mut samples = Samples::default();
    if query.limit == 0 {
        return Ok(samples);
    }
    let waits = !query.wait.is_zero();
    if waits {
        waiter.arm().await;
    }
    let keeps = |change: &Change| {
        shows(
            change,
            source,
            pipeline,
            transform,
            query.table.as_ref(),
            query.op,
        ) && !(query.rows_only && matches!(change.op, Op::Truncate | Op::Message))
    };

    // Backwards from the ends, newest first.
    let window = query.limit.saturating_mul(4).clamp(1, MAX_WINDOW) as u64;
    let mut ends = Vec::new();
    let mut cursors = Vec::new();
    for partition in 0..log.partitions() {
        let end = log.end(partition).await?;
        ends.push(end);
        cursors.push(Cursor::new(partition, end));
    }
    while samples.items.len() < query.limit && samples.scanned < query.scan {
        for cursor in &mut cursors {
            cursor.refill(&**log, window).await?;
        }
        let Some(newest) = next_cursor(&mut cursors) else {
            break;
        };
        let entry = newest.pop();
        samples.scanned += 1;
        if keeps(&entry.change) {
            samples.items.push(Sample {
                partition: newest.partition,
                offset: entry.offset,
                change: resolved(schemas, pipeline, entry.change).await,
            });
        }
    }
    samples.from_log = samples.items.len();

    // Then forwards from the ends, as changes are appended.
    let mut appended = Vec::new();
    let mut after = ends;
    while waits && samples.from_log + appended.len() < query.limit && samples.scanned < query.scan {
        let entries = waiter.wait(&mut after, deadline).await?;
        if entries.is_empty() {
            break;
        }
        for TailEntry { partition, entry } in entries {
            if samples.scanned >= query.scan {
                break;
            }
            samples.scanned += 1;
            if keeps(&entry.change) {
                appended.push(Sample {
                    partition,
                    offset: entry.offset,
                    change: resolved(schemas, pipeline, entry.change).await,
                });
            }
        }
    }
    // Newer than what the log held: first, newest first; the oldest go past the limit.
    appended.sort_by_key(|s| std::cmp::Reverse(order(s.partition, s.offset, &s.change)));
    samples.waited = appended.len().min(query.limit);
    samples.items.splice(0..0, appended);
    samples.items.truncate(query.limit);
    samples.from_log = samples.items.len() - samples.waited;
    Ok(samples)
}

/// Where a change sorts, oldest first: by commit time (none before any), partition, offset.
fn order(partition: u32, offset: Offset, change: &Change) -> (Option<i64>, u32, u64) {
    (
        change.txn.as_ref().map(|t| t.commit_ts),
        partition,
        offset.0,
    )
}

/// The cursor whose head comes next, newest first (see the module docs): by commit time, then
/// partition and offset, while every head has a commit time; otherwise the partitions take
/// turns, those with fewest entries taken first, then by commit time (none last), partition and
/// offset.
fn next_cursor(cursors: &mut [Cursor]) -> Option<&mut Cursor> {
    let all_timed = cursors
        .iter()
        .filter_map(|c| c.buffer.last())
        .all(|entry| entry.change.txn.is_some());
    cursors
        .iter_mut()
        .filter_map(|c| {
            let (ts, partition, offset) = c.head()?;
            let turn = if all_timed { 0 } else { c.taken };
            Some(((std::cmp::Reverse(turn), ts, partition, offset), c))
        })
        .max_by_key(|(key, _)| *key)
        .map(|(_, c)| c)
}

/// `change` with its schema, or without one when the registry cannot give it: the dry run
/// reports that as failed at stage `schema`.
async fn resolved(schemas: &SchemaCache, pipeline: &str, mut change: Change) -> Change {
    if let Err(error) = schemas.resolve(std::slice::from_mut(&mut change)).await {
        tracing::debug!(
            pipeline,
            namespace = %change.namespace,
            table = %change.table,
            schema_version = change.schema_version,
            %error,
            "sample's schema cannot be resolved"
        );
    }
    change
}

/// One partition read backwards: `buffer` holds the window read last, oldest first, and `lo`
/// is where it begins (the next window ends there).
struct Cursor {
    partition: u32,
    lo: u64,
    /// The log start, as far as is known.
    start: u64,
    buffer: Vec<LogEntry>,
    /// Entries popped so far.
    taken: usize,
}

impl Cursor {
    fn new(partition: u32, end: Offset) -> Self {
        Self {
            partition,
            lo: end.0,
            start: 0,
            buffer: Vec::new(),
            taken: 0,
        }
    }

    /// Where the newest entry not taken yet sorts; `None` when the buffer is empty (refill it
    /// first) or the partition is read back to its start.
    fn head(&self) -> Option<(Option<i64>, u32, u64)> {
        let entry = self.buffer.last()?;
        Some(order(self.partition, entry.offset, &entry.change))
    }

    /// Takes the newest entry not taken yet (there is one: [`Cursor::head`] is `Some`). The
    /// window before it is read only when another entry is wanted ([`Cursor::refill`]).
    fn pop(&mut self) -> LogEntry {
        self.taken += 1;
        self.buffer.pop().expect("head was Some")
    }

    /// Reads the window before `lo` when the buffer is empty, from the log start when retention
    /// trimmed the window's beginning.
    async fn refill(&mut self, log: &dyn LogStore, window: u64) -> Result<(), LogError> {
        while self.buffer.is_empty() && self.lo > self.start {
            let from = self.lo.saturating_sub(window).max(self.start);
            match read_range(log, self.partition, from, self.lo).await {
                Ok(entries) => {
                    self.buffer = entries;
                    self.lo = from;
                }
                // Past `from` at least, so this ends.
                Err(LogError::Truncated { start, .. }) => self.start = start.max(from + 1),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// The entries of `partition` from `from` up to, not including, `to`.
async fn read_range(
    log: &dyn LogStore,
    partition: u32,
    from: u64,
    to: u64,
) -> Result<Vec<LogEntry>, LogError> {
    let mut entries = Vec::new();
    let mut next = from;
    while next < to {
        let read = log
            .read(partition, Offset(next), (to - next) as usize)
            .await?;
        let Some(last) = read.last() else { break };
        next = last.offset.0 + 1;
        entries.extend(read.into_iter().filter(|e| e.offset.0 < to));
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use std::sync::atomic::{AtomicUsize, Ordering};

    use walle_core::log::{
        ConsumerGroup, ConsumerLease, Floor, LogIdentity, OffsetRange, OldestRetained, WriterLease,
    };
    use walle_core::schema::{NewSchema, Registered, SchemaError, SchemaRegistry, TableSchema};
    use walle_core::{Origin, Txn};
    use walle_testkit::{MemoryLog, MemorySchemaRegistry};
    use walle_transform::{TableSelection, TransformConfig};

    use super::*;

    fn main() -> SourceId {
        SourceId::from("main")
    }

    fn schemas() -> SchemaCache {
        SchemaCache::new(Arc::new(MemorySchemaRegistry::new()))
    }

    fn query(limit: usize) -> SampleQuery {
        SampleQuery {
            limit,
            table: None,
            op: None,
            rows_only: false,
            wait: Duration::ZERO,
            scan: SCAN_BOUND,
        }
    }

    /// A change of `main`'s `public.t` committed at `ts`, with key `key`.
    fn at(ts: i64, key: i64) -> Change {
        let mut change = walle_testkit::change("main", key as u64, key);
        change.txn = Some(Txn {
            id: key as u64,
            commit_ts: ts,
            seq: 0,
            last: true,
        });
        change
    }

    async fn append(log: &dyn LogStore, partition: u32, batch: Vec<Change>) {
        let lease = WriterLease {
            writer: format!("test-{partition}"),
            epoch: 1,
        };
        log.append(&lease, partition, batch).await.unwrap();
    }

    fn keys(samples: &Samples) -> Vec<(u32, u64)> {
        samples
            .items
            .iter()
            .map(|s| (s.partition, s.offset.0))
            .collect()
    }

    async fn read(log: &Arc<dyn LogStore>, transform: &Transform, q: &SampleQuery) -> Samples {
        latest(log, None, &schemas(), &main(), "orders", transform, q)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn latest_newest_first_across_partitions() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(2));
        // Commit times: partition 0 holds 10, 30, 50; partition 1 holds 20, 40, 50.
        append(&*log, 0, vec![at(10, 1), at(30, 2), at(50, 3)]).await;
        append(&*log, 1, vec![at(20, 4), at(40, 5), at(50, 6)]).await;

        let samples = read(&log, &Transform::identity(), &query(5)).await;
        // 50 (partition 1 before 0), 50, 40, 30, 20.
        assert_eq!(keys(&samples), [(1, 2), (0, 2), (1, 1), (0, 1), (1, 0)]);
        assert_eq!(samples.from_log, 5);
        assert_eq!(samples.waited, 0);
        assert_eq!(samples.scanned, 5, "stops at the limit");
        assert!(
            samples.items.iter().all(|s| s.change.schema.is_some()),
            "resolved"
        );

        let all = read(&log, &Transform::identity(), &query(100)).await;
        assert_eq!(all.items.len(), 6);
        assert_eq!(all.scanned, 6);
        let times: Vec<i64> = all
            .items
            .iter()
            .map(|s| s.change.txn.as_ref().unwrap().commit_ts)
            .collect();
        assert_eq!(times, [50, 50, 40, 30, 20, 10]);
    }

    #[tokio::test]
    async fn latest_respects_selects_table_and_op() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let mut other_table = at(1, 1);
        other_table.table = "audit".into();
        let mut delete = at(2, 2);
        delete.op = Op::Delete;
        let mut other_source = at(3, 3);
        other_source.source_id = SourceId::from("other");
        let mut other_backfill = at(4, 4);
        other_backfill.origin = Origin::Backfill {
            backfill_id: "bf".into(),
            pipelines: Some(vec!["audit".into()]),
        };
        let mut my_backfill = at(5, 5);
        my_backfill.origin = Origin::Backfill {
            backfill_id: "bf".into(),
            pipelines: Some(vec!["orders".into()]),
        };
        let insert = at(6, 6);
        let mut excluded = at(7, 7);
        excluded.table = "secret".into();
        append(
            &*log,
            0,
            vec![
                other_table,
                delete,
                other_source,
                other_backfill,
                my_backfill,
                insert,
                excluded,
            ],
        )
        .await;
        let transform = Transform::compile(
            &TransformConfig {
                tables: TableSelection {
                    include: None,
                    exclude: vec!["public.secret".into()],
                },
                ..TransformConfig::default()
            },
            &[],
        )
        .unwrap();

        let offsets = |s: &Samples| s.items.iter().map(|s| s.offset.0).collect::<Vec<_>>();
        let every = read(&log, &transform, &query(10)).await;
        // Not the other source's, the other pipeline's backfill or the excluded table.
        assert_eq!(offsets(&every), [5, 4, 1, 0]);
        assert_eq!(every.scanned, 7);

        let mut q = query(10);
        q.table = Some(("public".into(), "t".into()));
        q.op = Some(Op::Insert);
        assert_eq!(offsets(&read(&log, &transform, &q).await), [5, 4]);

        q.op = Some(Op::Delete);
        assert_eq!(offsets(&read(&log, &transform, &q).await), [1]);
    }

    /// An export's samples are row changes only (ruling P14), so its `limit` counts changes it
    /// can export: truncates and messages between them are passed over. A dry run keeps them.
    #[tokio::test]
    async fn rows_only_counts_row_changes() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let op = |ts, op| {
            let mut change = at(ts, ts);
            change.op = op;
            change
        };
        append(
            &*log,
            0,
            vec![
                op(1, Op::Insert),
                op(2, Op::Truncate),
                op(3, Op::Update),
                op(4, Op::Message),
                op(5, Op::Truncate),
            ],
        )
        .await;
        let offsets = |s: &Samples| s.items.iter().map(|s| s.offset.0).collect::<Vec<_>>();
        let mut q = query(2);
        assert_eq!(
            offsets(&read(&log, &Transform::identity(), &q).await),
            [4, 3]
        );
        q.rows_only = true;
        let rows = read(&log, &Transform::identity(), &q).await;
        assert_eq!(offsets(&rows), [2, 0]);
        assert_eq!(rows.from_log, 2);
    }

    #[tokio::test]
    async fn latest_stops_at_scan_bound() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        // The only match is the oldest entry, below 50,000 others.
        append(&*log, 0, vec![at(0, 0)]).await;
        for batch in 0..11 {
            let changes = (0..5000)
                .map(|i| {
                    let mut c = at(1, batch * 5000 + i + 1);
                    c.table = "other".into();
                    c
                })
                .collect();
            append(&*log, 0, changes).await;
        }
        let mut q = query(5);
        q.table = Some(("public".into(), "t".into()));
        let samples = read(&log, &Transform::identity(), &q).await;
        assert!(samples.items.is_empty());
        assert_eq!(samples.scanned, SCAN_BOUND);

        q.scan = 100;
        assert_eq!(read(&log, &Transform::identity(), &q).await.scanned, 100);
    }

    #[tokio::test]
    async fn latest_clamps_on_truncation() {
        let memory = Arc::new(MemoryLog::new(1));
        let log: Arc<dyn LogStore> = memory.clone();
        for batch in 0..3 {
            append(
                &*log,
                0,
                (0..5).map(|i| at(batch * 5 + i, batch * 5 + i)).collect(),
            )
            .await;
        }
        memory.test_trim_unchecked(0, Offset(5)).await;
        // The first window (from offset 0) is below the log start: it goes on from 5.
        let samples = read(&log, &Transform::identity(), &query(20)).await;
        assert_eq!(
            samples.items.iter().map(|s| s.offset.0).collect::<Vec<_>>(),
            (5..15).rev().collect::<Vec<_>>()
        );
        assert_eq!(samples.scanned, 10);
    }

    /// The window is `limit * 4`: a small limit reads back over several windows.
    #[tokio::test]
    async fn latest_reads_back_over_windows() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let mut changes: Vec<Change> = (0..20).map(|i| at(i, i)).collect();
        for c in &mut changes[1..] {
            c.op = Op::Delete;
        }
        append(&*log, 0, changes).await;
        let mut q = query(1);
        q.op = Some(Op::Insert);
        let samples = read(&log, &Transform::identity(), &q).await;
        assert_eq!(keys(&samples), [(0, 0)]);
        assert_eq!(samples.scanned, 20);
    }

    fn hub(log: Arc<dyn LogStore>) -> Arc<TailHub> {
        Arc::new(TailHub::new(
            BTreeMap::from([(main(), log)]),
            Arc::new(schemas()),
            64,
        ))
    }

    /// Appends one change to `partition` after `delay`.
    fn append_later(log: Arc<dyn LogStore>, partition: u32, delay: Duration) {
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            append(&*log, partition, vec![at(100, 100)]).await;
        });
    }

    #[tokio::test]
    async fn latest_waits_for_new_changes() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(2));
        let hub = hub(Arc::clone(&log));
        let mut q = query(1);
        q.wait = Duration::from_secs(2);
        append_later(Arc::clone(&log), 1, Duration::from_millis(100));
        let started = Instant::now();
        let samples = latest(
            &log,
            Some(&hub),
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
        )
        .await
        .unwrap();
        assert!(started.elapsed() < q.wait, "returned before the wait ended");
        assert_eq!(keys(&samples), [(1, 0)]);
        assert_eq!((samples.from_log, samples.waited), (0, 1));
        assert!(samples.items[0].change.schema.is_some());
    }

    #[tokio::test]
    async fn latest_waits_by_polling() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(2));
        append(&*log, 0, vec![at(1, 1)]).await;
        let mut q = query(2);
        q.wait = Duration::from_secs(2);
        append_later(Arc::clone(&log), 1, Duration::from_millis(100));
        let started = Instant::now();
        let mut waiter = PollWaiter::new(Arc::clone(&log));
        let samples = latest_with(
            &log,
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
            &mut waiter,
        )
        .await
        .unwrap();
        assert!(started.elapsed() < q.wait, "returned before the wait ended");
        // The appended change is the newer one.
        assert_eq!(keys(&samples), [(1, 0), (0, 0)]);
        assert_eq!((samples.from_log, samples.waited), (1, 1));
    }

    #[tokio::test]
    async fn latest_empty_returns_after_wait() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(2));
        let hub = hub(Arc::clone(&log));
        let mut q = query(5);
        q.wait = Duration::from_millis(300);
        let started = Instant::now();
        let samples = latest(
            &log,
            Some(&hub),
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
        )
        .await
        .unwrap();
        let took = started.elapsed();
        assert!(samples.items.is_empty());
        assert_eq!((samples.from_log, samples.waited), (0, 0));
        assert!(
            took >= q.wait && took < q.wait + Duration::from_millis(200),
            "{took:?}"
        );

        let started = Instant::now();
        let mut waiter = PollWaiter::new(Arc::clone(&log));
        let samples = latest_with(
            &log,
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
            &mut waiter,
        )
        .await
        .unwrap();
        let took = started.elapsed();
        assert!(samples.items.is_empty());
        assert!(
            took >= q.wait && took < q.wait + Duration::from_millis(200),
            "{took:?}"
        );

        // No hub: no waiting at all.
        let started = Instant::now();
        let samples = latest(
            &log,
            None,
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
        )
        .await
        .unwrap();
        assert!(samples.items.is_empty());
        assert!(started.elapsed() < Duration::from_millis(100));
    }

    /// Fails every lookup.
    struct Down;

    #[async_trait]
    impl SchemaRegistry for Down {
        async fn register(&self, _: NewSchema) -> Result<Registered, SchemaError> {
            Err(SchemaError::Backend("registry down".into()))
        }
        async fn get(
            &self,
            _: &SourceId,
            _: &str,
            _: &str,
            _: u32,
        ) -> Result<Option<Arc<TableSchema>>, SchemaError> {
            Err(SchemaError::Backend("registry down".into()))
        }
        async fn history(&self, _: &SourceId) -> Result<Vec<TableSchema>, SchemaError> {
            Err(SchemaError::Backend("registry down".into()))
        }
        async fn forget(&self, _: &SourceId, _: &str, _: &str) -> Result<u64, SchemaError> {
            Err(SchemaError::Backend("registry down".into()))
        }
    }

    #[tokio::test]
    async fn latest_keeps_a_sample_whose_schema_is_missing() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        append(&*log, 0, vec![at(1, 1), at(2, 2)]).await;
        let samples = latest(
            &log,
            None,
            &SchemaCache::new(Arc::new(Down)),
            &main(),
            "orders",
            &Transform::identity(),
            &query(5),
        )
        .await
        .unwrap();
        assert_eq!(samples.items.len(), 2);
        assert!(samples.items.iter().all(|s| s.change.schema.is_none()));
    }

    /// A backfill row of `main`'s `public.t`: no commit time.
    fn backfilled(key: i64) -> Change {
        let mut change = walle_testkit::change("main", key as u64, key);
        change.origin = Origin::Backfill {
            backfill_id: "bf".into(),
            pipelines: None,
        };
        change.op = Op::Read;
        change
    }

    #[tokio::test]
    async fn latest_backfill_rows_take_turns_with_changes() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(2));
        // Partition 0: a change committed at 1000 beneath a backfill row; partition 1: changes
        // committed at 10 and 20.
        append(&*log, 0, vec![at(1000, 1), backfilled(2)]).await;
        append(&*log, 1, vec![at(10, 3), at(20, 4)]).await;
        let samples = read(&log, &Transform::identity(), &query(3)).await;
        // Turns while a head is a backfill row (the change first among equals), then by commit
        // time: the change at 1000 is not hidden beneath the backfill row.
        assert_eq!(keys(&samples), [(1, 1), (0, 1), (0, 0)]);

        // A partition of backfill rows neither takes every sample nor is starved.
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(2));
        append(&*log, 0, (1..=3).map(backfilled).collect()).await;
        append(&*log, 1, (1..=3).map(|i| at(i * 10, i + 10)).collect()).await;
        let samples = read(&log, &Transform::identity(), &query(4)).await;
        assert_eq!(keys(&samples), [(1, 2), (0, 2), (1, 1), (0, 1)]);
    }

    /// A [`MemoryLog`] that counts reads, and whose `wait_for` can fail.
    struct Flaky {
        inner: MemoryLog,
        reads: AtomicUsize,
        fail_wait: bool,
    }

    impl Flaky {
        fn new(partitions: u32, fail_wait: bool) -> Self {
            Self {
                inner: MemoryLog::new(partitions),
                reads: AtomicUsize::new(0),
                fail_wait,
            }
        }
    }

    #[async_trait]
    impl LogStore for Flaky {
        fn partitions(&self) -> u32 {
            self.inner.partitions()
        }
        async fn shared_end(&self, partition: u32) -> Result<Offset, LogError> {
            self.inner.shared_end(partition).await
        }
        async fn append(
            &self,
            lease: &WriterLease,
            partition: u32,
            batch: Vec<Change>,
        ) -> Result<OffsetRange, LogError> {
            self.inner.append(lease, partition, batch).await
        }
        async fn read(
            &self,
            partition: u32,
            from: Offset,
            max: usize,
        ) -> Result<Vec<LogEntry>, LogError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.read(partition, from, max).await
        }
        async fn end(&self, partition: u32) -> Result<Offset, LogError> {
            self.inner.end(partition).await
        }
        async fn wait_for(
            &self,
            partition: u32,
            after: Offset,
            timeout: Duration,
        ) -> Result<bool, LogError> {
            if self.fail_wait {
                return Err(LogError::NoSuchPartition(partition));
            }
            self.inner.wait_for(partition, after, timeout).await
        }
        async fn commit(
            &self,
            group: &ConsumerGroup,
            lease: &ConsumerLease,
            partition: u32,
            next: Offset,
        ) -> Result<(), LogError> {
            self.inner.commit(group, lease, partition, next).await
        }
        async fn committed(
            &self,
            group: &ConsumerGroup,
            partition: u32,
        ) -> Result<Option<Offset>, LogError> {
            self.inner.committed(group, partition).await
        }
        async fn join(
            &self,
            group: &ConsumerGroup,
            lease: &ConsumerLease,
            partition: u32,
        ) -> Result<Offset, LogError> {
            self.inner.join(group, lease, partition).await
        }
        async fn claim(
            &self,
            group: &ConsumerGroup,
            lease: &ConsumerLease,
            partition: u32,
        ) -> Result<Offset, LogError> {
            self.inner.claim(group, lease, partition).await
        }

        async fn join_at(
            &self,
            group: &ConsumerGroup,
            lease: &ConsumerLease,
            partition: u32,
            at: Offset,
        ) -> Result<Offset, LogError> {
            self.inner.join_at(group, lease, partition, at).await
        }

        async fn claim_existing(
            &self,
            group: &ConsumerGroup,
            lease: &ConsumerLease,
            partition: u32,
        ) -> Result<Option<Offset>, LogError> {
            self.inner.claim_existing(group, lease, partition).await
        }

        async fn commit_existing(
            &self,
            group: &ConsumerGroup,
            lease: &ConsumerLease,
            partition: u32,
            next: Offset,
        ) -> Result<(), LogError> {
            self.inner
                .commit_existing(group, lease, partition, next)
                .await
        }

        async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
            self.inner.first_offset_at(partition, at_us).await
        }

        async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
            self.inner.oldest(partition).await
        }
        async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError> {
            self.inner.identity(group).await
        }
        async fn floor(
            &self,
            group: &ConsumerGroup,
            partition: u32,
        ) -> Result<Option<Floor>, LogError> {
            self.inner.floor(group, partition).await
        }
    }

    #[tokio::test]
    async fn latest_keeps_what_it_found_when_polling_fails() {
        let log: Arc<dyn LogStore> = Arc::new(Flaky::new(1, true));
        append(&*log, 0, vec![at(1, 1)]).await;
        let mut q = query(5);
        q.wait = Duration::from_secs(5);
        let started = Instant::now();
        let mut waiter = PollWaiter::new(Arc::clone(&log));
        let samples = latest_with(
            &log,
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
            &mut waiter,
        )
        .await
        .unwrap();
        assert_eq!(keys(&samples), [(0, 0)]);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "stopped waiting"
        );
    }

    #[tokio::test]
    async fn latest_reads_no_window_past_the_limit() {
        let flaky = Arc::new(Flaky::new(1, false));
        let log: Arc<dyn LogStore> = flaky.clone();
        // Limit 1: windows of 4. The match is the oldest of the first window, [4, 8).
        let mut changes: Vec<Change> = (0..8).map(|i| at(i, i)).collect();
        for c in &mut changes[5..] {
            c.op = Op::Delete;
        }
        append(&*log, 0, changes).await;
        let mut q = query(1);
        q.op = Some(Op::Insert);
        let samples = read(&log, &Transform::identity(), &q).await;
        assert_eq!(keys(&samples), [(0, 4)]);
        assert_eq!(flaky.reads.load(Ordering::SeqCst), 1, "no refill once done");
    }

    /// Counts arms and releases; never waits.
    #[derive(Default)]
    struct Tracking {
        armed: usize,
        released: usize,
    }

    #[async_trait]
    impl Waiter for Tracking {
        async fn arm(&mut self) {
            self.armed += 1;
        }
        fn release(&mut self) {
            self.released += 1;
        }
        async fn wait(&mut self, _: &mut [Offset], _: Instant) -> Result<Vec<TailEntry>, LogError> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn latest_releases_the_waiter() {
        let log: Arc<dyn LogStore> = Arc::new(MemoryLog::new(1));
        let mut q = query(1);
        q.wait = Duration::from_millis(10);
        let mut waiter = Tracking::default();
        latest_with(
            &log,
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
            &mut waiter,
        )
        .await
        .unwrap();
        assert_eq!((waiter.armed, waiter.released), (1, 1));

        // The hub's subscription is given back.
        let hub = hub(Arc::clone(&log));
        let mut waiter = HubWaiter::new(Arc::clone(&hub), main());
        latest_with(
            &log,
            &schemas(),
            &main(),
            "orders",
            &Transform::identity(),
            &q,
            &mut waiter,
        )
        .await
        .unwrap();
        assert!(waiter.receiver.is_none());
    }
}
