//! Handing changes from a source to the durable log.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::FutureExt as _;
use futures::channel::oneshot;
use futures::future::{BoxFuture, Shared};
use tokio::sync::watch;

use crate::cluster::LeaseGuard;
use crate::log::{LogError, LogStore, WriterLease};
use crate::partition_for;
use crate::retention::LimitKind;
use crate::{Change, SourceId};

/// Resolves once a dispatched batch is durable, or with the error that stopped it.
pub type EmitFuture = BoxFuture<'static, Result<(), LogError>>;

pub trait Emitter: Send + Sync {
    /// Fix `batch`'s place after every earlier `dispatch` and start it; the future resolves once
    /// `batch` is durable or with the error that stopped it. Once any dispatched emit has failed,
    /// every append not yet started and every later dispatch fails with `LogError::Poisoned`
    /// without writing, until `reset`.
    ///
    /// The work runs whether or not the future is polled; dropping it does not cancel it.
    fn dispatch(&self, batch: Vec<Change>) -> EmitFuture;

    /// Like `dispatch`, as writer `writer` with this emitter's epoch, in the same per-partition
    /// order and under the same poison rule: it is ordered against `dispatch`es of the reader's own
    /// writer, and a failure poisons both.
    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture;

    /// The writer epoch this emitter appends with.
    fn epoch(&self) -> u64;

    /// Record this emitter's epoch for its own writer and for each of `writers`, with one empty
    /// append each, so an older process's later appends as those writers are fenced. Ordered and
    /// poisoned like `dispatch`.
    fn fence(&self, writers: &[&str]) -> EmitFuture;

    /// Clear a failure. Only valid when every dispatched future has resolved.
    fn reset(&self);

    /// Whether this emitter's writer still holds the lease it appends under: `None` when it
    /// appends under no lease (`cluster.mode: single`), else the guard's validity. In distributed
    /// mode a reader checks it right before a system-DB write a stale leader must not make, and
    /// only `Some(true)` allows an action that exists in distributed mode only (terminating a
    /// stale walsender), so single mode can never take it (see `LogEmitter::with_guard`).
    fn holds_lease(&self) -> Option<bool> {
        None
    }
}

impl dyn Emitter {
    /// Dispatch `batch` and wait until it is durable. Sources may ack their position after `Ok`.
    pub async fn emit(&self, batch: Vec<Change>) -> Result<(), LogError> {
        self.dispatch(batch).await
    }
}

/// Why appends are held: the pipelines whose backlog is full (`discard: block`), and the limits
/// each reached.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Blocked {
    pub pipelines: Vec<String>,
    pub reasons: Vec<LimitKind>,
}

impl Blocked {
    /// One reason holding every block in `blocked`: their pipelines and limits, each once, in
    /// order. `None` when `blocked` is empty.
    pub fn merge<'a>(blocked: impl IntoIterator<Item = &'a Blocked>) -> Option<Blocked> {
        let mut pipelines = BTreeSet::new();
        let mut reasons = BTreeSet::new();
        let mut any = false;
        for b in blocked {
            any = true;
            pipelines.extend(b.pipelines.iter().cloned());
            reasons.extend(b.reasons.iter().copied());
        }
        any.then(|| Blocked {
            pipelines: pipelines.into_iter().collect(),
            reasons: reasons.into_iter().collect(),
        })
    }
}

/// The sources whose appends are held, with why (decision N7).
pub type BlockMap = BTreeMap<SourceId, Blocked>;

/// Holds a [`LogEmitter`]'s appends while its source has an entry in the published [`BlockMap`];
/// cheap to clone.
///
/// A gate made by [`AppendGate::channel`] is unscoped: any entry holds it. [`for_source`]
/// scopes a gate to one source, so another source's block leaves it open.
///
/// If the sending side goes away the gate opens: nothing could ever lift the block.
///
/// [`for_source`]: AppendGate::for_source
#[derive(Debug, Clone, Default)]
pub struct AppendGate {
    rx: Option<watch::Receiver<BlockMap>>,
    /// `None`: unscoped.
    source: Option<SourceId>,
}

impl AppendGate {
    /// A gate that never blocks.
    pub fn open() -> Self {
        Self::default()
    }

    /// An unscoped gate, blocked while the sender's map has any entry; it starts open.
    pub fn channel() -> (watch::Sender<BlockMap>, Self) {
        let (tx, rx) = watch::channel(BlockMap::new());
        (
            tx,
            Self {
                rx: Some(rx),
                source: None,
            },
        )
    }

    /// The same channel, held only while `source` has an entry.
    pub fn for_source(&self, source: &SourceId) -> AppendGate {
        Self {
            rx: self.rx.clone(),
            source: Some(source.clone()),
        }
    }

    /// Why appends are held right now, if they are: the gate's source's entry, or for an
    /// unscoped gate every entry merged.
    pub fn blocked(&self) -> Option<Blocked> {
        let rx = self.rx.as_ref()?;
        let map = rx.borrow();
        match &self.source {
            Some(source) => map.get(source).cloned(),
            None => Blocked::merge(map.values()),
        }
    }

    /// The published entries this gate looks at: the whole map for an unscoped gate, its
    /// source's entry for a scoped one.
    pub fn blocked_map(&self) -> BlockMap {
        let Some(rx) = &self.rx else {
            return BlockMap::new();
        };
        let map = rx.borrow();
        match &self.source {
            Some(source) => map
                .get_key_value(source)
                .map(|(s, b)| (s.clone(), b.clone()))
                .into_iter()
                .collect(),
            None => map.clone(),
        }
    }

    /// Return once the gate is open (at once when it is).
    pub async fn wait_open(&mut self) {
        let source = self.source.as_ref();
        if let Some(rx) = &mut self.rx {
            // `Err` means the sender is gone, which opens the gate for good.
            let _ = rx.wait_for(|map| !holds(source, map)).await;
        }
    }
}

/// Whether `map` holds a gate scoped to `source` (`None`: unscoped, held by any entry).
fn holds(source: Option<&SourceId>, map: &BlockMap) -> bool {
    match source {
        Some(source) => map.contains_key(source),
        None => !map.is_empty(),
    }
}

/// Completion of one partition's part of a dispatched batch: `true` once appended, `false` if it
/// failed or was skipped as poisoned (or its task went away).
type Tail = Shared<oneshot::Receiver<bool>>;

/// Emits into a `LogStore`, routing each change by `partition_for(group_key)`.
///
/// Dispatches pipeline: each partition's part of a batch runs in its own task as soon as the
/// same partition's part of the previous batch has been appended, so one writer's appends to a
/// partition stay sequential and in dispatch (position) order, while different partitions and
/// later batches overlap. This is what `LogStore::append` replay dedupe needs.
///
/// Not atomic across partitions: on error some partitions may already hold their part of this
/// and later batches. A failed append poisons the emitter, so no append that has not started yet
/// runs until `reset`; each partition therefore holds a prefix of the dispatched batches. The
/// caller must not ack and, after every dispatched future resolved, resets and re-emits from its
/// last acked position under the same lease; replay dedupe then skips exactly the parts already
/// appended.
pub struct LogEmitter {
    log: Arc<dyn LogStore>,
    lease: WriterLease,
    /// Per partition, the completion of the last dispatched append.
    tails: Mutex<HashMap<u32, Tail>>,
    poisoned: Arc<AtomicBool>,
    gate: AppendGate,
    /// The lease the writer appends under (distributed mode), checked before every append.
    guard: Option<LeaseGuard>,
}

impl LogEmitter {
    pub fn new(log: Arc<dyn LogStore>, lease: WriterLease) -> Self {
        Self {
            log,
            lease,
            tails: Mutex::default(),
            poisoned: Arc::default(),
            gate: AppendGate::open(),
            guard: None,
        }
    }

    /// Run every append (fences included) only while `guard` is valid: one started after its
    /// deadline, or after the coordinator marked it lost, fails with [`LogError::LeaseLost`]
    /// without reaching the store, and poisons the emitter like any failed append, so nothing
    /// later runs and the source acknowledges nothing past it. An append already in the store
    /// when the guard expires is not interrupted: a newer leader's fence settles it (it commits
    /// before the fence, or is `Fenced`). Distributed mode only.
    #[must_use]
    pub fn with_guard(mut self, guard: LeaseGuard) -> Self {
        self.guard = Some(guard);
        self
    }

    /// Hold every non-empty append while `gate` is closed. An append waiting at the gate keeps its
    /// place in its partition's chain, so order and the poison rule are unchanged; empty appends
    /// (`fence`) never wait.
    #[must_use]
    pub fn with_gate(mut self, gate: AppendGate) -> Self {
        self.gate = gate;
        self
    }

    fn poisoned_error(writer: &str) -> LogError {
        LogError::Poisoned {
            writer: writer.to_owned(),
        }
    }

    /// The shared dispatch path: queue each `(lease, partition, changes)` after the previous
    /// append to its partition, whichever writer made it.
    fn dispatch_parts(&self, parts: Vec<(WriterLease, u32, Vec<Change>)>) -> EmitFuture {
        if self.poisoned.load(Ordering::SeqCst) {
            let err = Self::poisoned_error(&self.lease.writer);
            return async move { Err(err) }.boxed();
        }
        let mut tails = self.tails.lock().unwrap_or_else(PoisonError::into_inner);
        let tasks: Vec<_> = parts
            .into_iter()
            .map(|(lease, partition, changes)| {
                let (done, cell) = oneshot::channel();
                let previous = tails.insert(partition, cell.shared());
                let log = Arc::clone(&self.log);
                let poisoned = Arc::clone(&self.poisoned);
                let mut gate = self.gate.clone();
                let guard = self.guard.clone();
                tokio::spawn(async move {
                    let previous_ok = match previous {
                        Some(previous) => previous.await.unwrap_or(false),
                        None => true,
                    };
                    if !previous_ok || poisoned.load(Ordering::SeqCst) {
                        let _ = done.send(false);
                        return Err(Self::poisoned_error(&lease.writer));
                    }
                    if !changes.is_empty() {
                        gate.wait_open().await;
                        // A failure while this append waited skips it like any later one.
                        if poisoned.load(Ordering::SeqCst) {
                            let _ = done.send(false);
                            return Err(Self::poisoned_error(&lease.writer));
                        }
                    }
                    if let Some(guard) = &guard
                        && !guard.is_valid()
                    {
                        // Like a failed append: it poisons before its cell resolves.
                        poisoned.store(true, Ordering::SeqCst);
                        let _ = done.send(false);
                        return Err(LogError::LeaseLost {
                            writer: lease.writer.clone(),
                            epoch: lease.epoch,
                        });
                    }
                    // A panicking append fails like any other, so it poisons before its cell
                    // resolves.
                    let result = AssertUnwindSafe(log.append(&lease, partition, changes))
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|_| Err(LogError::Backend("log append panicked".into())));
                    if result.is_err() {
                        // Before this append's cell resolves, so no later append can miss it.
                        poisoned.store(true, Ordering::SeqCst);
                    }
                    let _ = done.send(result.is_ok());
                    result.map(drop)
                })
            })
            .collect();
        drop(tails);
        let poisoned = Arc::clone(&self.poisoned);
        async move {
            let mut first_error = None;
            for joined in futures::future::join_all(tasks).await {
                let result = joined.unwrap_or_else(|e| {
                    // The task went away (aborted at runtime shutdown): nothing later may run.
                    poisoned.store(true, Ordering::SeqCst);
                    Err(LogError::Backend(Box::new(e)))
                });
                let Err(e) = result else { continue };
                // Report the failure that stopped the batch over the skips it caused.
                let replace = match &first_error {
                    None => true,
                    Some(LogError::Poisoned { .. }) => !matches!(e, LogError::Poisoned { .. }),
                    Some(_) => false,
                };
                if replace {
                    first_error = Some(e);
                }
            }
            first_error.map_or(Ok(()), Err)
        }
        .boxed()
    }

    fn group(
        &self,
        lease: &WriterLease,
        batch: Vec<Change>,
    ) -> Vec<(WriterLease, u32, Vec<Change>)> {
        let partitions = self.log.partitions();
        let mut groups: BTreeMap<u32, Vec<Change>> = BTreeMap::new();
        for change in batch {
            groups
                .entry(partition_for(&change.group_key(), partitions))
                .or_default()
                .push(change);
        }
        groups
            .into_iter()
            .map(|(partition, changes)| (lease.clone(), partition, changes))
            .collect()
    }
}

impl Emitter for LogEmitter {
    fn dispatch(&self, batch: Vec<Change>) -> EmitFuture {
        self.dispatch_parts(self.group(&self.lease, batch))
    }

    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture {
        let lease = WriterLease {
            writer: writer.to_owned(),
            epoch: self.lease.epoch,
        };
        self.dispatch_parts(self.group(&lease, batch))
    }

    fn epoch(&self) -> u64 {
        self.lease.epoch
    }

    fn fence(&self, writers: &[&str]) -> EmitFuture {
        let parts = std::iter::once(self.lease.writer.as_str())
            .chain(writers.iter().copied())
            .map(|writer| {
                let lease = WriterLease {
                    writer: writer.to_owned(),
                    epoch: self.lease.epoch,
                };
                (lease, 0, Vec::new())
            })
            .collect();
        self.dispatch_parts(parts)
    }

    fn reset(&self) {
        self.tails
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.poisoned.store(false, Ordering::SeqCst);
    }

    fn holds_lease(&self) -> Option<bool> {
        self.guard.as_ref().map(LeaseGuard::is_valid)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use async_trait::async_trait;
    use tokio::sync::Notify;

    use super::*;
    use crate::log::{
        ConsumerGroup, ConsumerLease, Floor, LogEntry, LogId, LogIdentity, Offset, OffsetRange,
        OldestRetained,
    };
    use crate::{Op, Origin, Position, Row, Value};

    /// The map blocking source `src` (the emitter tests' source) for `blocked`.
    fn blocks(blocked: Blocked) -> BlockMap {
        BlockMap::from([(SourceId::from("src"), blocked)])
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Mark {
        Start,
        End,
    }

    /// One recorded append: `(mark, partition, batch)`; a batch is the first change's lsn / 10.
    type Event = (Mark, u32, u64);

    /// The last appended position and the idempotency keys appended at it.
    type Dedupe = (Position, HashSet<[u8; 16]>);

    #[derive(Default)]
    struct State {
        data: Vec<Vec<Change>>,
        /// Per `(writer, partition)`.
        dedupe: HashMap<(String, u32), Dedupe>,
        events: Vec<Event>,
        /// `(writer, epoch, partition, batch)` of every append, in start order.
        appends: Vec<(String, u64, u32, u64)>,
    }

    /// An in-memory log with replay dedupe that records when each append starts and ends, and
    /// can hold or fail the append of one `(partition, batch)`.
    struct TestLog {
        partitions: u32,
        state: Mutex<State>,
        gate: Option<(u32, u64, Arc<Notify>)>,
        /// Fails the first append of this `(partition, batch)`.
        fail: Option<(u32, u64)>,
        /// Panics in every append of this `(partition, batch)`.
        panic: Option<(u32, u64)>,
        failed: AtomicBool,
    }

    impl TestLog {
        fn new(partitions: u32) -> Self {
            Self {
                partitions,
                state: Mutex::new(State {
                    data: vec![Vec::new(); partitions as usize],
                    ..State::default()
                }),
                gate: None,
                fail: None,
                panic: None,
                failed: AtomicBool::new(false),
            }
        }

        fn events(&self) -> Vec<Event> {
            self.state.lock().unwrap().events.clone()
        }

        fn partition(&self, p: u32) -> Vec<Change> {
            self.state.lock().unwrap().data[p as usize].clone()
        }

        fn appends(&self) -> Vec<(String, u64, u32, u64)> {
            self.state.lock().unwrap().appends.clone()
        }

        fn index(&self, event: Event) -> Option<usize> {
            self.events().iter().position(|e| *e == event)
        }
    }

    fn batch_of(change: &Change) -> u64 {
        change.position.as_postgres().unwrap().0 / 10
    }

    #[async_trait]
    impl LogStore for TestLog {
        fn partitions(&self) -> u32 {
            self.partitions
        }

        async fn identity(&self, _: &ConsumerGroup) -> Result<LogIdentity, LogError> {
            Ok(LogIdentity {
                id: LogId::from_u128(1),
                accepts_legacy: true,
            })
        }

        async fn shared_end(&self, _: u32) -> Result<Offset, LogError> {
            Ok(Offset(0))
        }

        async fn append(
            &self,
            lease: &WriterLease,
            partition: u32,
            batch: Vec<Change>,
        ) -> Result<OffsetRange, LogError> {
            let tag = batch.first().map_or(0, batch_of);
            {
                let mut state = self.state.lock().unwrap();
                state.events.push((Mark::Start, partition, tag));
                state
                    .appends
                    .push((lease.writer.clone(), lease.epoch, partition, tag));
            }
            if let Some((p, b, notify)) = &self.gate
                && (*p, *b) == (partition, tag)
            {
                notify.notified().await;
            }
            tokio::task::yield_now().await;
            if self.panic == Some((partition, tag)) {
                panic!("injected append panic");
            }
            if self.fail == Some((partition, tag)) && !self.failed.swap(true, Ordering::SeqCst) {
                self.state
                    .lock()
                    .unwrap()
                    .events
                    .push((Mark::End, partition, tag));
                return Err(LogError::Backend("injected".into()));
            }
            let mut state = self.state.lock().unwrap();
            let key = (lease.writer.clone(), partition);
            let start = Offset(state.data[partition as usize].len() as u64);
            for change in batch {
                let id = change.idempotency_key();
                if let Some((last, keys)) = state.dedupe.get(&key)
                    && (change.position < *last || (change.position == *last && keys.contains(&id)))
                {
                    continue;
                }
                let entry = state
                    .dedupe
                    .entry(key.clone())
                    .or_insert_with(|| (change.position.clone(), HashSet::new()));
                if entry.0 != change.position {
                    *entry = (change.position.clone(), HashSet::new());
                }
                entry.1.insert(id);
                state.data[partition as usize].push(change);
            }
            let end = Offset(state.data[partition as usize].len() as u64);
            state.events.push((Mark::End, partition, tag));
            Ok(OffsetRange { start, end })
        }

        async fn read(&self, _: u32, _: Offset, _: usize) -> Result<Vec<LogEntry>, LogError> {
            unimplemented!()
        }

        async fn end(&self, _: u32) -> Result<Offset, LogError> {
            unimplemented!()
        }

        async fn wait_for(&self, _: u32, _: Offset, _: Duration) -> Result<bool, LogError> {
            unimplemented!()
        }

        async fn commit(
            &self,
            _: &ConsumerGroup,
            _: &ConsumerLease,
            _: u32,
            _: Offset,
        ) -> Result<(), LogError> {
            unimplemented!()
        }

        async fn committed(&self, _: &ConsumerGroup, _: u32) -> Result<Option<Offset>, LogError> {
            unimplemented!()
        }

        async fn join(
            &self,
            _: &ConsumerGroup,
            _: &ConsumerLease,
            _: u32,
        ) -> Result<Offset, LogError> {
            unimplemented!()
        }

        async fn claim(
            &self,
            _: &ConsumerGroup,
            _: &ConsumerLease,
            _: u32,
        ) -> Result<Offset, LogError> {
            unimplemented!()
        }

        async fn join_at(
            &self,
            _: &ConsumerGroup,
            _: &ConsumerLease,
            _: u32,
            _: Offset,
        ) -> Result<Offset, LogError> {
            unimplemented!()
        }

        async fn claim_existing(
            &self,
            _: &ConsumerGroup,
            _: &ConsumerLease,
            _: u32,
        ) -> Result<Option<Offset>, LogError> {
            unimplemented!()
        }

        async fn commit_existing(
            &self,
            _: &ConsumerGroup,
            _: &ConsumerLease,
            _: u32,
            _: Offset,
        ) -> Result<(), LogError> {
            unimplemented!()
        }

        async fn first_offset_at(&self, _: u32, _: i64) -> Result<Offset, LogError> {
            unimplemented!()
        }

        async fn oldest(&self, _: u32) -> Result<OldestRetained, LogError> {
            unimplemented!()
        }

        async fn floor(&self, _: &ConsumerGroup, _: u32) -> Result<Option<Floor>, LogError> {
            unimplemented!()
        }
    }

    fn lease() -> WriterLease {
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        }
    }

    fn change(lsn: u64, key: i64) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: "t".into(),
            op: Op::Insert,
            key: Row(vec![Value::Int(key)]),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: Position::postgres(lsn, 0),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: None,
            trace: None,
            route: None,
        }
    }

    /// The first key that routes to `partition` of 2.
    fn key_for(partition: u32) -> i64 {
        (0..)
            .find(|&k| partition_for(&change(0, k).group_key(), 2) == partition)
            .unwrap()
    }

    /// Batch `b`: two changes for partition 0 and two for partition 1, at lsns `10b..10b+3`.
    fn batch(b: u64) -> Vec<Change> {
        let (k0, k1) = (key_for(0), key_for(1));
        vec![
            change(b * 10, k0),
            change(b * 10 + 1, k1),
            change(b * 10 + 2, k0),
            change(b * 10 + 3, k1),
        ]
    }

    async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn same_partition_appends_run_in_dispatch_order() {
        let notify = Arc::new(Notify::new());
        let log = Arc::new(TestLog {
            gate: Some((0, 1, notify.clone())),
            ..TestLog::new(2)
        });
        let emitter = LogEmitter::new(log.clone(), lease());

        let first = emitter.dispatch(batch(1));
        let second = emitter.dispatch(batch(2));
        // Batch 2's partition-1 append completes while batch 1's partition-0 append is held.
        eventually("batch 2 on partition 1", || {
            log.index((Mark::End, 1, 2)).is_some()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(log.index((Mark::End, 0, 1)), None);
        assert_eq!(log.index((Mark::Start, 0, 2)), None, "{:?}", log.events());

        notify.notify_one();
        first.await.unwrap();
        second.await.unwrap();
        let end_first = log.index((Mark::End, 0, 1)).unwrap();
        let start_second = log.index((Mark::Start, 0, 2)).unwrap();
        assert!(end_first < start_second, "{:?}", log.events());
        let lsns: Vec<_> = log
            .partition(0)
            .iter()
            .map(|c| c.position.as_postgres().unwrap().0)
            .collect();
        assert_eq!(lsns, [10, 12, 20, 22]);
    }

    #[tokio::test]
    async fn pipelined_failure_poisons_later_dispatches_and_replay_is_exact() {
        let log = Arc::new(TestLog {
            fail: Some((0, 1)),
            ..TestLog::new(2)
        });
        let emitter = LogEmitter::new(log.clone(), lease());

        let results = [
            emitter.dispatch(batch(1)),
            emitter.dispatch(batch(2)),
            emitter.dispatch(batch(3)),
        ];
        let results = futures::future::join_all(results).await;
        assert!(
            matches!(results[0], Err(LogError::Backend(_))),
            "{results:?}"
        );
        for result in &results[1..] {
            assert!(
                matches!(result, Err(LogError::Poisoned { writer }) if writer == "reader:src"),
                "{results:?}"
            );
        }
        // Nothing reached partition 0; partition 1 holds a prefix of the batches, in order.
        assert!(log.partition(0).is_empty(), "{:?}", log.partition(0));
        let held: Vec<u64> = log.partition(1).iter().map(batch_of).collect();
        let mut expected = Vec::new();
        for b in 1..=3 {
            if expected.len() < held.len() {
                expected.extend([b, b]);
            }
        }
        assert_eq!(held, expected, "partition 1 is not a prefix");

        // etl replays from its last durable checkpoint after reset.
        emitter.reset();
        let replays = [
            emitter.dispatch(batch(1)),
            emitter.dispatch(batch(2)),
            emitter.dispatch(batch(3)),
        ];
        for result in futures::future::join_all(replays).await {
            result.unwrap();
        }
        for p in 0..2 {
            let lsns: Vec<_> = log
                .partition(p)
                .iter()
                .map(|c| c.position.as_postgres().unwrap().0)
                .collect();
            let expected: Vec<u64> = (1..=3)
                .flat_map(|b| [b * 10 + u64::from(p), b * 10 + 2 + u64::from(p)])
                .collect();
            assert_eq!(lsns, expected, "partition {p}");
        }
    }

    #[tokio::test]
    async fn dispatch_after_failure_without_reset_writes_nothing() {
        let log = Arc::new(TestLog {
            fail: Some((0, 1)),
            ..TestLog::new(2)
        });
        let emitter = LogEmitter::new(log.clone(), lease());
        assert!(matches!(
            emitter.dispatch(batch(1)).await,
            Err(LogError::Backend(_))
        ));
        let before = log.events().len();

        assert!(matches!(
            emitter.dispatch(batch(2)).await,
            Err(LogError::Poisoned { .. })
        ));
        assert!(matches!(
            (&emitter as &dyn Emitter).emit(batch(3)).await,
            Err(LogError::Poisoned { .. })
        ));
        assert_eq!(log.events().len(), before, "{:?}", log.events());
        assert!(log.partition(0).is_empty());
    }

    #[tokio::test]
    async fn panicking_append_poisons_like_a_failure() {
        let log = Arc::new(TestLog {
            panic: Some((0, 1)),
            ..TestLog::new(2)
        });
        let emitter = LogEmitter::new(log.clone(), lease());
        assert!(matches!(
            emitter.dispatch(batch(1)).await,
            Err(LogError::Backend(_))
        ));
        let before = log.events().len();
        // Neither partition runs a later append, though partition 1's cell resolved `true`.
        let second = emitter.dispatch(batch(2));
        assert!(matches!(second.await, Err(LogError::Poisoned { .. })));
        assert_eq!(log.events().len(), before, "{:?}", log.events());
        assert!(log.partition(0).is_empty());
    }

    #[tokio::test]
    async fn dispatch_as_shares_partition_order_with_dispatch() {
        let notify = Arc::new(Notify::new());
        let log = Arc::new(TestLog {
            gate: Some((0, 1, notify.clone())),
            ..TestLog::new(2)
        });
        let emitter = LogEmitter::new(log.clone(), lease());
        let key = key_for(0);

        let a = emitter.dispatch(vec![change(10, key)]);
        let b = emitter.dispatch_as("backfill:s", vec![change(20, key)]);
        let c = emitter.dispatch(vec![change(30, key)]);
        eventually("A to start", || log.index((Mark::Start, 0, 1)).is_some()).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(log.index((Mark::Start, 0, 2)), None, "{:?}", log.events());

        notify.notify_one();
        a.await.unwrap();
        b.await.unwrap();
        c.await.unwrap();
        let lsns: Vec<_> = log
            .partition(0)
            .iter()
            .map(|c| c.position.as_postgres().unwrap().0)
            .collect();
        assert_eq!(lsns, [10, 20, 30]);
        assert_eq!(
            log.appends(),
            [
                ("reader:src".to_owned(), 1, 0, 1),
                ("backfill:s".to_owned(), 1, 0, 2),
                ("reader:src".to_owned(), 1, 0, 3),
            ]
        );
        assert_eq!(emitter.epoch(), 1);
    }

    #[tokio::test]
    async fn dispatch_as_failure_poisons_reader() {
        let log = Arc::new(TestLog {
            fail: Some((0, 2)),
            ..TestLog::new(2)
        });
        let emitter = LogEmitter::new(log.clone(), lease());
        let key = key_for(0);

        let a = emitter.dispatch(vec![change(10, key)]);
        let b = emitter.dispatch_as("backfill:s", vec![change(20, key)]);
        let c = emitter.dispatch(vec![change(30, key)]);
        a.await.unwrap();
        assert!(matches!(b.await, Err(LogError::Backend(_))));
        assert!(matches!(c.await, Err(LogError::Poisoned { .. })));
        assert_eq!(log.index((Mark::Start, 0, 3)), None, "{:?}", log.events());
        assert_eq!(log.partition(0).len(), 1);
        // A dispatch after the failure is refused too, from either writer.
        assert!(matches!(
            emitter
                .dispatch_as("backfill:s", vec![change(40, key)])
                .await,
            Err(LogError::Poisoned { .. })
        ));
    }

    #[tokio::test]
    async fn fence_appends_an_empty_batch_per_writer_with_the_emitter_epoch() {
        let log = Arc::new(TestLog::new(2));
        let emitter = LogEmitter::new(log.clone(), lease());

        emitter.fence(&["backfill:s", "other"]).await.unwrap();
        let mut appends = log.appends();
        appends.sort();
        assert_eq!(
            appends,
            [
                ("backfill:s".to_owned(), 1, 0, 0),
                ("other".to_owned(), 1, 0, 0),
                ("reader:src".to_owned(), 1, 0, 0),
            ]
        );
        assert!(log.partition(0).is_empty());
    }

    #[tokio::test]
    async fn gate_holds_appends_until_open() {
        let log = Arc::new(TestLog::new(2));
        let (gate_tx, gate) = AppendGate::channel();
        let emitter = LogEmitter::new(log.clone(), lease()).with_gate(gate.clone());
        assert_eq!(gate.blocked(), None);
        gate_tx
            .send(blocks(Blocked {
                pipelines: vec!["p".into()],
                reasons: vec![LimitKind::Bytes],
            }))
            .unwrap();
        assert_eq!(gate.blocked().unwrap().reasons, [LimitKind::Bytes]);

        let all = futures::future::join_all([
            emitter.dispatch(batch(1)),
            emitter.dispatch(batch(2)),
            emitter.dispatch(batch(3)),
        ]);
        let mut all = Box::pin(all);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut all)
                .await
                .is_err()
        );
        assert!(log.events().is_empty(), "{:?}", log.events());
        assert!(log.partition(0).is_empty() && log.partition(1).is_empty());

        gate_tx.send(BlockMap::new()).unwrap();
        for result in all.await {
            result.unwrap();
        }
        for p in 0..2 {
            let lsns: Vec<_> = log
                .partition(p)
                .iter()
                .map(|c| c.position.as_postgres().unwrap().0)
                .collect();
            let expected: Vec<u64> = (1..=3)
                .flat_map(|b| [b * 10 + u64::from(p), b * 10 + 2 + u64::from(p)])
                .collect();
            assert_eq!(lsns, expected, "partition {p}");
        }
    }

    #[tokio::test]
    async fn fence_passes_a_closed_gate() {
        let log = Arc::new(TestLog::new(2));
        let (gate_tx, gate) = AppendGate::channel();
        let emitter = LogEmitter::new(log.clone(), lease()).with_gate(gate);
        gate_tx
            .send(blocks(Blocked {
                pipelines: vec![],
                reasons: vec![LimitKind::Age],
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), emitter.fence(&["backfill:s"]))
            .await
            .expect("fence is not held")
            .unwrap();
        assert_eq!(log.appends().len(), 2);
    }

    #[tokio::test]
    async fn gate_keeps_backfill_order() {
        let log = Arc::new(TestLog::new(2));
        let (gate_tx, gate) = AppendGate::channel();
        let emitter = LogEmitter::new(log.clone(), lease()).with_gate(gate);
        let key = key_for(0);
        gate_tx
            .send(blocks(Blocked {
                pipelines: vec![],
                reasons: vec![LimitKind::Messages],
            }))
            .unwrap();

        let a = emitter.dispatch(vec![change(10, key)]);
        let b = emitter.dispatch_as("backfill:s", vec![change(20, key)]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(log.appends().is_empty());
        gate_tx.send(BlockMap::new()).unwrap();
        a.await.unwrap();
        b.await.unwrap();
        assert_eq!(
            log.appends(),
            [
                ("reader:src".to_owned(), 1, 0, 1),
                ("backfill:s".to_owned(), 1, 0, 2),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn append_after_the_guard_deadline_is_lease_lost_and_poisons() {
        use crate::cluster::{LeaseName, TokioClock};
        let log = Arc::new(TestLog::new(2));
        let (_control, guard) = LeaseGuard::issue(
            LeaseName::Reader {
                source: "src".into(),
            },
            1,
            tokio::time::Instant::now() + Duration::from_secs(5),
            Arc::new(TokioClock),
        );
        let emitter = LogEmitter::new(log.clone(), lease()).with_guard(guard);
        assert_eq!(emitter.holds_lease(), Some(true));
        emitter.dispatch(batch(1)).await.unwrap();
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(emitter.holds_lease(), Some(false));
        let before = log.appends().len();
        let first = emitter.dispatch(batch(2));
        let second = emitter.dispatch(batch(3));
        assert!(
            matches!(first.await, Err(LogError::LeaseLost { ref writer, epoch: 1 }) if writer == "reader:src"),
        );
        assert!(second.await.is_err());
        // Nothing reached the store, fences neither; the emitter stays poisoned.
        assert!(matches!(
            emitter.fence(&["backfill:src"]).await,
            Err(LogError::Poisoned { .. })
        ));
        assert_eq!(log.appends().len(), before, "{:?}", log.appends());
        emitter.reset();
        assert!(matches!(
            emitter.fence(&["backfill:src"]).await,
            Err(LogError::LeaseLost { .. })
        ));
        assert_eq!(log.appends().len(), before);
    }

    #[test]
    fn emitter_without_a_guard_has_no_lease() {
        let emitter = LogEmitter::new(Arc::new(TestLog::new(1)), lease());
        assert_eq!(emitter.holds_lease(), None);
    }

    #[tokio::test]
    async fn dropping_the_gate_sender_opens_it() {
        let log = Arc::new(TestLog::new(2));
        let (gate_tx, gate) = AppendGate::channel();
        let emitter = LogEmitter::new(log.clone(), lease()).with_gate(gate);
        gate_tx
            .send(blocks(Blocked {
                pipelines: vec![],
                reasons: vec![LimitKind::Age],
            }))
            .unwrap();
        let held = emitter.dispatch(batch(1));
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(gate_tx);
        tokio::time::timeout(Duration::from_secs(5), held)
            .await
            .expect("sender gone opens the gate")
            .unwrap();
    }

    fn why(pipeline: &str, reason: LimitKind) -> Blocked {
        Blocked {
            pipelines: vec![pipeline.into()],
            reasons: vec![reason],
        }
    }

    /// Whether `gate.wait_open()` returns within a short wait.
    async fn opens(gate: &AppendGate) -> bool {
        let mut gate = gate.clone();
        tokio::time::timeout(Duration::from_millis(50), gate.wait_open())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn gate_for_source_ignores_other_sources() {
        let (tx, gate) = AppendGate::channel();
        let (a, b) = (SourceId::from("a"), SourceId::from("b"));
        let gate_a = gate.for_source(&a);
        tx.send_replace(BlockMap::from([(b.clone(), why("pb", LimitKind::Bytes))]));
        assert!(opens(&gate_a).await, "b's block leaves a open");
        assert_eq!(gate_a.blocked(), None);
        assert!(gate_a.blocked_map().is_empty());

        tx.send_replace(BlockMap::from([
            (a.clone(), why("pa", LimitKind::Messages)),
            (b.clone(), why("pb", LimitKind::Bytes)),
        ]));
        assert!(!opens(&gate_a).await, "a's block holds a");
        assert_eq!(gate_a.blocked(), Some(why("pa", LimitKind::Messages)));
        assert_eq!(
            gate_a.blocked_map(),
            BlockMap::from([(a.clone(), why("pa", LimitKind::Messages))])
        );
        let mut waiting = gate_a.clone();
        let wait = tokio::spawn(async move { waiting.wait_open().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!wait.is_finished());
        tx.send_replace(BlockMap::from([(b, why("pb", LimitKind::Bytes))]));
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("removing a's entry opens it")
            .unwrap();
    }

    #[tokio::test]
    async fn unscoped_gate_reports_any_block() {
        let (tx, gate) = AppendGate::channel();
        assert!(opens(&gate).await);
        assert_eq!(gate.blocked(), None);
        tx.send_replace(BlockMap::from([
            (SourceId::from("a"), why("p2", LimitKind::Messages)),
            (SourceId::from("b"), why("p1", LimitKind::Bytes)),
        ]));
        assert!(!opens(&gate).await, "any entry holds an unscoped gate");
        assert_eq!(
            gate.blocked(),
            Some(Blocked {
                pipelines: vec!["p1".into(), "p2".into()],
                reasons: vec![LimitKind::Messages, LimitKind::Bytes],
            })
        );
        assert_eq!(gate.blocked_map().len(), 2);
        tx.send_replace(BlockMap::new());
        assert!(opens(&gate).await);
        // A gate with no channel never holds, scoped or not.
        let open = AppendGate::open();
        assert!(opens(&open.for_source(&SourceId::from("a"))).await);
        assert!(open.blocked_map().is_empty());
    }
}
