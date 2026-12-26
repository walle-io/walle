use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::{Mutex, MutexGuard, Notify};
use walle_core::audit::{AuditEvent, AuditResult};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Deleted, Floor, LogEntry, LogError, LogId, LogIdentity,
    LogNamespaces, LogStore, Namespace, Offset, OffsetRange, OldestRetained, ReplayWarnings,
    SHARED_NAMESPACE, WriterLease,
};
use walle_core::parking::OwnerFence;
use walle_core::replay::{ReplayError, ReplayRange, ReplaySpec};
use walle_core::retention::{
    BatchSpan, Discard, DiscardKind, FORGET_GROUP_ACTION, FloorRaise, ForgetBy, GroupUsage,
    LogRetention, LogUsage, PartitionUsage, ReplayHold, Trimmed, UnconsumedBound, is_replay_group,
};
use walle_core::{Change, Position, SourceId};

/// In-memory `LogNamespaces` and `LogRetention` for tests. Not durable. Batches are kept as
/// appended, with the length of their JSON encoding as their bytes (what `PgLog` stores), so
/// retention trims whole batches like a SQL backend.
///
/// Laid out like `PgLog` (decisions N1, N2): slot 0 is the frozen shared range, physical
/// partitions `0..n`; each namespace opened later takes the next slot, physical partitions
/// `[slot * n, slot * n + n)`, each starting at its shared partition's end.
///
/// A `MemoryLog` is itself a `LogStore`: the view of namespace [`MemoryLog::DEFAULT_NAMESPACE`],
/// created on first use, for tests that need one stream and no namespaces. Its `LogRetention`
/// covers every namespace and the shared range as `PgLog`'s does (decision N6): usage lists
/// physical partitions, trims take one ([`MemoryLog::default_physical`] maps the default
/// namespace's logical partitions).
///
/// A clone is the same log.
#[derive(Clone)]
pub struct MemoryLog {
    inner: Arc<Inner>,
}

struct Inner {
    partitions: u32,
    state: Mutex<State>,
    replay_warnings: ReplayWarnings,
    /// The log's identity, shared by every view (decision L1).
    id: LogId,
    /// The groups whose unidentified sink positions the log accepts; `None`: every group.
    legacy_groups: Option<BTreeSet<String>>,
    /// Test hook: [`LogRetention::usage`] fails.
    fail_usage: AtomicBool,
}

/// The view of one namespace of a [`MemoryLog`].
struct MemoryView {
    inner: Arc<Inner>,
    namespace: String,
}

struct State {
    /// By id, the shared range included.
    namespaces: BTreeMap<String, Namespace>,
    /// The slot the next namespace takes.
    next_slot: u32,
    /// By physical partition.
    data: BTreeMap<u32, Partition>,
    epochs: HashMap<String, u64>,
    /// Consumer rows, by `(group, logical partition)`.
    commits: HashMap<(ConsumerGroup, u32), Offset>,
    consumer_epochs: HashMap<(ConsumerGroup, u32), u64>,
    /// The namespace `join`/`claim` recorded on a consumer row; absent: none yet.
    consumer_namespaces: HashMap<(ConsumerGroup, u32), Option<String>>,
    floors: HashMap<(ConsumerGroup, u32), Floor>,
    /// By `(writer, logical partition)`.
    positions: HashMap<(String, u32), Dedupe>,
    /// Orphaned group → first seen.
    orphans: BTreeMap<String, i64>,
    /// `(seq, discard)`, in sequence order.
    discards: Vec<(i64, Discard)>,
    /// What `forget_group` audited.
    audit: Vec<AuditEvent>,
}

/// Holds a [`MemoryLog`]'s consumer epochs after a passed fence check (see
/// [`MemoryLog::hold_fence`]).
pub(crate) struct FenceGuard<'a>(#[allow(dead_code)] MutexGuard<'a, State>);

/// One physical partition's retained batches, gap-free from `start` to `end`.
#[derive(Clone, Default)]
struct Partition {
    /// The log start: the first retained offset.
    start: u64,
    /// The head: the next offset to write.
    end: u64,
    batches: VecDeque<Batch>,
    /// The log start the partition was created with.
    origin: u64,
    /// What its trims recorded ([`Deleted::of_partition`]).
    trimmed_to: Option<u64>,
    trimmed_newest: Option<i64>,
    trimmed_unrecorded: Option<i64>,
    /// Woken by every append.
    wakeup: Arc<Notify>,
}

#[derive(Clone)]
struct Batch {
    start: u64,
    changes: Vec<Change>,
    bytes: u64,
    created_at: i64,
}

impl Batch {
    fn end(&self) -> u64 {
        self.start + self.changes.len() as u64
    }

    fn span(&self) -> BatchSpan {
        BatchSpan {
            start: Offset(self.start),
            end: Offset(self.end()),
            bytes: self.bytes,
            created_at: self.created_at,
        }
    }
}

impl Partition {
    /// An empty partition whose offsets start at `at`.
    fn starting_at(at: u64) -> Self {
        Self {
            start: at,
            origin: at,
            end: at,
            ..Self::default()
        }
    }

    /// The index of the batch containing `offset`, or of the first one after it.
    fn batch_at(&self, offset: u64) -> usize {
        self.batches.partition_point(|b| b.end() <= offset)
    }

    /// Append `changes` as one batch.
    fn push(&mut self, changes: Vec<Change>) {
        let bytes = serde_json::to_vec(&changes).map_or(0, |encoded| encoded.len() as u64);
        let len = changes.len() as u64;
        self.batches.push_back(Batch {
            start: self.end,
            bytes,
            created_at: now(),
            changes,
        });
        self.end += len;
    }

    /// Whether the start is the one the last recorded trim left, or the partition's first.
    fn recorded(&self) -> bool {
        self.start == self.trimmed_to.unwrap_or(self.origin)
    }

    /// Record a trim that moved the start to `to` and deleted batches up to `newest`.
    fn record_trim(&mut self, to: u64, newest: Option<i64>) {
        if !self.recorded() {
            self.trimmed_unrecorded = self.trimmed_unrecorded.max(newest).max(Some(now()));
        }
        self.trimmed_newest = self.trimmed_newest.max(newest);
        self.trimmed_to = Some(to);
        self.start = to;
    }

    fn deleted(&self) -> Deleted {
        Deleted::of_partition(
            Offset(self.origin),
            Offset(self.start),
            self.trimmed_to.map(Offset),
            self.trimmed_newest,
            self.trimmed_unrecorded,
        )
    }

    /// Delete the whole batches that end at or before `to`, moving the start past them and
    /// recording nothing, as an older walle version does.
    fn trim_unchecked(&mut self, to: u64) {
        while let Some(first) = self.batches.front()
            && first.end() <= to
        {
            self.start = first.end();
            self.batches.pop_front();
        }
    }
}

/// One logical partition of a view: the shared partition up to its end, then the namespace's own.
struct Stream<'a> {
    shared: &'a Partition,
    own: &'a Partition,
}

impl Stream<'_> {
    /// The first retained offset: the shared partition's start while it holds entries and the
    /// namespace's partition starts at the shared end, else the namespace's start (a namespace
    /// trimmed above the shared end leaves a gap the stream cannot cross).
    fn start(&self) -> u64 {
        if self.shared.start < self.shared.end && self.own.start == self.shared.end {
            self.shared.start
        } else {
            self.own.start
        }
    }

    fn end(&self) -> u64 {
        self.own.end
    }

    /// What is known of the batches the stream no longer has: a shared partition out of its reach
    /// is as good as deleted.
    fn deleted(&self) -> Deleted {
        let start = self.start();
        let unreachable = self.shared.batches.iter().filter(|b| b.start < start);
        let unreachable = Deleted {
            newest_us: unreachable.map(|b| b.created_at).max(),
            unrecorded_us: None,
        };
        self.shared
            .deleted()
            .and(unreachable)
            .and(self.own.deleted())
    }

    /// The batches from the one containing `from` (or the first retained one after it).
    fn batches_from(&self, from: u64) -> impl Iterator<Item = &Batch> {
        let shared = self.shared.batches.range(self.shared.batch_at(from)..);
        let own = self.own.batches.range(self.own.batch_at(from)..);
        shared.chain(own)
    }

    /// Entries, bytes and age of the backlog from `from`: whole batches from the one containing
    /// it (or the first retained one after it).
    fn backlog(&self, from: u64) -> (u64, u64, Option<i64>) {
        let bytes = self.batches_from(from).map(|b| b.bytes).sum();
        let oldest = self.batches_from(from).next().map(|b| b.created_at);
        (self.end().saturating_sub(from), bytes, oldest)
    }

    /// The start of the first batch the stream can reach that was appended at or after `at`, else
    /// its end.
    fn first_at(&self, at: i64) -> u64 {
        self.batches_from(self.start())
            .find(|b| b.created_at >= at)
            .map_or(self.end(), |b| b.start)
    }

    /// `LogStore::read` of this stream. A read below the shared end stops there.
    fn read(&self, partition: u32, from: u64, max: usize) -> Result<Vec<LogEntry>, LogError> {
        if from > self.end() {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from,
            });
        }
        if max == 0 || from == self.end() {
            return Ok(Vec::new());
        }
        let segment = if from < self.shared.end {
            self.shared
        } else {
            self.own
        };
        if from < segment.start {
            return Err(LogError::Truncated {
                partition,
                offset: from,
                start: self.start(),
            });
        }
        Ok(segment
            .batches
            .range(segment.batch_at(from)..)
            .flat_map(|b| b.changes.iter().zip(b.start..))
            .filter(|(_, at)| *at >= from)
            .take(max)
            .map(|(change, at)| LogEntry {
                offset: Offset(at),
                change: change.clone(),
            })
            .collect())
    }
}

/// Per `(writer, partition)`: the last appended position and the idempotency keys appended at it.
type Dedupe = (Position, HashSet<[u8; 16]>);

/// The store's clock: unix microseconds.
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// A log id unique within the process: a counter mixed with the clock.
fn fresh_log_id() -> LogId {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    // The counter in the low bits keeps ids of one process distinct whatever the clock does.
    LogId::from_u128((nanos << 64) | u128::from(n))
}

impl MemoryLog {
    /// The namespace a `MemoryLog` used as a `LogStore` reads and writes.
    pub const DEFAULT_NAMESPACE: &str = "test";

    /// A log with an empty shared range.
    ///
    /// # Panics
    /// If `partitions` is 0.
    pub fn new(partitions: u32) -> Self {
        Self::with_shared(partitions, Vec::new())
    }

    /// A log whose frozen shared range holds `entries`, each `(partition, change)` appended in
    /// order as one batch by writer `reader:<change.source_id>` (replay dedupe applies, and the
    /// writers' dedupe state carries over to the namespaces), as the shared-log reader did before
    /// the upgrade. Namespaces opened later start each partition at the shared partition's end.
    ///
    /// # Panics
    /// If `partitions` is 0, or an entry's partition is out of range.
    pub fn with_shared(partitions: u32, entries: Vec<(u32, Change)>) -> Self {
        assert!(partitions > 0, "a log needs at least one partition");
        let mut state = State {
            namespaces: BTreeMap::from([(
                SHARED_NAMESPACE.to_owned(),
                Namespace {
                    id: SHARED_NAMESPACE.to_owned(),
                    base: 0,
                    partitions,
                },
            )]),
            next_slot: 1,
            data: (0..partitions).map(|p| (p, Partition::default())).collect(),
            epochs: HashMap::new(),
            commits: HashMap::new(),
            consumer_epochs: HashMap::new(),
            consumer_namespaces: HashMap::new(),
            floors: HashMap::new(),
            positions: HashMap::new(),
            orphans: BTreeMap::new(),
            discards: Vec::new(),
            audit: Vec::new(),
        };
        for (partition, change) in entries {
            assert!(partition < partitions, "partition {partition} out of range");
            let writer = format!("reader:{}", change.source_id);
            let key = (writer, partition);
            let replay = skip_replayed(state.positions.get(&key), vec![change]);
            if let Some(last) = replay.state {
                state.positions.insert(key, last);
                state.partition_mut(partition).push(replay.kept);
            }
        }
        Self {
            inner: Arc::new(Inner {
                fail_usage: AtomicBool::new(false),
                partitions,
                state: Mutex::new(state),
                replay_warnings: ReplayWarnings::default(),
                id: fresh_log_id(),
                legacy_groups: None,
            }),
        }
    }

    /// This log with identity `id`, accepting unidentified sink positions only for the groups in
    /// `legacy_groups` (`None`: for every group, as `new` does).
    ///
    /// # Panics
    /// If a view of the log is already open.
    #[must_use]
    pub fn with_identity(mut self, id: LogId, legacy_groups: Option<BTreeSet<String>>) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("with_identity before any view is opened");
        inner.id = id;
        inner.legacy_groups = legacy_groups;
        self
    }

    fn default_view(&self) -> MemoryView {
        MemoryView {
            inner: Arc::clone(&self.inner),
            namespace: Self::DEFAULT_NAMESPACE.to_owned(),
        }
    }

    /// Test hook: from now on [`LogRetention::usage`] fails.
    #[doc(hidden)]
    pub fn test_fail_usage(&self) {
        self.inner.fail_usage.store(true, Ordering::SeqCst);
    }

    /// Delete the whole batches of the default namespace's `partition` that end at or before `to`
    /// and move its log start past them, ignoring what consumer groups still need. For tests of a
    /// trim retention should never make.
    #[doc(hidden)]
    pub async fn test_trim_unchecked(&self, partition: u32, to: Offset) {
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(Self::DEFAULT_NAMESPACE, self.inner.partitions);
        state
            .partition_mut(ns.physical(partition))
            .trim_unchecked(to.0);
    }

    /// Delete the whole batches of shared partition `partition` that end at or before `to`, as
    /// retention does once every group read past them.
    #[doc(hidden)]
    pub async fn test_trim_shared_unchecked(&self, partition: u32, to: Offset) {
        let mut state = self.inner.state.lock().await;
        state.partition_mut(partition).trim_unchecked(to.0);
    }

    /// Delete the whole batches of physical partition `physical` that end at or before `to` as a
    /// walle version does that records nothing about what it trims.
    #[doc(hidden)]
    pub async fn test_trim_unrecorded(&self, physical: u32, to: Offset) {
        let mut state = self.inner.state.lock().await;
        state.partition_mut(physical).trim_unchecked(to.0);
    }

    /// Set the append time of physical partition `physical`'s batch starting at `start` to `at`
    /// (unix microseconds), as if it had been appended then. For tests that select by time.
    ///
    /// # Panics
    /// If no retained batch starts there.
    pub async fn test_set_append_time(&self, physical: u32, start: Offset, at: i64) {
        let mut state = self.inner.state.lock().await;
        state
            .partition_mut(physical)
            .batches
            .iter_mut()
            .find(|b| b.start == start.0)
            .expect("a retained batch starts there")
            .created_at = at;
    }

    /// The physical partition of the default namespace's logical partition `partition` (creating
    /// the namespace if needed): what [`LogRetention::trim`] takes.
    pub async fn default_physical(&self, partition: u32) -> u32 {
        let mut state = self.inner.state.lock().await;
        state
            .ensure(Self::DEFAULT_NAMESPACE, self.inner.partitions)
            .physical(partition)
    }

    /// Clear the namespace of `group`'s row in `partition`, as a row written before namespaces
    /// whose pipeline has not joined since. For retention tests.
    #[doc(hidden)]
    pub async fn test_unadopt(&self, group: &str, partition: u32) {
        let mut state = self.inner.state.lock().await;
        state
            .consumer_namespaces
            .insert((ConsumerGroup(group.to_owned()), partition), None);
    }

    /// Test hook: give `group` a floor whatever kind of group it is, as only another version of
    /// walle would give a replay's.
    pub async fn test_set_floor(&self, group: &str, partition: u32, offset: Offset) {
        self.inner.state.lock().await.floors.insert(
            (ConsumerGroup(group.to_owned()), partition),
            Floor {
                offset,
                reason: walle_core::retention::LimitKind::Bytes,
            },
        );
    }

    /// The audit rows `forget_group` wrote, oldest first.
    pub async fn audit_rows(&self) -> Vec<AuditEvent> {
        self.inner.state.lock().await.audit.clone()
    }

    /// Check `fence` against the consumer epochs this log recorded, holding them until the
    /// returned guard drops, so no commit, join or claim records a newer epoch meanwhile: a
    /// store that writes while holding the guard writes atomically with the check (what
    /// `MemoryParking::fenced_by` does). `Err(current)` when the recorded epoch is above
    /// `fence.epoch`.
    pub(crate) async fn hold_fence(&self, fence: &OwnerFence) -> Result<FenceGuard<'_>, u64> {
        let state = self.inner.state.lock().await;
        match state.fenced(fence) {
            Some(current) => Err(current),
            None => Ok(FenceGuard(state)),
        }
    }

    /// Hold `spec`'s ranges (as [`ReplaySpec::place`] places them on `namespace`'s streams) for
    /// new group `group`, all or none, under one lock: what a replay's creation does to the log.
    pub(crate) async fn hold(
        &self,
        namespace: &SourceId,
        group: &ConsumerGroup,
        spec: &ReplaySpec,
    ) -> Result<Vec<ReplayRange>, ReplayError> {
        let mut state = self.inner.state.lock().await;
        let ns = match state.namespaces.get(&namespace.0) {
            Some(ns) if ns.id != SHARED_NAMESPACE => ns.clone(),
            _ => {
                let missing = format!("the log has no namespace {:?}", namespace.0);
                return Err(LogError::Backend(missing.into()).into());
            }
        };
        let ranges = spec.place(|partition| {
            if partition >= ns.partitions {
                return Err(ReplayError::NoSuchPartition(partition));
            }
            let stream = state.stream(&ns, partition);
            Ok((Offset(stream.start()), Offset(stream.end())))
        })?;
        for range in &ranges {
            let key = (group.clone(), range.partition);
            state.adopt(&key, &ns.id);
            state.consumer_epochs.insert(key.clone(), 0);
            state.commits.insert(key, range.from);
        }
        Ok(ranges)
    }

    /// The replay groups with a consumer row.
    pub(crate) async fn replay_groups(&self) -> BTreeSet<String> {
        let state = self.inner.state.lock().await;
        let groups = state.commits.keys().map(|(group, _)| &group.0);
        groups
            .filter(|group| is_replay_group(group).is_some())
            .cloned()
            .collect()
    }

    /// Delete `group`'s consumer rows, floors and orphan record, returning what the rows had
    /// committed: what a replay's end does to the log.
    pub(crate) async fn release(&self, group: &ConsumerGroup) -> Vec<(u32, Offset)> {
        let mut state = self.inner.state.lock().await;
        let committed = state
            .commits
            .iter()
            .filter(|((g, _), _)| g == group)
            .map(|((_, partition), next)| (*partition, *next))
            .collect();
        state.commits.retain(|(g, _), _| g != group);
        state.consumer_namespaces.retain(|(g, _), _| g != group);
        state.consumer_epochs.retain(|(g, _), _| g != group);
        state.floors.retain(|(g, _), _| g != group);
        state.orphans.remove(&group.0);
        committed
    }

    fn check(&self, partition: u32) -> Result<usize, LogError> {
        self.inner.check(partition).map(|p| p as usize)
    }
}

impl Inner {
    fn check(&self, partition: u32) -> Result<u32, LogError> {
        if partition < self.partitions {
            Ok(partition)
        } else {
            Err(LogError::NoSuchPartition(partition))
        }
    }
}

impl State {
    /// The namespace `id`, created in the next slot if it does not exist.
    fn ensure(&mut self, id: &str, partitions: u32) -> Namespace {
        if let Some(ns) = self.namespaces.get(id) {
            return ns.clone();
        }
        let ns = Namespace {
            id: id.to_owned(),
            base: self.next_slot * partitions,
            partitions,
        };
        self.next_slot += 1;
        for i in 0..partitions {
            let shared_end = self.data[&i].end;
            self.data
                .insert(ns.physical(i), Partition::starting_at(shared_end));
        }
        self.namespaces.insert(id.to_owned(), ns.clone());
        ns
    }

    fn partition_mut(&mut self, physical: u32) -> &mut Partition {
        self.data
            .get_mut(&physical)
            .expect("every namespace's partitions exist")
    }

    /// Logical partition `i` of namespace `ns`.
    fn stream(&self, ns: &Namespace, i: u32) -> Stream<'_> {
        Stream {
            shared: &self.data[&i],
            own: &self.data[&ns.physical(i)],
        }
    }

    /// The namespace a consumer row records, if any.
    fn row_namespace(&self, key: &(ConsumerGroup, u32)) -> Option<&str> {
        self.consumer_namespaces.get(key).and_then(Option::as_deref)
    }

    /// The backlog of a consumer row from `from` on its stream: entries, the part of them below
    /// the shared end, bytes and age. A row with no namespace reads the shared partition only.
    fn group_backlog(&self, key: &(ConsumerGroup, u32), from: u64) -> (u64, u64, u64, Option<i64>) {
        let shared = &self.data[&key.1];
        let shared_entries = shared.end.saturating_sub(from);
        match self.row_namespace(key) {
            Some(id) => {
                let (entries, bytes, oldest) =
                    self.stream(&self.namespaces[id], key.1).backlog(from);
                (entries, shared_entries, bytes, oldest)
            }
            None => {
                let batches = || shared.batches.range(shared.batch_at(from)..);
                let bytes = batches().map(|b| b.bytes).sum();
                let oldest = batches().next().map(|b| b.created_at);
                (shared_entries, shared_entries, bytes, oldest)
            }
        }
    }

    /// The namespace physical partition `physical` belongs to.
    fn namespace_of(&self, physical: u32) -> Result<&Namespace, LogError> {
        self.namespaces
            .values()
            .find(|ns| (ns.base..ns.base + ns.partitions).contains(&physical))
            .ok_or(LogError::NoSuchPartition(physical))
    }

    /// `NamespaceMismatch` when the row `key` belongs to another namespace than `namespace`.
    fn check_namespace(&self, key: &(ConsumerGroup, u32), namespace: &str) -> Result<(), LogError> {
        match self.consumer_namespaces.get(key) {
            Some(Some(stored)) if stored != namespace => Err(LogError::NamespaceMismatch {
                group: key.0.0.clone(),
                partition: key.1,
                stored: stored.clone(),
                requested: namespace.to_owned(),
            }),
            _ => Ok(()),
        }
    }

    /// Record `namespace` on the row `key` if it has none.
    fn adopt(&mut self, key: &(ConsumerGroup, u32), namespace: &str) {
        let stored = self.consumer_namespaces.entry(key.clone()).or_default();
        if stored.is_none() {
            *stored = Some(namespace.to_owned());
        }
    }

    /// The epoch recorded for `fence`'s `(group, partition)` when it is above `fence.epoch`
    /// (an owner-fenced write must not apply); `None` when there is none or it is not above.
    fn fenced(&self, fence: &OwnerFence) -> Option<u64> {
        self.consumer_epochs
            .get(&(fence.group.clone(), fence.partition))
            .copied()
            .filter(|current| *current > fence.epoch)
    }

    /// `ConsumerFenced` when `lease.epoch` is below the one recorded for `key`.
    fn check_epoch(
        &self,
        key: &(ConsumerGroup, u32),
        lease: &ConsumerLease,
    ) -> Result<(), LogError> {
        let current = self.consumer_epochs.get(key).copied().unwrap_or(0);
        if lease.epoch < current {
            return Err(LogError::ConsumerFenced {
                group: key.0.0.clone(),
                partition: key.1,
                member: lease.member.clone(),
                epoch: lease.epoch,
                current,
            });
        }
        Ok(())
    }

    /// `max(committed, floor)` of `group` in `partition`.
    fn needs(&self, group: &ConsumerGroup, partition: u32, committed: Offset) -> Offset {
        let key = (group.clone(), partition);
        committed.max(self.floors.get(&key).map_or(Offset(0), |f| f.offset))
    }

    fn record(&mut self, discard: Discard) -> Discard {
        let seq = self.discards.last().map_or(1, |(seq, _)| seq + 1);
        let discard = Discard {
            at: now(),
            ..discard
        };
        self.discards.push((seq, discard.clone()));
        discard
    }
}

/// Changes an append skipped as replayed: how many, and the position of the first.
struct Skipped {
    count: usize,
    first: Position,
}

/// What [`skip_replayed`] made of a batch.
struct Replay {
    /// The changes to append.
    kept: Vec<Change>,
    /// The dedupe state to store after appending them; `None` when nothing is kept.
    state: Option<Dedupe>,
    /// `None` when nothing was skipped.
    skipped: Option<Skipped>,
}

/// The changes of `batch` not already appended according to `last` (see `LogStore::append`),
/// with the dedupe state after appending them and what was skipped.
fn skip_replayed(last: Option<&Dedupe>, batch: Vec<Change>) -> Replay {
    let mut state = last.cloned();
    let mut kept = Vec::new();
    let mut skipped: Option<Skipped> = None;
    for change in batch {
        let key = change.idempotency_key();
        let replayed = match &mut state {
            Some((position, _)) if change.position < *position => true,
            Some((position, keys)) if change.position == *position => !keys.insert(key),
            _ => {
                state = Some((change.position.clone(), HashSet::from([key])));
                false
            }
        };
        if replayed {
            match &mut skipped {
                Some(s) => s.count += 1,
                None => {
                    skipped = Some(Skipped {
                        count: 1,
                        first: change.position.clone(),
                    })
                }
            }
            continue;
        }
        kept.push(change);
    }
    Replay {
        state: state.filter(|_| !kept.is_empty()),
        kept,
        skipped,
    }
}

#[async_trait]
impl LogNamespaces for MemoryLog {
    async fn open(&self, namespace: &SourceId) -> Result<Arc<dyn LogStore>, LogError> {
        if namespace.0 == SHARED_NAMESPACE {
            return Err(LogError::Backend(
                "the shared range cannot be opened: nothing appends to it".into(),
            ));
        }
        self.inner
            .state
            .lock()
            .await
            .ensure(&namespace.0, self.inner.partitions);
        Ok(Arc::new(MemoryView {
            inner: Arc::clone(&self.inner),
            namespace: namespace.0.clone(),
        }))
    }

    async fn namespaces(&self) -> Result<Vec<Namespace>, LogError> {
        let mut listed: Vec<Namespace> = self
            .inner
            .state
            .lock()
            .await
            .namespaces
            .values()
            .cloned()
            .collect();
        listed.sort_by_key(|ns| ns.base);
        Ok(listed)
    }

    fn partitions(&self) -> u32 {
        self.inner.partitions
    }
}

impl MemoryView {
    /// `commit`, or with `existing` `commit_existing` (a missing row is refused).
    async fn commit_row(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
        existing: bool,
    ) -> Result<(), LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        let key = (group.clone(), partition);
        state.check_epoch(&key, lease)?;
        state.check_namespace(&key, &self.namespace)?;
        if let Some(committed) = state.commits.get(&key)
            && next < *committed
        {
            return Err(LogError::CommitRegression {
                group: group.0.clone(),
                partition,
                committed: committed.0,
                next: next.0,
            });
        }
        if existing && !state.commits.contains_key(&key) {
            return Err(LogError::GroupMissing {
                group: group.0.clone(),
                partition,
            });
        }
        if next.0 > state.stream(&ns, p).end() {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: next.0,
            });
        }
        // A row this commit creates, or one with no namespace yet (written before namespaces),
        // belongs to the committing view's namespace.
        state.adopt(&key, &self.namespace);
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        state.commits.insert(key, next);
        Ok(())
    }
}

#[async_trait]
impl LogStore for MemoryView {
    fn partitions(&self) -> u32 {
        self.inner.partitions
    }

    async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError> {
        Ok(LogIdentity {
            id: self.inner.id,
            accepts_legacy: self
                .inner
                .legacy_groups
                .as_ref()
                .is_none_or(|groups| groups.contains(&group.0)),
        })
    }

    async fn shared_end(&self, partition: u32) -> Result<Offset, LogError> {
        let p = self.inner.check(partition)?;
        Ok(Offset(self.inner.state.lock().await.data[&p].end))
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        let current = state.epochs.get(&lease.writer).copied().unwrap_or(0);
        if lease.epoch < current {
            return Err(LogError::Fenced {
                writer: lease.writer.clone(),
                epoch: lease.epoch,
                current,
            });
        }
        state.epochs.insert(lease.writer.clone(), lease.epoch);
        let stored = state.positions.get(&(lease.writer.clone(), partition));
        let stored_position = stored.map(|(position, _)| position.clone());
        let replay = skip_replayed(stored, batch);
        if let Some(skipped) = &replay.skipped
            && self
                .inner
                .replay_warnings
                .should_warn(&lease.writer, partition, Instant::now())
        {
            tracing::warn!(
                writer = %lease.writer,
                partition,
                skipped = skipped.count,
                stored_position = %stored_position.map_or("none".into(), |p| p.to_string()),
                first_skipped = %skipped.first,
                "append skipped changes at or below the writer's stored position as replayed"
            );
        }
        let own = state.partition_mut(ns.physical(p));
        let start = Offset(own.end);
        let (kept, Some(last)) = (replay.kept, replay.state) else {
            return Ok(OffsetRange { start, end: start });
        };
        own.push(kept);
        let end = Offset(own.end);
        let wakeup = Arc::clone(&own.wakeup);
        state
            .positions
            .insert((lease.writer.clone(), partition), last);
        drop(state);
        wakeup.notify_waiters();
        Ok(OffsetRange { start, end })
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        state.stream(&ns, p).read(partition, from.0, max)
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        Ok(Offset(state.stream(&ns, p).end()))
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        let p = self.inner.check(partition)?;
        let (physical, wakeup) = {
            let mut state = self.inner.state.lock().await;
            let ns = state.ensure(&self.namespace, self.inner.partitions);
            let physical = ns.physical(p);
            (physical, Arc::clone(&state.data[&physical].wakeup))
        };
        let wait = async {
            loop {
                // Register before checking so an append between check and await is not missed.
                let notified = wakeup.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.inner.state.lock().await.data[&physical].end > after.0 {
                    return;
                }
                notified.await;
            }
        };
        Ok(tokio::time::timeout(timeout, wait).await.is_ok())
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
        self.inner.check(partition)?;
        Ok(self
            .inner
            .state
            .lock()
            .await
            .commits
            .get(&(group.clone(), partition))
            .copied())
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        let key = (group.clone(), partition);
        state.check_epoch(&key, lease)?;
        state.check_namespace(&key, &self.namespace)?;
        state.adopt(&key, &self.namespace);
        if let Some(committed) = state.commits.get(&key) {
            return Ok(*committed);
        }
        let start = Offset(state.stream(&ns, p).start());
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        state.commits.insert(key, start);
        Ok(start)
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        let key = (group.clone(), partition);
        state.check_epoch(&key, lease)?;
        state.check_namespace(&key, &self.namespace)?;
        state.adopt(&key, &self.namespace);
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        let start = Offset(state.stream(&ns, p).start());
        Ok(*state.commits.entry(key).or_insert(start))
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        let key = (group.clone(), partition);
        state.check_epoch(&key, lease)?;
        state.check_namespace(&key, &self.namespace)?;
        if let Some(committed) = state.commits.get(&key).copied() {
            state.adopt(&key, &self.namespace);
            return Ok(committed);
        }
        let (start, end) = {
            let stream = state.stream(&ns, p);
            (stream.start(), stream.end())
        };
        if at.0 < start {
            return Err(LogError::Truncated {
                partition,
                offset: at.0,
                start,
            });
        }
        if at.0 > end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: at.0,
            });
        }
        state.adopt(&key, &self.namespace);
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        state.commits.insert(key, at);
        Ok(at)
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let key = (group.clone(), partition);
        let Some(committed) = state.commits.get(&key).copied() else {
            return Ok(None);
        };
        state.check_epoch(&key, lease)?;
        state.check_namespace(&key, &self.namespace)?;
        state.adopt(&key, &self.namespace);
        state.consumer_epochs.insert(key, lease.epoch);
        Ok(Some(committed))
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
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        Ok(Offset(state.stream(&ns, p).first_at(at_us)))
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        let p = self.inner.check(partition)?;
        let mut state = self.inner.state.lock().await;
        let ns = state.ensure(&self.namespace, self.inner.partitions);
        let stream = state.stream(&ns, p);
        let start = stream.start();
        Ok(OldestRetained {
            start: Offset(start),
            append_us: stream.batches_from(start).next().map(|b| b.created_at),
            deleted: stream.deleted(),
        })
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.check(partition)?;
        Ok(self
            .inner
            .state
            .lock()
            .await
            .floors
            .get(&(group.clone(), partition))
            .copied())
    }
}

/// The view of [`MemoryLog::DEFAULT_NAMESPACE`].
#[async_trait]
impl LogStore for MemoryLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions
    }

    async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError> {
        self.default_view().identity(group).await
    }

    async fn shared_end(&self, partition: u32) -> Result<Offset, LogError> {
        self.default_view().shared_end(partition).await
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        self.default_view().append(lease, partition, batch).await
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        self.default_view().read(partition, from, max).await
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.default_view().end(partition).await
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        self.default_view()
            .wait_for(partition, after, timeout)
            .await
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.default_view()
            .commit(group, lease, partition, next)
            .await
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.default_view().committed(group, partition).await
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.default_view().join(group, lease, partition).await
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.default_view().claim(group, lease, partition).await
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.default_view()
            .join_at(group, lease, partition, at)
            .await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.default_view()
            .claim_existing(group, lease, partition)
            .await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.default_view()
            .commit_existing(group, lease, partition, next)
            .await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.default_view().first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        self.default_view().oldest(partition).await
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.default_view().floor(group, partition).await
    }
}

#[async_trait]
impl LogRetention for MemoryLog {
    async fn usage(&self) -> Result<LogUsage, LogError> {
        if self.inner.fail_usage.load(Ordering::SeqCst) {
            return Err(LogError::Backend("usage fails (test)".into()));
        }
        let state = self.inner.state.lock().await;
        let mut namespaces: Vec<&Namespace> = state.namespaces.values().collect();
        namespaces.sort_by_key(|ns| ns.base);
        let partitions = namespaces
            .into_iter()
            .flat_map(|ns| {
                let state = &state;
                (0..ns.partitions).map(move |partition| {
                    let physical = ns.physical(partition);
                    let log = &state.data[&physical];
                    PartitionUsage {
                        namespace: ns.id.clone(),
                        partition,
                        physical,
                        start: Offset(log.start),
                        end: Offset(log.end),
                        bytes: log.batches.iter().map(|b| b.bytes).sum(),
                        oldest: log.batches.front().map(|b| b.created_at),
                    }
                })
            })
            .collect();
        let mut groups: Vec<GroupUsage> = state
            .commits
            .iter()
            .map(|(key, committed)| {
                let (group, partition) = key;
                let floor = state
                    .floors
                    .get(&(group.clone(), *partition))
                    .map(|f| f.offset);
                let from = state.needs(group, *partition, *committed);
                let (entries, shared_entries, bytes, oldest) = state.group_backlog(key, from.0);
                GroupUsage {
                    group: group.0.clone(),
                    namespace: state.row_namespace(key).map(str::to_owned),
                    partition: *partition,
                    committed: *committed,
                    floor,
                    entries,
                    shared_entries,
                    bytes,
                    oldest,
                }
            })
            .collect();
        groups.sort_by(|a, b| (&a.group, a.partition).cmp(&(&b.group, b.partition)));
        Ok(LogUsage {
            now: now(),
            partitions,
            groups,
        })
    }

    async fn replay_holds(&self, keep: Duration) -> Result<Vec<ReplayHold>, LogError> {
        let state = self.inner.state.lock().await;
        let cutoff = now().saturating_sub(i64::try_from(keep.as_micros()).unwrap_or(i64::MAX));
        // What the pipelines' groups that read a segment still need, as a trim reads it.
        let needed = |partition: u32, namespace: Option<&str>| {
            state
                .commits
                .iter()
                .filter(|(key, _)| {
                    let reads = state.row_namespace(key);
                    key.1 == partition
                        && is_replay_group(&key.0.0).is_none()
                        && namespace.is_none_or(|ns| reads.is_none_or(|id| id == ns))
                })
                .map(|((group, _), committed)| state.needs(group, partition, *committed).0)
                .min()
        };
        let mut holds = Vec::new();
        for (key, cursor) in &state.commits {
            let (Some(_), Some(namespace)) = (is_replay_group(&key.0.0), state.row_namespace(key))
            else {
                continue;
            };
            let stream = state.stream(&state.namespaces[namespace], key.1);
            // The shared range is frozen: with no pipeline's group a trim keeps it all.
            let shared = (stream.shared, needed(key.1, None).unwrap_or(0));
            let own = needed(key.1, Some(namespace)).unwrap_or(stream.own.end);
            let mut hold = ReplayHold {
                group: key.0.0.clone(),
                namespace: namespace.to_owned(),
                partition: key.1,
                entries: 0,
                bytes: 0,
            };
            for (segment, needed) in [shared, (stream.own, own)] {
                let from = segment.batch_at(cursor.0);
                for batch in segment
                    .batches
                    .range(from..)
                    .take_while(|b| b.end() <= needed && (keep.is_zero() || b.created_at <= cutoff))
                {
                    hold.entries += batch.changes.len() as u64;
                    hold.bytes += batch.bytes;
                }
            }
            holds.push(hold);
        }
        holds.sort_by(|a, b| (&a.group, a.partition).cmp(&(&b.group, b.partition)));
        Ok(holds)
    }

    async fn trim(
        &self,
        physical: u32,
        keep: Duration,
        max_batches: u32,
        unconsumed: Option<UnconsumedBound>,
    ) -> Result<Option<Trimmed>, LogError> {
        let mut state = self.inner.state.lock().await;
        let ns = state.namespace_of(physical)?.clone();
        let partition = physical - ns.base;
        let shared = ns.id == SHARED_NAMESPACE;
        let start = state.data[&physical].start;
        // Decision N6: a shared partition is bounded by every group of its logical partition, a
        // namespace's by its own groups and the groups with no namespace yet.
        let by_groups = state
            .commits
            .iter()
            .filter(|(key, _)| {
                key.1 == partition
                    && (shared || state.row_namespace(key).is_none_or(|id| id == ns.id))
            })
            .map(|((group, _), committed)| state.needs(group, partition, *committed).0)
            .min();
        // Decision N8: the caller's bound applies only to a partition no group reads.
        let unconsumed = unconsumed.filter(|_| by_groups.is_none());
        let needed = by_groups.unwrap_or_else(|| unconsumed.map_or(start, |b| b.to.0));
        let cutoff = now().saturating_sub(i64::try_from(keep.as_micros()).unwrap_or(i64::MAX));
        let log = state.partition_mut(physical);
        let mut trimmed = Trimmed {
            namespace: ns.id.clone(),
            partition: physical,
            batches: 0,
            entries: 0,
            bytes: 0,
            start: Offset(start),
            discard: None,
        };
        let mut newest = None;
        while trimmed.batches < u64::from(max_batches)
            && let Some(first) = log.batches.front()
            && first.end() <= needed
            && (keep.is_zero() || first.created_at <= cutoff)
        {
            let batch = log.batches.pop_front().expect("front exists");
            newest = newest.max(Some(batch.created_at));
            trimmed.batches += 1;
            trimmed.entries += batch.changes.len() as u64;
            trimmed.bytes += batch.bytes;
            trimmed.start = Offset(batch.end());
        }
        // Also a trim that deletes nothing records a start that an unrecorded one left.
        if trimmed.batches > 0 || !log.recorded() {
            log.record_trim(trimmed.start.0, newest);
        }
        // Recorded under the same lock as the deletion, as the Postgres store does in its
        // transaction.
        if let Some(bound) = unconsumed
            && trimmed.entries > 0
        {
            trimmed.discard = Some(state.record(Discard {
                pipeline: String::new(),
                namespace: Some(ns.id.clone()),
                partition,
                from: Offset(trimmed.start.0 - trimmed.entries),
                to: trimmed.start,
                entries: trimmed.entries,
                kind: DiscardKind::FloorRaised,
                reason: bound.reason,
                at: 0,
            }));
        }
        Ok(Some(trimmed))
    }

    async fn oldest_batches(
        &self,
        namespace: &str,
        partition: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError> {
        self.check(partition)?;
        let state = self.inner.state.lock().await;
        let ns = state
            .namespaces
            .get(namespace)
            .ok_or_else(|| LogError::Backend(format!("no namespace {namespace:?}").into()))?;
        let take = |batches: &mut dyn Iterator<Item = &Batch>| {
            batches.take(limit as usize).map(Batch::span).collect()
        };
        Ok(if ns.id == SHARED_NAMESPACE {
            let log = &state.data[&partition];
            take(&mut log.batches.range(log.batch_at(from.0)..))
        } else {
            take(&mut state.stream(ns, partition).batches_from(from.0))
        })
    }

    async fn raise_floors(
        &self,
        group: &str,
        raises: &[FloorRaise],
    ) -> Result<Option<Vec<Discard>>, LogError> {
        for raise in raises {
            self.check(raise.partition)?;
        }
        // A replay never skips.
        if is_replay_group(group).is_some() {
            return Ok(Some(Vec::new()));
        }
        let mut state = self.inner.state.lock().await;
        let g = ConsumerGroup(group.to_owned());
        let mut written = Vec::new();
        for raise in raises {
            let key = (g.clone(), raise.partition);
            let old = state.floors.get(&key).map(|f| f.offset);
            if old.is_some_and(|old| old >= raise.to) {
                continue;
            }
            let committed = state.commits.get(&key).copied().unwrap_or(Offset(0));
            let from = committed.max(old.unwrap_or(Offset(0)));
            let namespace = state.row_namespace(&key).map(str::to_owned);
            state.floors.insert(
                key,
                Floor {
                    offset: raise.to,
                    reason: raise.reason,
                },
            );
            if raise.to > from {
                written.push(state.record(Discard {
                    pipeline: group.to_owned(),
                    namespace,
                    partition: raise.partition,
                    from,
                    to: raise.to,
                    entries: raise.to.0 - from.0,
                    kind: DiscardKind::FloorRaised,
                    reason: raise.reason,
                    at: 0,
                }));
            }
        }
        Ok(Some(written))
    }

    async fn record_skip(
        &self,
        discard: &Discard,
        fence: Option<&OwnerFence>,
    ) -> Result<(), LogError> {
        self.check(discard.partition)?;
        let mut state = self.inner.state.lock().await;
        if let Some(fence) = fence
            && let Some(current) = state.fenced(fence)
        {
            return Err(LogError::ConsumerFenced {
                group: fence.group.0.clone(),
                partition: fence.partition,
                member: String::new(),
                epoch: fence.epoch,
                current,
            });
        }
        let key = (ConsumerGroup(discard.pipeline.clone()), discard.partition);
        let namespace = discard
            .namespace
            .clone()
            .or_else(|| state.row_namespace(&key).map(str::to_owned));
        state.record(Discard {
            namespace,
            ..discard.clone()
        });
        Ok(())
    }

    async fn discards(
        &self,
        pipeline: &str,
        after_seq: Option<i64>,
        limit: u32,
    ) -> Result<Vec<(i64, Discard)>, LogError> {
        Ok(self
            .inner
            .state
            .lock()
            .await
            .discards
            .iter()
            .filter(|(seq, d)| d.pipeline == pipeline && after_seq.is_none_or(|after| *seq > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError> {
        let mut state = self.inner.state.lock().await;
        let held: Vec<(u32, Offset)> = state
            .commits
            .iter()
            .filter(|((g, _), _)| g.0 == group)
            .map(|((_, partition), committed)| (*partition, *committed))
            .collect();
        let g = ConsumerGroup(group.to_owned());
        let (mut entries, mut bytes) = (0, 0);
        for (partition, committed) in &held {
            let from = state.needs(&g, *partition, *committed);
            let (e, _, b, _) = state.group_backlog(&(g.clone(), *partition), from.0);
            entries += e;
            bytes += b;
        }
        state.commits.retain(|(g, _), _| g.0 != group);
        state.consumer_namespaces.retain(|(g, _), _| g.0 != group);
        state.consumer_epochs.retain(|(g, _), _| g.0 != group);
        state.floors.retain(|(g, _), _| g.0 != group);
        state.orphans.remove(group);
        if held.is_empty() && by == ForgetBy::Grace {
            return Ok(0);
        }
        let at = now();
        let id = state.audit.len() as i64 + 1;
        state.audit.push(AuditEvent {
            id,
            at,
            finished_at: Some(at),
            actor: by.actor().to_owned(),
            actor_kind: by.actor_kind().to_owned(),
            action: FORGET_GROUP_ACTION.to_owned(),
            resource: format!("pipeline:{group}"),
            request_id: uuid::Uuid::now_v7().to_string(),
            source_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
            params: serde_json::json!({ "entries": entries, "bytes": bytes }),
            result: AuditResult::Ok,
            status: None,
            detail: None,
        });
        Ok(held.len() as u32)
    }

    async fn mark_orphans(
        &self,
        orphans: &BTreeSet<String>,
        configured: &BTreeSet<String>,
    ) -> Result<Vec<(String, i64)>, LogError> {
        let mut state = self.inner.state.lock().await;
        let at = now();
        for orphan in orphans {
            state.orphans.entry(orphan.clone()).or_insert(at);
        }
        state.orphans.retain(|group, _| !configured.contains(group));
        Ok(orphans
            .iter()
            .filter_map(|o| state.orphans.get(o).map(|seen| (o.clone(), *seen)))
            .collect())
    }

    async fn vacuum(&self) -> Result<bool, LogError> {
        Ok(true)
    }

    async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError> {
        let state = self.inner.state.lock().await;
        Ok(state
            .orphans
            .iter()
            .map(|(g, at)| (g.clone(), *at))
            .collect())
    }

    async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError> {
        let state = self.inner.state.lock().await;
        Ok(state
            .discards
            .iter()
            .filter(|(_, d)| d.pipeline == pipeline && d.kind == DiscardKind::Skipped)
            .map(|(_, d)| d.entries)
            .sum())
    }

    async fn physical_bytes(&self) -> Result<u64, LogError> {
        let state = self.inner.state.lock().await;
        Ok(state
            .data
            .values()
            .flat_map(|log| log.batches.iter())
            .map(|b| b.bytes)
            .sum())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change;

    /// A change at `(lsn, 0)` of table `table`: same position, distinct idempotency key per table.
    fn at(lsn: u64, table: &str) -> Change {
        Change {
            table: table.into(),
            ..change("s", lsn, 1)
        }
    }

    #[tokio::test]
    async fn memory_log_identity_defaults_to_legacy() {
        let log = MemoryLog::new(1);
        let a = log.identity(&ConsumerGroup("a".into())).await.unwrap();
        let b = log.identity(&ConsumerGroup("b".into())).await.unwrap();
        assert_eq!(a.id, b.id);
        assert!(a.accepts_legacy && b.accepts_legacy);
        let view = log.open(&SourceId("ns".into())).await.unwrap();
        assert_eq!(view.identity(&ConsumerGroup("a".into())).await.unwrap(), a);
        // Two logs are two identities.
        let other = MemoryLog::new(1);
        let other = other.identity(&ConsumerGroup("a".into())).await.unwrap();
        assert_ne!(other.id, a.id);
    }

    #[tokio::test]
    async fn memory_log_with_identity_limits_legacy_groups() {
        let id: LogId = "0193c1a2-7b4e-4c1d-9f00-1234567890ab".parse().unwrap();
        let log = MemoryLog::new(1).with_identity(id, Some(BTreeSet::from(["old".to_owned()])));
        let old = log.identity(&ConsumerGroup("old".into())).await.unwrap();
        let new = log.identity(&ConsumerGroup("new".into())).await.unwrap();
        assert_eq!(
            old,
            LogIdentity {
                id,
                accepts_legacy: true
            }
        );
        assert_eq!(
            new,
            LogIdentity {
                id,
                accepts_legacy: false
            }
        );
        let view = log.open(&SourceId("ns".into())).await.unwrap();
        assert_eq!(
            view.identity(&ConsumerGroup("new".into())).await.unwrap(),
            new
        );
        assert_eq!(
            view.identity(&ConsumerGroup("old".into())).await.unwrap(),
            old
        );

        let all = MemoryLog::new(1).with_identity(id, None);
        let any = all.identity(&ConsumerGroup("x".into())).await.unwrap();
        assert!(any.accepts_legacy);
    }

    #[test]
    fn skip_replayed_reports_what_it_skipped() {
        let stored: Dedupe = (
            Position::postgres(5, 0),
            HashSet::from([at(5, "a").idempotency_key()]),
        );
        let batch = vec![at(3, "a"), at(5, "a"), at(5, "b"), at(7, "a"), at(7, "a")];
        let replay = skip_replayed(Some(&stored), batch);
        let kept: Vec<_> = replay.kept.iter().map(|c| c.table.clone()).collect();
        assert_eq!(kept, vec!["b", "a"]);
        let skipped = replay.skipped.expect("skipped some");
        assert_eq!(skipped.count, 3);
        assert_eq!(skipped.first, Position::postgres(3, 0));
        assert_eq!(replay.state.expect("state").0, Position::postgres(7, 0));

        // Nothing skipped: nothing to warn about.
        let fresh = skip_replayed(Some(&stored), vec![at(9, "a")]);
        assert!(fresh.skipped.is_none());
        assert_eq!(fresh.kept.len(), 1);
        // Everything skipped: nothing to append or store.
        let replay = skip_replayed(Some(&stored), vec![at(1, "a")]);
        assert!(replay.kept.is_empty() && replay.state.is_none());
        assert_eq!(replay.skipped.expect("skipped").count, 1);
    }
}
