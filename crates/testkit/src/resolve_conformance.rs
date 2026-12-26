//! `walle_core::replay::resolve` over a backend's log. Every check takes `make(partitions)`,
//! returning a fresh log's retention root and the view of its only namespace, and
//! `set_time(root, physical, start, at)`, which changes the append time of the batch starting at
//! `start`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use walle_core::Change;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogIdentity, LogStore, Offset,
    OffsetRange, OldestRetained, SHARED_NAMESPACE, WriterLease,
};
use walle_core::replay::{
    ReplayError, ReplayRange, ReplayRequest, RequestedRange, check_retained, resolve,
};
use walle_core::retention::{LogRetention, UnconsumedBound};

use crate::change;

/// The first append time of the fixtures; batch `i` of [`fill`] is appended at `T + 10 * i`.
const T: i64 = 1_700_000_000_000_000;
/// After every append of the fixtures.
const NOW: i64 = T + 1000;

/// Append `n` batches of two changes to `partition`, ten microseconds apart from [`T`] on.
async fn fill<R: LogRetention>(
    root: &R,
    log: &dyn LogStore,
    set_time: impl AsyncFn(&R, u32, Offset, i64),
    partition: u32,
    n: u64,
) {
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    };
    for i in 0..n {
        let changes = (1..=2).map(|k| change("src", 2 * i + k, k as i64));
        let appended = log.append(&writer, partition, changes.collect()).await;
        assert_eq!(appended.unwrap().start, Offset(2 * i));
        let physical = physical(root, partition).await;
        set_time(root, physical, Offset(2 * i), T + 10 * i as i64).await;
    }
}

/// The physical partition of the view's logical partition `partition`.
async fn physical<R: LogRetention + ?Sized>(root: &R, partition: u32) -> u32 {
    let usage = root.usage().await.unwrap();
    let mut own = usage
        .partitions
        .iter()
        .filter(|p| p.namespace != SHARED_NAMESPACE && p.partition == partition);
    own.next().expect("the view's namespace exists").physical
}

/// Trim `partition` to `to`.
async fn trim<R: LogRetention + ?Sized>(root: &R, partition: u32, to: u64) {
    let bound = UnconsumedBound {
        to: Offset(to),
        reason: walle_core::retention::LimitKind::Messages,
    };
    let physical = physical(root, partition).await;
    let trimmed = root
        .trim(physical, Duration::ZERO, u32::MAX, Some(bound))
        .await;
    assert_eq!(trimmed.unwrap().expect("lock free").start, Offset(to));
}

fn time(since: i64, until: Option<i64>) -> ReplayRequest {
    ReplayRequest {
        since: Some(since),
        until,
        ..ReplayRequest::default()
    }
}

fn offsets(ranges: &[(u32, u64, Option<u64>)]) -> ReplayRequest {
    ReplayRequest {
        ranges: ranges
            .iter()
            .map(|&(partition, from, to)| RequestedRange {
                partition,
                from: Offset(from),
                to: to.map(Offset),
            })
            .collect(),
        ..ReplayRequest::default()
    }
}

fn from_log_start(request: ReplayRequest) -> ReplayRequest {
    ReplayRequest {
        from_log_start: true,
        ..request
    }
}

async fn ranges(log: &dyn LogStore, request: ReplayRequest) -> Vec<(u32, u64, u64)> {
    let resolved = resolve(log, &request, NOW).await;
    let resolved = resolved.unwrap_or_else(|e| panic!("{request:?}: {e}"));
    resolved
        .into_iter()
        .map(|r| {
            assert_eq!(r.cursor, None);
            (r.partition, r.from.0, r.to.0)
        })
        .collect()
}

/// The partitions a [`ReplayError::TimeTrimmed`] names, each with its start and append time.
async fn trimmed(log: &dyn LogStore, request: ReplayRequest) -> Vec<(u32, u64, Option<i64>)> {
    match resolve(log, &request, NOW).await {
        Err(ReplayError::TimeTrimmed { since, partitions }) => {
            assert_eq!(Some(since), request.since);
            partitions
                .into_iter()
                .map(|(p, oldest)| (p, oldest.start.0, oldest.append_us))
                .collect()
        }
        other => panic!("{request:?}: expected TimeTrimmed, got {other:?}"),
    }
}

/// A time range is one offset range per partition that has entries in it, at batch granularity,
/// ending at `until`, by default now, and never past the end.
pub async fn resolve_time_range_per_partition<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(3).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    fill(&*root, &*log, &set_time, 2, 2).await;
    let log = &*log;
    // Partition 2 has nothing from T + 11 on, partition 1 nothing at all.
    assert_eq!(ranges(log, time(T + 11, Some(T + 30))).await, [(0, 4, 6)]);
    assert_eq!(
        ranges(log, time(T + 10, Some(T + 31))).await,
        [(0, 2, 8), (2, 2, 4)]
    );
    assert_eq!(ranges(log, time(T, None)).await, [(0, 0, 10), (2, 0, 4)]);
    // Nothing was ever trimmed, so a `since` before the first entry is fine.
    assert_eq!(
        ranges(log, time(i64::MIN, Some(i64::MAX))).await,
        [(0, 0, 10), (2, 0, 4)]
    );
    // `until` defaults to now: an entry appended at or after it is not part of the replay.
    let resolved = resolve(log, &time(T, None), T + 20).await.unwrap();
    let ends: Vec<_> = resolved.iter().map(|r| (r.partition, r.to.0)).collect();
    assert_eq!(ends, [(0, 4), (2, 4)]);
}

/// Appends out of time order: a range starts at the first batch in it and ends before the first
/// one past it, whatever the times between.
pub async fn resolve_time_range_edges_follow_offset_order<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(1).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    let physical = physical(&*root, 0).await;
    // Batches at 2 and 4 swap their times: T, T + 20, T + 10, T + 30, T + 40.
    set_time(&root, physical, Offset(2), T + 20).await;
    set_time(&root, physical, Offset(4), T + 10).await;
    // The batch at 4, older than `since`, is inside.
    assert_eq!(ranges(&*log, time(T + 15, None)).await, [(0, 2, 10)]);
    // The batch at 4, older than `until`, is behind one that is not.
    assert_eq!(ranges(&*log, time(T, Some(T + 15))).await, [(0, 0, 2)]);
}

/// `to` defaults to the partition's end; empty ranges are dropped.
pub async fn resolve_offsets_defaults_to_end<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(3).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    fill(&*root, &*log, &set_time, 2, 2).await;
    let request = offsets(&[(2, 1, None), (0, 3, Some(7)), (1, 0, None)]);
    assert_eq!(ranges(&*log, request).await, [(2, 1, 4), (0, 3, 7)]);
    let request = offsets(&[(0, 0, Some(10)), (2, 2, Some(2))]);
    assert_eq!(ranges(&*log, request).await, [(0, 0, 10)]);
}

pub async fn resolve_rejects_unknown_partition_and_reversed_range<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(2).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    for clamp in [false, true] {
        let refuse = async |ranges: &[(u32, u64, Option<u64>)]| {
            let request = ReplayRequest {
                from_log_start: clamp,
                ..offsets(ranges)
            };
            resolve(&*log, &request, NOW).await.unwrap_err()
        };
        assert!(matches!(
            refuse(&[(0, 0, None), (2, 0, None)]).await,
            ReplayError::NoSuchPartition(2)
        ));
        for bad in [
            &[(0, 3, Some(2))][..],
            &[(0, 3, Some(11))],
            &[(0, 11, None)],
            &[(0, 1, Some(2)), (0, 4, Some(5))],
        ] {
            let error = refuse(bad).await;
            assert!(
                matches!(error, ReplayError::BadRange { partition: 0 }),
                "{bad:?}: {error}"
            );
        }
    }
}

/// Nothing in the range: the error has the append time of the oldest entry retained in the
/// partitions asked for.
pub async fn resolve_empty_selection_names_oldest_entry<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(3).await;
    let empty = async |request: ReplayRequest| match resolve(&*log, &request, NOW).await {
        Err(ReplayError::Empty { oldest_append_us }) => oldest_append_us,
        other => panic!("{request:?}: expected Empty, got {other:?}"),
    };
    assert_eq!(empty(time(T, None)).await, None);
    fill(&*root, &*log, &set_time, 0, 3).await;
    fill(&*root, &*log, &set_time, 2, 2).await;
    set_time(&root, physical(&*root, 0).await, Offset(0), T + 5).await;
    assert_eq!(empty(time(T + 21, None)).await, Some(T));
    assert_eq!(empty(time(T - 9, Some(T))).await, Some(T));
    assert_eq!(empty(offsets(&[(0, 6, None)])).await, Some(T + 5));
    assert_eq!(empty(offsets(&[(1, 0, None)])).await, None);
}

/// A time range whose first entries may be deleted is refused, naming every such partition; one
/// that starts at or after the oldest retained batch is not.
pub async fn resolve_time_refuses_trimmed_partitions<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(4).await;
    for partition in 0..3 {
        fill(&*root, &*log, &set_time, partition, 5).await;
    }
    trim(&*root, 0, 4).await;
    trim(&*root, 1, 10).await;
    let log = &*log;
    // Partition 0 has entries left, 1 has none, 2 and 3 were never trimmed.
    assert_eq!(
        trimmed(log, time(T, None)).await,
        [(0, 4, Some(T + 20)), (1, 10, None)]
    );
    // Whatever of the range is left, also when that is nothing.
    assert_eq!(
        trimmed(log, time(T, Some(T + 10))).await,
        [(0, 4, Some(T + 20)), (1, 10, None)]
    );
    // From the oldest retained batch on nothing of partition 0 is missing.
    assert_eq!(trimmed(log, time(T + 20, None)).await, [(1, 10, None)]);
    let left = from_log_start(time(T, None));
    assert_eq!(ranges(log, left).await, [(0, 4, 10), (2, 0, 10)]);
    let left = from_log_start(time(T, Some(T + 10)));
    assert_eq!(ranges(log, left).await, [(2, 0, 2)]);
}

/// A trim between the read of `from` and the read of the log start is seen.
pub async fn resolve_time_sees_a_trim_between_its_reads<R: LogRetention + 'static>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    for clamp in [false, true] {
        let (root, log) = make(1).await;
        fill(&*root, &*log, &set_time, 0, 5).await;
        // The batch the trim leaves first is older than `since`, so only the start tells.
        set_time(&root, physical(&*root, 0).await, Offset(6), T + 5).await;
        let racing = TrimBeforeOldest {
            root,
            log,
            to: 6,
            done: AtomicBool::new(false),
        };
        let request = time(T + 10, None);
        if clamp {
            let left = from_log_start(request);
            assert_eq!(ranges(&racing, left).await, [(0, 6, 10)]);
        } else {
            assert_eq!(trimmed(&racing, request).await, [(0, 6, Some(T + 5))]);
        }
        assert!(racing.done.load(Ordering::SeqCst));
    }
}

/// Append a batch of two changes to `partition` at time `at`, after `before` of [`fill`].
async fn append_at<R: LogRetention>(
    root: &R,
    log: &dyn LogStore,
    set_time: impl AsyncFn(&R, u32, Offset, i64),
    partition: u32,
    before: u64,
    at: i64,
) {
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    };
    let changes = (1..=2).map(|k| change("src", 2 * before + k, k as i64));
    let appended = log.append(&writer, partition, changes.collect()).await;
    let start = appended.unwrap().start;
    assert_eq!(start, Offset(2 * before));
    set_time(root, physical(root, partition).await, start, at).await;
}

/// The partitions a refused time range names, each with whether its entries are known to be
/// deleted.
async fn known(log: &dyn LogStore, since: i64) -> Vec<(u32, bool)> {
    match resolve(log, &time(since, Some(i64::MAX)), NOW).await {
        Err(ReplayError::TimeTrimmed { partitions, .. }) => partitions
            .into_iter()
            .map(|(p, oldest)| (p, oldest.deleted_since(since)))
            .collect(),
        other => panic!("since {since}: expected TimeTrimmed, got {other:?}"),
    }
}

/// What was trimmed before `since` refuses nothing, however long the partition was quiet before
/// its next entry; what was trimmed at or after it does.
pub async fn resolve_time_accepts_a_quiet_partition<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(3).await;
    for partition in [0, 1] {
        fill(&*root, &*log, &set_time, partition, 3).await;
        trim(&*root, partition, 6).await;
    }
    append_at(&*root, &*log, &set_time, 0, 3, T + 500).await;
    let log = &*log;
    // The newest trimmed entry of both is of T + 20. Partition 1 retains nothing.
    assert_eq!(ranges(log, time(T + 21, None)).await, [(0, 6, 8)]);
    assert_eq!(known(log, T + 20).await, [(0, true), (1, true)]);
    assert!(matches!(
        resolve(log, &time(T + 21, Some(T + 500)), NOW).await,
        Err(ReplayError::Empty { oldest_append_us: Some(at) }) if at == T + 500
    ));
}

/// The newest time trimmed is kept when a later trim deletes older ones, and it alone decides,
/// not the time of the oldest retained batch.
pub async fn resolve_time_keeps_the_newest_trimmed_time<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(1).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    // T, T + 35, T + 10, T + 30, T + 40.
    let physical = physical(&*root, 0).await;
    set_time(&root, physical, Offset(2), T + 35).await;
    set_time(&root, physical, Offset(4), T + 10).await;
    trim(&*root, 0, 4).await;
    // The batch left first is older than both times asked for, the trimmed one is not.
    assert_eq!(known(&*log, T + 11).await, [(0, true)]);
    trim(&*root, 0, 6).await;
    assert_eq!(known(&*log, T + 35).await, [(0, true)]);
    assert_eq!(ranges(&*log, time(T + 36, None)).await, [(0, 8, 10)]);
}

/// Where a trim left no record (`old_trim(root, physical, to)`, as an older walle version trims),
/// the oldest retained batch decides, until the time asked for is after the next trim that
/// records.
pub async fn resolve_time_falls_back_without_a_record<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
    old_trim: impl AsyncFn(&R, u32, Offset),
) {
    let (root, log) = make(1).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    let physical = physical(&*root, 0).await;
    // T, T + 10, T + 20, T + 30, T + 40: never recorded.
    old_trim(&root, physical, Offset(2)).await;
    assert_eq!(known(&*log, T + 5).await, [(0, false)]);
    assert_eq!(ranges(&*log, time(T + 10, None)).await, [(0, 2, 10)]);
    // A trim that records does not vouch for what went before it.
    trim(&*root, 0, 4).await;
    assert_eq!(known(&*log, T + 10).await, [(0, true)]);
    assert_eq!(known(&*log, T + 15).await, [(0, false)]);
    assert_eq!(ranges(&*log, time(T + 20, None)).await, [(0, 4, 10)]);
    // Recorded, then moved on without a record.
    old_trim(&root, physical, Offset(6)).await;
    assert_eq!(known(&*log, T + 10).await, [(0, true)]);
    assert_eq!(known(&*log, T + 25).await, [(0, false)]);
    trim(&*root, 0, 8).await;
    assert_eq!(known(&*log, T + 35).await, [(0, false)]);
    // Everything unrecorded was appended before that trim ran, so later times are certain.
    let hour = 3_600_000_000;
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let now = since_epoch.as_micros() as i64;
    set_time(&root, physical, Offset(8), now + 2 * hour).await;
    let request = time(now + hour, Some(now + 3 * hour));
    assert_eq!(ranges(&*log, request).await, [(0, 8, 10)]);
    trim(&*root, 0, 10).await;
    assert_eq!(known(&*log, now + 2 * hour).await, [(0, true)]);
}

/// The time up to which deletions may have gone unrecorded never moves back: not when a later trim
/// finds the start moved again, and not below what that trim itself deletes, whose append time can
/// be ahead of the clock.
pub async fn the_unrecorded_time_never_moves_back<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
    old_trim: impl AsyncFn(&R, u32, Offset),
) {
    let (root, log) = make(1).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    let physical = physical(&*root, 0).await;
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let ahead = since_epoch.as_micros() as i64 + 3_600_000_000;
    let unrecorded = async || log.oldest(0).await.unwrap().deleted.unrecorded_us;
    set_time(&root, physical, Offset(2), ahead).await;
    old_trim(&root, physical, Offset(2)).await;
    trim(&*root, 0, 4).await;
    assert_eq!(unrecorded().await, Some(ahead));
    // Found while deleting, and found with nothing to delete.
    old_trim(&root, physical, Offset(6)).await;
    trim(&*root, 0, 8).await;
    assert_eq!(unrecorded().await, Some(ahead));
    old_trim(&root, physical, Offset(10)).await;
    assert_eq!(unrecorded().await, Some(i64::MAX));
    trim(&*root, 0, 10).await;
    assert_eq!(unrecorded().await, Some(ahead));
}

/// A trim between the reads that deletes nothing of the range changes nothing.
pub async fn resolve_time_allows_a_trim_before_the_range<R: LogRetention + 'static>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(1).await;
    fill(&*root, &*log, &set_time, 0, 5).await;
    let racing = TrimBeforeOldest {
        root,
        log,
        to: 6,
        done: AtomicBool::new(false),
    };
    assert_eq!(ranges(&racing, time(T + 25, None)).await, [(0, 6, 10)]);
    assert!(racing.done.load(Ordering::SeqCst));
    assert_eq!(known(&racing, T + 20).await, [(0, true)]);
}

/// With `from_log_start` a `from` below the log start is raised to it, and a range trimmed whole
/// is dropped; without it `from` stays, and `check_retained` names it.
pub async fn from_log_start_clamps<R: LogRetention>(
    make: impl AsyncFn(u32) -> (Arc<R>, Arc<dyn LogStore>),
    set_time: impl AsyncFn(&R, u32, Offset, i64),
) {
    let (root, log) = make(3).await;
    for partition in 0..3 {
        fill(&*root, &*log, &set_time, partition, 5).await;
    }
    trim(&*root, 0, 4).await;
    trim(&*root, 1, 6).await;
    let log = &*log;
    let request = offsets(&[(0, 1, Some(8)), (1, 0, Some(6)), (2, 0, Some(3))]);
    assert_eq!(
        ranges(log, from_log_start(request.clone())).await,
        [(0, 4, 8), (2, 0, 3)]
    );
    let given = resolve(log, &request, NOW).await.unwrap();
    let bounds: Vec<_> = given.iter().map(|r| (r.from.0, r.to.0)).collect();
    assert_eq!(bounds, [(1, 8), (0, 6), (0, 3)]);
    match check_retained(log, &given).await {
        Err(ReplayError::RangeTrimmed { partitions }) => assert_eq!(
            partitions,
            [(0, Offset(1), Offset(4)), (1, Offset(0), Offset(6))]
        ),
        other => panic!("expected RangeTrimmed, got {other:?}"),
    }
    let kept: Vec<ReplayRange> = resolve(log, &from_log_start(request), NOW).await.unwrap();
    check_retained(log, &kept).await.unwrap();
    // Everything asked for is gone.
    let gone = from_log_start(offsets(&[(1, 0, Some(6))]));
    assert!(matches!(
        resolve(log, &gone, NOW).await,
        Err(ReplayError::Empty { oldest_append_us: Some(at) }) if at == T + 30
    ));
}

/// A log whose partition 0 is trimmed to `to` right before the first [`LogStore::oldest`]. Only
/// the reads `resolve` makes are there.
struct TrimBeforeOldest<R> {
    root: Arc<R>,
    log: Arc<dyn LogStore>,
    to: u64,
    done: AtomicBool,
}

#[async_trait]
impl<R: LogRetention> LogStore for TrimBeforeOldest<R> {
    fn partitions(&self) -> u32 {
        self.log.partitions()
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.log.end(partition).await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.log.first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        if !self.done.swap(true, Ordering::SeqCst) {
            trim(&*self.root, 0, self.to).await;
        }
        self.log.oldest(partition).await
    }

    async fn shared_end(&self, _: u32) -> Result<Offset, LogError> {
        unimplemented!()
    }

    async fn append(
        &self,
        _: &WriterLease,
        _: u32,
        _: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        unimplemented!()
    }

    async fn read(&self, _: u32, _: Offset, _: usize) -> Result<Vec<LogEntry>, LogError> {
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

    async fn join(&self, _: &ConsumerGroup, _: &ConsumerLease, _: u32) -> Result<Offset, LogError> {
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

    async fn claim(
        &self,
        _: &ConsumerGroup,
        _: &ConsumerLease,
        _: u32,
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

    async fn identity(&self, _: &ConsumerGroup) -> Result<LogIdentity, LogError> {
        unimplemented!()
    }

    async fn floor(&self, _: &ConsumerGroup, _: u32) -> Result<Option<Floor>, LogError> {
        unimplemented!()
    }
}
