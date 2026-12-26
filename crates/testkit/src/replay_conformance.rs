//! Behaviour every `ReplayStore` must have, with the log it holds ranges of. Call `run_all` from a
//! backend's tests with `make(partitions)` returning a fresh [`ReplayFixture`], and
//! [`create_spans_the_shared_end`] with one whose frozen shared range is seeded.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogError, LogStore, Offset, SHARED_NAMESPACE, WriterLease,
};
use walle_core::replay::{
    Forgotten, LossReport, NO_LIMIT, Replay, ReplayCounters, ReplayError, ReplayFailure, ReplayId,
    ReplayRange, ReplaySpec, ReplayState, ReplayStore, Selection, UndecodableKeys, Undelivered,
    WaitReason, Waiting, forget_pipeline, replay_group,
};
use walle_core::retention::{ForgetBy, GroupUsage, LimitKind, LogRetention};
use walle_core::{Change, SourceId};

use crate::change;

/// The source whose namespace [`ReplayFixture::log`] is the view of.
pub const SOURCE: &str = "src";

const PIPELINE: &str = "orders";

/// How long one round of a race may take; a deadlock runs out of it.
const RACE: Duration = Duration::from_secs(30);

/// A fresh log and the replay store on it.
pub struct ReplayFixture {
    /// The log's retention.
    pub root: Arc<dyn LogRetention>,
    /// The log's view of [`SOURCE`].
    pub log: Arc<dyn LogStore>,
    pub store: Arc<dyn ReplayStore>,
}

fn source() -> SourceId {
    SourceId::from(SOURCE)
}

fn lease(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: "runner".into(),
        epoch,
    }
}

fn spec(ranges: &[(u32, u64, u64)]) -> ReplaySpec {
    ReplaySpec {
        pipeline: PIPELINE.into(),
        target: None,
        selection: Selection::Offsets,
        ranges: ranges
            .iter()
            .map(|&(partition, from, to)| ReplayRange {
                partition,
                from: Offset(from),
                to: Offset(to),
                cursor: None,
            })
            .collect(),
        tables: Vec::new(),
        keys: Vec::new(),
        rate: None,
        from_log_start: false,
    }
}

impl ReplayFixture {
    /// Append `n` batches of one change to `partition`.
    async fn fill(&self, partition: u32, n: u64) {
        let writer = WriterLease {
            writer: format!("reader:{SOURCE}"),
            epoch: 1,
        };
        for _ in 0..n {
            let lsn = self.log.end(partition).await.unwrap().0 + 1;
            self.log
                .append(&writer, partition, vec![change(SOURCE, lsn, lsn as i64)])
                .await
                .unwrap();
        }
    }

    /// Every partition of the log trimmed of what its groups allow, one after the other.
    async fn trim_all(&self) {
        for p in self.root.usage().await.unwrap().partitions {
            self.root
                .trim(p.physical, Duration::ZERO, u32::MAX, None)
                .await
                .unwrap();
        }
    }

    /// Commit a helper group at `at` in `partition` and trim what that allows.
    async fn trim_to(&self, partition: u32, at: u64) {
        self.helper(partition, at).await;
        self.trim_all().await;
        assert_eq!(self.start(partition).await, Offset(at));
    }

    async fn helper(&self, partition: u32, at: u64) {
        let helper = ConsumerGroup("helper".into());
        self.log
            .commit(&helper, &lease(1), partition, Offset(at))
            .await
            .unwrap();
    }

    /// The log starts of [`SOURCE`]'s own partitions, in order.
    async fn starts(&self) -> Vec<Offset> {
        let usage = self.root.usage().await.unwrap();
        usage
            .partitions
            .iter()
            .filter(|p| p.namespace == SOURCE)
            .map(|p| p.start)
            .collect()
    }

    /// The log start of [`SOURCE`]'s own partition `partition`.
    async fn start(&self, partition: u32) -> Offset {
        self.starts().await[partition as usize]
    }

    /// The consumer rows of every replay group.
    async fn replay_rows(&self) -> Vec<GroupUsage> {
        let mut groups = self.root.usage().await.unwrap().groups;
        groups.retain(|g| g.group.contains('~'));
        groups
    }

    async fn create(&self, spec: ReplaySpec) -> Result<Replay, ReplayError> {
        self.store.create(&source(), spec, Some("ops")).await
    }

    async fn assert_nothing_created(&self) {
        assert_eq!(self.store.list(None, &[]).await.unwrap(), []);
        let rows = self.replay_rows().await;
        assert!(rows.is_empty(), "held: {rows:?}");
    }

    /// A replay of `[0, 3)` of partitions 0 and 1, which hold four batches each.
    pub async fn two_partitions(&self) -> Replay {
        for p in 0..2 {
            self.fill(p, 4).await;
        }
        self.create(spec(&[(0, 0, 3), (1, 0, 3)])).await.unwrap()
    }
}

/// Everything a replay is created with reads back, by `get` and `list`; ids increase; its group
/// holds each range at `from`, in the source's namespace, at epoch 0.
pub async fn create_records_the_replay_and_holds_its_ranges(
    make: impl AsyncFn(u32) -> ReplayFixture,
) {
    let f = make(3).await;
    for p in 0..3 {
        f.fill(p, 5).await;
    }
    // Numbers whose text a store must not rewrite: `KeyMatcher` compares it. (`1e-7` can only
    // change under serde_json's `arbitrary_precision`, which the walle binary has.)
    let keys = [
        json!({"id": 7, "region": "é\"'\\"}),
        json!({"id": 8, "region": null}),
        serde_json::from_str(r#"{"id": 1e16, "region": 1e-7}"#).unwrap(),
        serde_json::from_str(r#"{"id": 12345678901234567890, "region": 1.50}"#).unwrap(),
    ];
    let full = ReplaySpec {
        target: Some("backup".into()),
        selection: Selection::Time {
            since: 1_700_000_000_000_001,
            until: 1_700_000_000_000_002,
        },
        tables: vec!["public.orders".into()],
        keys: keys
            .iter()
            .map(|k| k.as_object().unwrap().clone())
            .collect(),
        rate: Some(100),
        ..spec(&[(2, 1, 5), (0, 3, 4)])
    };
    let created = f.create(full.clone()).await.unwrap();
    assert_seq(&created.id, 1);
    assert_eq!(created.pipeline, full.pipeline);
    assert_eq!(created.target, full.target);
    assert_eq!(created.namespace, source());
    assert_eq!(created.selection, full.selection);
    assert_eq!(created.ranges, full.ranges);
    assert_eq!(created.tables, full.tables);
    assert_eq!(created.keys.as_ref(), Ok(&full.keys));
    // As text too, which is what the matcher compares.
    let text = |r: &Replay| serde_json::to_string(r.keys.as_ref().unwrap()).unwrap();
    assert_eq!(text(&created), serde_json::to_string(&full.keys).unwrap());
    let stored = f.store.get(&created.id).await.unwrap().unwrap();
    assert_eq!(text(&stored), text(&created));
    assert_eq!(created.rate, full.rate);
    assert_eq!((created.state, created.epoch), (ReplayState::Pending, 0));
    assert_eq!(created.counters, ReplayCounters::default());
    assert_eq!(created.failure, None);
    assert_eq!(created.created_by.as_deref(), Some("ops"));
    // Unix microseconds: after 2020-01-01, before 2100-01-01.
    assert!((1_577_836_800_000_000..4_102_444_800_000_000).contains(&created.created_at));
    assert_eq!(created.updated_at, created.created_at);
    assert_eq!(created.finished_at, None);
    assert_eq!(f.store.get(&created.id).await.unwrap().unwrap(), created);

    assert_eq!(created.group(), replay_group(PIPELINE, &created.id));
    let held: Vec<_> = f
        .replay_rows()
        .await
        .into_iter()
        .map(|g| (g.group, g.namespace, g.partition, g.committed.0))
        .collect();
    let group = format!("orders~{}", created.id);
    let ns = Some(SOURCE.to_owned());
    assert_eq!(held, [(group.clone(), ns.clone(), 0, 3), (group, ns, 2, 1)]);
    // Epoch 0: any runner's claim takes it over, and starts at `from`.
    for (p, from) in [(0, 3), (2, 1)] {
        let claimed = f.log.claim_existing(&created.group(), &lease(1), p).await;
        assert_eq!(claimed.unwrap(), Some(Offset(from)));
    }
    let nowhere = f.log.claim_existing(&created.group(), &lease(1), 1).await;
    assert_eq!(nowhere.unwrap(), None);
    // A trim keeps what is held.
    for p in 0..3 {
        f.helper(p, 5).await;
    }
    f.trim_all().await;
    assert_eq!(f.start(0).await, Offset(3));
    assert_eq!(f.start(1).await, Offset(5));
    assert_eq!(f.start(2).await, Offset(1));

    let second = f
        .store
        .create(&source(), spec(&[(1, 5, 5)]), None)
        .await
        .unwrap();
    assert_seq(&second.id, 2);
    assert_eq!(second.created_by, None);
    assert_eq!(second.selection, Selection::Offsets);
    assert_eq!(f.store.list(None, &[]).await.unwrap()[1], second);
}

/// `id` is `rp-<seq>-<8 lowercase hex digits>`.
fn assert_seq(id: &ReplayId, seq: u64) {
    let random = id.0.strip_prefix(&format!("rp-{seq}-"));
    let random = random.unwrap_or_else(|| panic!("{id} is not number {seq}"));
    let hex = |c: char| matches!(c, '0'..='9' | 'a'..='f');
    assert!(random.len() == 8 && random.chars().all(hex), "{id}");
}

/// Two databases that hand out the same number, as one restored from a backup does, give
/// different ids: the id names what a replay leaves outside the database.
pub async fn ids_differ_between_databases(make: impl AsyncFn(u32) -> ReplayFixture) {
    let mut ids = Vec::new();
    for _ in 0..2 {
        let f = make(1).await;
        f.fill(0, 1).await;
        for seq in 1..=2 {
            let id = f.create(spec(&[(0, 0, 1)])).await.unwrap().id;
            assert_seq(&id, seq);
            ids.push(id);
        }
    }
    let distinct: std::collections::BTreeSet<_> = ids.iter().collect();
    assert_eq!(distinct.len(), ids.len(), "{ids:?}");
}

/// A replay whose range was trimmed is refused with the range and the log start, and leaves no
/// replay and no hold.
pub async fn create_replay_on_trimmed_range_rolls_back(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(1).await;
    f.fill(0, 6).await;
    f.trim_to(0, 4).await;
    match f.create(spec(&[(0, 3, 6)])).await {
        Err(ReplayError::RangeTrimmed { partitions }) => {
            assert_eq!(partitions, [(0, Offset(3), Offset(4))]);
        }
        other => panic!("expected RangeTrimmed, got {other:?}"),
    }
    f.assert_nothing_created().await;
    // From the log start it is accepted.
    f.create(spec(&[(0, 4, 6)])).await.unwrap();
}

/// With several ranges, one trimmed range means none is held, and the error lists every trimmed
/// one.
pub async fn create_holds_every_range_or_none(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(4).await;
    for p in 0..4 {
        f.fill(p, 6).await;
    }
    f.trim_to(1, 4).await;
    f.trim_to(3, 2).await;
    let ranges = [(0, 0, 6), (1, 0, 6), (2, 1, 6), (3, 1, 6)];
    match f.create(spec(&ranges)).await {
        Err(ReplayError::RangeTrimmed { partitions }) => assert_eq!(
            partitions,
            [(1, Offset(0), Offset(4)), (3, Offset(1), Offset(2))]
        ),
        other => panic!("expected RangeTrimmed, got {other:?}"),
    }
    f.assert_nothing_created().await;
    // Nothing is left behind that holds the log: everything can still be trimmed.
    f.trim_to(0, 6).await;
    f.trim_to(2, 6).await;

    // `from_log_start` clamps what is left of each range and drops what is gone.
    let clamped = ReplaySpec {
        from_log_start: true,
        ..spec(&[(0, 0, 6), (1, 0, 6), (3, 3, 6)])
    };
    let created = f.create(clamped).await.unwrap();
    assert_eq!(created.ranges, spec(&[(1, 4, 6), (3, 3, 6)]).ranges);
    let held: Vec<_> = f
        .replay_rows()
        .await
        .into_iter()
        .map(|g| (g.partition, g.committed.0))
        .collect();
    assert_eq!(held, [(1, 4), (3, 3)]);
}

/// Ranges that make no sense are refused, holding nothing.
pub async fn create_refuses_bad_ranges(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    f.fill(0, 3).await;
    assert!(matches!(
        f.create(spec(&[])).await,
        Err(ReplayError::Empty { .. })
    ));
    for bad in [
        // Past the end: a replay never chases live data.
        vec![(0, 0, 4)],
        vec![(0, 2, 1)],
        vec![(0, 0, 1), (0, 1, 2)],
    ] {
        assert!(matches!(
            f.create(spec(&bad)).await,
            Err(ReplayError::BadRange { partition: 0 })
        ));
    }
    assert!(matches!(
        f.create(spec(&[(0, 0, 1), (2, 0, 0)])).await,
        Err(ReplayError::NoSuchPartition(2))
    ));
    // A source that never opened the log has nothing to replay.
    let unknown = SourceId::from("nobody");
    for namespace in [unknown, SourceId::from(SHARED_NAMESPACE)] {
        assert!(matches!(
            f.store.create(&namespace, spec(&[(0, 0, 1)]), None).await,
            Err(ReplayError::Log(LogError::Backend(_)))
        ));
    }
    f.assert_nothing_created().await;
}

/// 100 rounds of a replay over every partition being created while every partition (the shared
/// range's too) is trimmed to one past `from`, with a second replay and a join racing both:
/// either a replay holds each of its ranges at `from`, or it is refused, naming ranges whose
/// start moved, and holds nothing. No round deadlocks.
pub async fn create_races_trim(make: impl AsyncFn(u32) -> ReplayFixture) {
    const PARTITIONS: u32 = 3;
    let f = make(PARTITIONS).await;
    for p in 0..PARTITIONS {
        f.fill(p, 1).await;
    }
    let mut physical: Vec<u32> = f
        .root
        .usage()
        .await
        .unwrap()
        .partitions
        .iter()
        .map(|p| p.physical)
        .collect();
    let (mut won, mut lost) = (0, 0);
    for from in 0..100u64 {
        for p in 0..PARTITIONS {
            f.fill(p, 1).await;
            f.helper(p, from + 1).await;
        }
        assert!(f.starts().await.iter().all(|s| *s == Offset(from)));
        // Another order of trims each round, and either side ahead by a few turns.
        physical.rotate_left(1);
        let trims = physical.iter().map(|p| {
            let (root, p) = (Arc::clone(&f.root), *p);
            Box::pin(async move {
                yields(from % 5).await;
                root.trim(p, Duration::ZERO, u32::MAX, None).await.unwrap();
            })
        });
        let forward: Vec<_> = (0..PARTITIONS).map(|p| (p, from, from + 1)).collect();
        let backward: Vec<_> = forward.iter().rev().copied().collect();
        let create = async |ranges: &[(u32, u64, u64)], after: u64| {
            yields(after).await;
            f.create(spec(ranges)).await
        };
        let (joiner, who) = (ConsumerGroup(format!("join{from}")), lease(1));
        let round = async {
            tokio::join!(
                create(&forward, from % 3),
                create(&backward, from % 4),
                f.log.join(&joiner, &who, 0),
                all(trims.collect()),
            )
        };
        let (a, b, joined, ()) = tokio::time::timeout(RACE, round)
            .await
            .expect("no deadlock");
        let joined = joined.unwrap();
        let starts = f.starts().await;
        for created in [a, b] {
            match created {
                Ok(replay) => {
                    won += 1;
                    for p in 0..PARTITIONS {
                        let at = f.log.committed(&replay.group(), p).await.unwrap();
                        assert_eq!(at, Some(Offset(from)), "round {from}");
                        assert_eq!(starts[p as usize], Offset(from), "round {from}");
                        let read = f.log.read(p, Offset(from), 1).await.unwrap();
                        assert_eq!(read[0].offset, Offset(from));
                    }
                    f.store.cancel(&replay.id).await.unwrap();
                }
                Err(ReplayError::RangeTrimmed { partitions }) => {
                    lost += 1;
                    assert!(!partitions.is_empty());
                    for (p, was, start) in partitions {
                        assert_eq!((was, start), (Offset(from), Offset(from + 1)));
                        assert_eq!(starts[p as usize], start, "round {from}");
                    }
                }
                Err(e) => panic!("round {from}: {e}"),
            }
        }
        assert!(f.replay_rows().await.is_empty(), "round {from}");
        // The joiner holds what it joined at; let the next round trim it.
        assert!(joined >= starts[0]);
        f.log
            .commit(&joiner, &who, 0, Offset(from + 1))
            .await
            .unwrap();
        f.trim_all().await;
        f.root
            .forget_group(&joiner.0, walle_core::retention::ForgetBy::Grace)
            .await
            .unwrap();
    }
    let live = f
        .store
        .list(None, &[ReplayState::Pending, ReplayState::Running]);
    assert_eq!(live.await.unwrap(), []);
    // Each outcome is legal in every round; which happen is up to the scheduler.
    println!("create_races_trim: {won} creates held, {lost} lost to a trim");
}

async fn yields(n: u64) {
    for _ in 0..n {
        tokio::task::yield_now().await;
    }
}

/// Run `futures` concurrently to their end.
async fn all(mut futures: Vec<std::pin::Pin<Box<impl Future<Output = ()>>>>) {
    std::future::poll_fn(|cx| {
        futures.retain_mut(|f| f.as_mut().poll(cx).is_pending());
        match futures.is_empty() {
            true => std::task::Poll::Ready(()),
            false => std::task::Poll::Pending,
        }
    })
    .await;
}

/// Each way a replay ends stores the group's committed offsets as its cursors and deletes the
/// group's rows, so a trim is free at once; a second end is refused and changes nothing.
pub async fn terminal_transition_stores_cursors_and_releases(
    make: impl AsyncFn(u32) -> ReplayFixture,
) {
    let rejected = ReplayFailure::Rejected {
        partition: 1,
        offset: Offset(2),
        reason: "too large".into(),
    };
    let hold = ReplayFailure::HoldExceeded {
        limit: LimitKind::Bytes,
    };
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum End {
        Complete,
        FinishFailed,
        Cancel,
        Fail,
    }
    for end in [End::Complete, End::FinishFailed, End::Cancel, End::Fail] {
        let f = make(2).await;
        let replay = f.two_partitions().await;
        let (id, group) = (&replay.id, replay.group());
        f.store.claim_running(id, 4, NO_LIMIT).await.unwrap();
        f.log.claim_existing(&group, &lease(4), 0).await.unwrap();
        for (p, at) in [(0, 3), (1, 2)] {
            f.log
                .commit(&group, &lease(4), p, Offset(at))
                .await
                .unwrap();
        }
        let (state, failure) = match end {
            End::Complete => {
                let done = f.store.finish(id, 4, ReplayState::Completed, None).await;
                assert_eq!(done.unwrap().state, ReplayState::Completed);
                (ReplayState::Completed, None)
            }
            End::FinishFailed => {
                let failure = Some(rejected.clone());
                f.store
                    .finish(id, 4, ReplayState::Failed, failure.clone())
                    .await
                    .unwrap();
                (ReplayState::Failed, failure)
            }
            End::Cancel => {
                let now = f.store.cancel(id).await.unwrap();
                assert_eq!(now.state, ReplayState::Cancelled);
                assert_eq!(f.store.get(id).await.unwrap().unwrap(), now);
                (ReplayState::Cancelled, None)
            }
            End::Fail => {
                f.store.fail(id, hold.clone()).await.unwrap();
                (ReplayState::Failed, Some(hold.clone()))
            }
        };
        let ended = f.store.get(id).await.unwrap().unwrap();
        assert_eq!((ended.state, &ended.failure), (state, &failure), "{end:?}");
        let cursors: Vec<_> = ended.ranges.iter().map(|r| r.cursor).collect();
        assert_eq!(cursors, [Some(Offset(3)), Some(Offset(2))], "{end:?}");
        assert_eq!(ended.finished_at, Some(ended.updated_at));
        assert!(f.replay_rows().await.is_empty(), "{end:?} kept its hold");
        for p in 0..2 {
            f.trim_to(p, 4).await;
        }

        assert!(matches!(
            f.store.cancel(id).await,
            Err(ReplayError::Finished(s)) if s == state
        ));
        assert!(matches!(
            f.store.fail(id, hold.clone()).await,
            Err(ReplayError::Finished(s)) if s == state
        ));
        assert_eq!(f.store.get(id).await.unwrap().unwrap(), ended);
    }
}

/// `cancel` and `fail` need no runner: they end a Pending replay too.
pub async fn pending_replays_can_be_cancelled_or_failed(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(1).await;
    f.fill(0, 2).await;
    let first = f.create(spec(&[(0, 0, 2)])).await.unwrap();
    let second = f.create(spec(&[(0, 1, 2)])).await.unwrap();
    f.store.cancel(&first.id).await.unwrap();
    // Only its own hold is released.
    assert_eq!(f.replay_rows().await.len(), 1);
    let failure = ReplayFailure::Fatal("unknown target".into());
    let failed = f.store.fail(&second.id, failure.clone()).await.unwrap();
    assert_eq!(failed.state, ReplayState::Failed);
    assert_eq!(failed.failure, Some(failure));
    assert_eq!(failed.ranges[0].cursor, Some(Offset(1)));
    assert!(f.replay_rows().await.is_empty());
}

/// A finished replay cannot be cancelled, claimed, advanced or finished again.
pub async fn cancel_finished_replay_is_an_error(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let replay = f.two_partitions().await;
    let id = &replay.id;
    f.store.claim_running(id, 1, NO_LIMIT).await.unwrap();
    f.store
        .finish(id, 1, ReplayState::Completed, None)
        .await
        .unwrap();
    let finished = |e: ReplayError| matches!(e, ReplayError::Finished(ReplayState::Completed));
    assert!(finished(f.store.cancel(id).await.unwrap_err()));
    assert!(finished(
        f.store.claim_running(id, 2, NO_LIMIT).await.unwrap_err()
    ));
    let delta = ReplayCounters::default();
    assert!(finished(
        f.store.progress(id, 2, delta, false).await.unwrap_err()
    ));
    let again = f.store.finish(id, 2, ReplayState::Failed, None).await;
    assert!(finished(again.unwrap_err()));

    let gone = ReplayId("rp-99".into());
    let missing =
        |e: ReplayError| matches!(&e, ReplayError::NotFound(id) if *id == ReplayId("rp-99".into()));
    assert!(f.store.get(&gone).await.unwrap().is_none());
    assert!(missing(f.store.cancel(&gone).await.unwrap_err()));
    assert!(missing(
        f.store.claim_running(&gone, 1, NO_LIMIT).await.unwrap_err()
    ));
    assert!(missing(
        f.store.progress(&gone, 1, delta, false).await.unwrap_err()
    ));
    let failure = ReplayFailure::Fatal("x".into());
    assert!(missing(f.store.fail(&gone, failure).await.unwrap_err()));
    let done = f.store.finish(&gone, 1, ReplayState::Completed, None).await;
    assert!(missing(done.unwrap_err()));
}

/// A runner's writes need a claimed (Running) replay and an epoch at or above the recorded one;
/// a refused write changes nothing.
pub async fn store_writes_are_epoch_fenced(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let replay = f.two_partitions().await;
    let id = &replay.id;
    let delta = ReplayCounters {
        delivered: 5,
        filtered: 2,
        skipped: 1,
    };
    // Not claimed yet.
    assert!(matches!(
        f.store.progress(id, 9, delta, false).await,
        Err(ReplayError::InvalidTransition {
            from: ReplayState::Pending,
            ..
        })
    ));
    assert!(matches!(
        f.store.finish(id, 9, ReplayState::Completed, None).await,
        Err(ReplayError::InvalidTransition {
            from: ReplayState::Pending,
            to: ReplayState::Completed,
            ..
        })
    ));
    let claimed = f.store.claim_running(id, 3, NO_LIMIT).await.unwrap();
    assert_eq!((claimed.state, claimed.epoch), (ReplayState::Running, 3));
    f.store.progress(id, 3, delta, false).await.unwrap();
    // A newer runner takes over; the older one is fenced from then on.
    let taken = f.store.claim_running(id, 5, NO_LIMIT).await.unwrap();
    assert_eq!((taken.epoch, taken.counters), (5, delta));
    let fenced = |e: ReplayError| {
        matches!(
            e,
            ReplayError::Fenced {
                epoch: 3,
                current: 5,
                ..
            }
        )
    };
    let before = f.store.get(id).await.unwrap();
    assert!(fenced(
        f.store.claim_running(id, 3, NO_LIMIT).await.unwrap_err()
    ));
    assert!(fenced(
        f.store.progress(id, 3, delta, false).await.unwrap_err()
    ));
    let done = f.store.finish(id, 3, ReplayState::Completed, None).await;
    assert!(fenced(done.unwrap_err()));
    assert_eq!(f.store.get(id).await.unwrap(), before);
    assert_eq!(f.replay_rows().await.len(), 2);
    // The runner cannot cancel, or finish into a state that is not an end.
    for to in [
        ReplayState::Cancelled,
        ReplayState::Running,
        ReplayState::Pending,
    ] {
        assert!(matches!(
            f.store.finish(id, 5, to, None).await,
            Err(ReplayError::InvalidTransition { to: t, .. }) if t == to
        ));
    }
    let both = ReplayCounters {
        delivered: 10,
        filtered: 4,
        skipped: 2,
    };
    f.store.progress(id, 5, both, false).await.unwrap();
    let done = f
        .store
        .finish(id, 5, ReplayState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        done.counters,
        ReplayCounters {
            delivered: 10,
            filtered: 4,
            skipped: 2
        }
    );
}

/// A run tells its counters as they are, so a call repeated after a lost answer adds nothing. After
/// a cancel or a failure the run that was cut short tells its last ones, once; no other run does,
/// and none after a completion.
pub async fn the_last_run_counts_after_an_end(make: impl AsyncFn(u32) -> ReplayFixture) {
    let counted = |delivered| ReplayCounters {
        delivered,
        filtered: 1,
        skipped: 0,
    };
    let failure = || ReplayFailure::Fatal("x".into());
    for janitor in [false, true] {
        let f = make(2).await;
        let id = f.two_partitions().await.id;
        let get = async || f.store.get(&id).await.unwrap().unwrap();
        let progress = async |epoch, n, last| f.store.progress(&id, epoch, counted(n), last).await;
        f.store.claim_running(&id, 3, NO_LIMIT).await.unwrap();
        progress(3, 4, false).await.unwrap();
        progress(3, 4, false).await.unwrap();
        assert_eq!(get().await.counters, counted(4));
        // A run that stops tells its last ones too, and the next one goes on from them.
        progress(3, 5, true).await.unwrap();
        assert!(get().await.counted);
        let taken = f.store.claim_running(&id, 5, NO_LIMIT).await.unwrap();
        assert_eq!((taken.counters, taken.counted), (counted(5), false));
        let ended = match janitor {
            true => f.store.fail(&id, failure()).await.unwrap(),
            false => f.store.cancel(&id).await.unwrap(),
        };
        assert!(!ended.counts_final());
        let finished = |e: ReplayError| matches!(e, ReplayError::Finished(s) if s == ended.state);
        assert!(finished(progress(3, 90, true).await.unwrap_err()));
        assert!(finished(progress(6, 90, true).await.unwrap_err()));
        assert_eq!(get().await, ended);
        progress(5, 7, false).await.unwrap();
        assert!(!get().await.counts_final());
        progress(5, 8, true).await.unwrap();
        let after = get().await;
        assert_eq!(after.counters, counted(8));
        assert!(after.counts_final());
        assert_eq!((after.state, after.epoch), (ended.state, 5));
        assert_eq!(
            (after.failure, after.finished_at),
            (ended.failure.clone(), ended.finished_at)
        );
        assert!(finished(progress(5, 9, true).await.unwrap_err()));
        assert_eq!(get().await.counters, counted(8));
    }
    let f = make(2).await;
    let id = f.two_partitions().await.id;
    f.store.claim_running(&id, 3, NO_LIMIT).await.unwrap();
    let done = f.store.finish(&id, 3, ReplayState::Completed, None).await;
    assert!(done.unwrap().counts_final());
    assert!(f.store.progress(&id, 3, counted(1), true).await.is_err());
    // One that never ran has nothing to tell.
    let never = f.two_partitions().await.id;
    assert!(f.store.cancel(&never).await.unwrap().counts_final());
}

fn lost(partition: u32, from: u64, to: u64, changes: u64) -> Undelivered {
    Undelivered {
        partition,
        from: Offset(from),
        to: Offset(to),
        changes,
    }
}

/// What a run lost is stored whoever has the replay by then and whatever became of it, once
/// however often it is told; a takeover, progress and an end leave it, and it leaves them.
pub async fn losses_are_kept_through_takeovers_and_ends(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let id = f.two_partitions().await.id;
    let get = async || f.store.get(&id).await.unwrap().unwrap();
    assert_eq!(get().await.undelivered, []);
    f.store.claim_running(&id, 3, NO_LIMIT).await.unwrap();
    let delta = ReplayCounters {
        delivered: 5,
        filtered: 2,
        skipped: 1,
    };
    f.store.progress(&id, 3, delta, false).await.unwrap();
    let first = LossReport {
        resent: vec![],
        lost: vec![lost(1, 0, 2, 2), lost(0, 0, 1, 1)],
    };
    f.store.record_losses(&id, 3, &first).await.unwrap();
    let both = [lost(0, 0, 1, 1), lost(1, 0, 2, 2)];
    let taken = f.store.claim_running(&id, 5, NO_LIMIT).await.unwrap();
    assert_eq!(taken.undelivered, both);
    assert_eq!((taken.counters, taken.epoch), (delta, 5));
    // The answer was lost, so the run that was replaced tells it again.
    f.store.record_losses(&id, 3, &first).await.unwrap();
    let more = ReplayCounters {
        delivered: 10,
        ..delta
    };
    f.store.progress(&id, 5, more, false).await.unwrap();
    let running = get().await;
    assert_eq!((&running.undelivered[..], running.epoch), (&both[..], 5));
    assert_eq!(running.counters.delivered, 10);
    // The new run reads partition 1 again from its start: that commit had not landed.
    let resent = LossReport {
        resent: vec![(1, Offset(0))],
        lost: vec![lost(0, 1, 3, 2)],
    };
    f.store.record_losses(&id, 5, &resent).await.unwrap();
    let now = [lost(0, 0, 1, 1), lost(0, 1, 3, 2)];
    // The run that was replaced says late where it went on: it cannot take back what a newer one
    // lost since, but what it lost itself counts.
    let replaced = LossReport {
        resent: vec![(0, Offset(0))],
        lost: vec![lost(0, 0, 1, 1)],
    };
    f.store.record_losses(&id, 3, &replaced).await.unwrap();
    assert_eq!(get().await.undelivered, now);
    let failure = ReplayFailure::Fatal("x".into());
    let failed = f
        .store
        .finish(&id, 5, ReplayState::Failed, Some(failure))
        .await
        .unwrap();
    assert_eq!(failed.undelivered, now);
    assert_eq!(failed.undelivered_changes(), 3);
    // A sibling's batch is given up after the end, and that is all that changes.
    let late = LossReport {
        resent: vec![],
        lost: vec![lost(1, 0, 3, 3)],
    };
    f.store.record_losses(&id, 5, &late).await.unwrap();
    let after = get().await;
    assert_eq!(after.undelivered_changes(), 6);
    let as_failed = Replay {
        undelivered: failed.undelivered.clone(),
        updated_at: failed.updated_at,
        ..after
    };
    assert_eq!(as_failed, failed);
    assert!(f.replay_rows().await.is_empty());

    let gone = ReplayId("rp-9".into());
    let missing = f.store.record_losses(&gone, 5, &late).await;
    assert!(matches!(missing, Err(ReplayError::NotFound(id)) if id == gone));
}

/// Why a replay waits is its runner's to say, reads back whole, and never outlives the run: a newer
/// claim and every end clear it.
pub async fn a_waiting_reason_ends_with_its_run(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let id = f.two_partitions().await.id;
    let get = async |id: &ReplayId| f.store.get(id).await.unwrap().unwrap();
    let waiting = Waiting {
        reason: WaitReason::Sink,
        since: 1_700_000_000_000_001,
        attempts: Some(4),
        partition: Some(1),
        detail: Some("webhook, retryable, status 503".into()),
    };
    let pending = f.store.set_waiting(&id, 3, Some(&waiting)).await;
    assert!(matches!(
        pending,
        Err(ReplayError::InvalidTransition { .. })
    ));
    f.store.claim_running(&id, 3, NO_LIMIT).await.unwrap();
    f.store.set_waiting(&id, 3, Some(&waiting)).await.unwrap();
    assert_eq!(get(&id).await.waiting.as_ref(), Some(&waiting));
    f.store.set_waiting(&id, 3, None).await.unwrap();
    assert_eq!(get(&id).await.waiting, None);

    f.store.set_waiting(&id, 3, Some(&waiting)).await.unwrap();
    let taken = f.store.claim_running(&id, 5, NO_LIMIT).await.unwrap();
    assert_eq!(taken.waiting, None);
    let fenced = f.store.set_waiting(&id, 3, Some(&waiting)).await;
    assert!(matches!(fenced, Err(ReplayError::Fenced { .. })));
    f.store.set_waiting(&id, 5, Some(&waiting)).await.unwrap();
    let done = f.store.finish(&id, 5, ReplayState::Completed, None).await;
    assert_eq!(done.unwrap().waiting, None);
    let ended = f.store.set_waiting(&id, 5, Some(&waiting)).await;
    assert!(matches!(ended, Err(ReplayError::Finished(_))));

    for cancel in [true, false] {
        let id = f.create(spec(&[(0, 0, 1)])).await.unwrap().id;
        f.store.claim_running(&id, 1, NO_LIMIT).await.unwrap();
        f.store.set_waiting(&id, 1, Some(&waiting)).await.unwrap();
        let ended = match cancel {
            true => f.store.cancel(&id).await,
            false => f.store.fail(&id, ReplayFailure::Fatal("x".into())).await,
        };
        assert_eq!(ended.unwrap().waiting, None);
    }
}

/// Only so many replays of a pipeline start while others run; a Running one is taken over whatever
/// runs, a refused one is left as it was, and other pipelines do not count.
pub async fn claims_respect_the_limit(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(1).await;
    f.fill(0, 4).await;
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(f.create(spec(&[(0, 0, 3)])).await.unwrap().id);
    }
    let other = ReplaySpec {
        pipeline: "audit".into(),
        ..spec(&[(0, 0, 3)])
    };
    let other = f.create(other).await.unwrap().id;
    let at_limit = async |id: &ReplayId, max: u32| {
        let before = f.store.get(id).await.unwrap();
        let refused = f.store.claim_running(id, 9, max).await.unwrap_err();
        assert!(
            matches!(&refused, ReplayError::AtLimit { id: i, pipeline, .. }
                if i == id && pipeline == PIPELINE),
            "{refused:?}"
        );
        assert_eq!(f.store.get(id).await.unwrap(), before);
    };
    f.store.claim_running(&ids[0], 1, 1).await.unwrap();
    at_limit(&ids[1], 1).await;
    f.store.claim_running(&other, 1, 1).await.unwrap();
    // Two may run: the second starts, the third does not.
    f.store.claim_running(&ids[1], 1, 2).await.unwrap();
    at_limit(&ids[2], 2).await;
    // Both are taken over, also under a limit that was lowered meanwhile.
    f.store.claim_running(&ids[0], 2, 1).await.unwrap();
    f.store.claim_running(&ids[1], 2, 1).await.unwrap();
    at_limit(&ids[2], 2).await;
    // An end makes room.
    let done = f
        .store
        .finish(&ids[0], 2, ReplayState::Completed, None)
        .await;
    done.unwrap();
    at_limit(&ids[2], 1).await;
    f.store.claim_running(&ids[2], 1, 2).await.unwrap();
    f.store.claim_running(&ids[3], 1, NO_LIMIT).await.unwrap();
}

/// Runners that claim different replays of one pipeline at the same moment start no more than may
/// run.
pub async fn racing_claims_respect_the_limit(make: impl AsyncFn(u32) -> ReplayFixture) {
    const REPLAYS: usize = 6;
    let f = make(1).await;
    f.fill(0, 4).await;
    for _ in 0..10 {
        let mut ids = Vec::new();
        for _ in 0..REPLAYS {
            ids.push(f.create(spec(&[(0, 0, 3)])).await.unwrap().id);
        }
        let mut claims = tokio::task::JoinSet::new();
        for id in ids.clone() {
            let store = Arc::clone(&f.store);
            claims.spawn(async move { store.claim_running(&id, 1, 2).await });
        }
        let results = tokio::time::timeout(RACE, claims.join_all()).await;
        let mut started = 0;
        for result in results.expect("no claim waits for another for ever") {
            match result {
                Ok(_) => started += 1,
                Err(ReplayError::AtLimit { running: 2, .. }) => {}
                Err(error) => panic!("{error:?}"),
            }
        }
        assert_eq!(started, 2);
        for id in &ids {
            f.store.cancel(id).await.unwrap();
        }
    }
}

/// A runner's `finish` into Completed with a failure, or into Failed without one, is refused: the
/// replay stays Running and keeps its hold.
pub async fn finish_needs_a_failure_exactly_when_failed(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let replay = f.two_partitions().await;
    let id = &replay.id;
    let before = f.store.claim_running(id, 1, NO_LIMIT).await.unwrap();
    let failure = ReplayFailure::Fatal("x".into());
    for (to, failure) in [
        (ReplayState::Completed, Some(failure.clone())),
        (ReplayState::Failed, None),
    ] {
        match f.store.finish(id, 1, to, failure).await {
            Err(ReplayError::BadFinish { id: refused, to: t }) => {
                assert_eq!((&refused, t), (id, to));
            }
            other => panic!("expected BadFinish, got {other:?}"),
        }
        assert_eq!(f.store.get(id).await.unwrap().unwrap(), before);
        assert_eq!(f.replay_rows().await.len(), 2);
    }
    f.store
        .finish(id, 1, ReplayState::Failed, Some(failure))
        .await
        .unwrap();
}

/// Ending a replay removes the floors and the orphan record its group may have (from another
/// version of walle: this one gives it none). `set_floor(group, partition, at)` gives it a floor.
pub async fn ending_removes_floors_and_orphan_records(
    f: &ReplayFixture,
    set_floor: impl AsyncFn(&ConsumerGroup, u32, Offset),
) {
    for late in [false, true] {
        let replay = f.two_partitions().await;
        let group = replay.group();
        if late {
            f.store.cancel(&replay.id).await.unwrap();
            let late = f.log.commit(&group, &lease(1), 0, Offset(1)).await;
            late.unwrap();
        }
        set_floor(&group, 0, Offset(2)).await;
        let floor = f.log.floor(&group, 0).await.unwrap();
        assert_eq!(floor.unwrap().offset, Offset(2));
        let orphans = [group.0.clone()].into();
        f.root.mark_orphans(&orphans, &[].into()).await.unwrap();
        assert_eq!(f.root.orphans().await.unwrap().len(), 1);
        if late {
            let released = f.store.release_ended().await.unwrap();
            assert_eq!(released, std::slice::from_ref(&group.0));
        } else {
            f.store.cancel(&replay.id).await.unwrap();
        }
        assert_eq!(f.log.floor(&group, 0).await.unwrap(), None);
        assert_eq!(f.root.orphans().await.unwrap(), []);
    }
}

/// `release_ended` deletes the rows an old runner's late commit wrote back after the replay ended,
/// and those of a replay that never was, and touches no open replay and no pipeline.
pub async fn release_ended_deletes_late_rows_only(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    f.helper(0, 0).await;
    let ended = f.two_partitions().await;
    let running = f.create(spec(&[(0, 1, 3)])).await.unwrap();
    f.store
        .claim_running(&running.id, 2, NO_LIMIT)
        .await
        .unwrap();
    let pending = f.create(spec(&[(1, 2, 3)])).await.unwrap();
    assert_eq!(f.store.release_ended().await.unwrap(), [""; 0]);
    f.store.claim_running(&ended.id, 4, NO_LIMIT).await.unwrap();
    f.store
        .finish(&ended.id, 4, ReplayState::Completed, None)
        .await
        .unwrap();
    for p in 0..2 {
        let late = f.log.commit(&ended.group(), &lease(4), p, Offset(3)).await;
        late.unwrap();
    }
    let unknown = ConsumerGroup(format!("{PIPELINE}~rp-99"));
    let joined = f.log.join_at(&unknown, &lease(1), 0, Offset(0)).await;
    joined.unwrap();
    assert_eq!(f.replay_rows().await.len(), 5);
    assert_eq!(
        f.store.release_ended().await.unwrap(),
        [ended.group().0, unknown.0]
    );
    let left: Vec<_> = f
        .replay_rows()
        .await
        .into_iter()
        .map(|g| (g.group, g.partition, g.committed))
        .collect();
    assert_eq!(
        left,
        [
            (running.group().0, 0, Offset(1)),
            (pending.group().0, 1, Offset(2))
        ]
    );
    let groups = f.root.usage().await.unwrap().groups;
    assert!(groups.iter().any(|g| g.group == "helper"));
    assert_eq!(f.store.release_ended().await.unwrap(), [""; 0]);
    // The record keeps the cursors of the end, not of the late commit.
    let ended = f.store.get(&ended.id).await.unwrap().unwrap();
    assert_eq!(ended.ranges[0].cursor, Some(Offset(0)));
}

/// `release_ended` racing `create` never deletes the hold of the replay being created.
pub async fn release_ended_races_create(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    for p in 0..2 {
        f.fill(p, 4).await;
    }
    for _ in 0..50 {
        let race = async {
            tokio::join!(
                f.create(spec(&[(0, 0, 3), (1, 0, 3)])),
                f.store.release_ended(),
                f.store.release_ended(),
            )
        };
        let (created, a, b) = tokio::time::timeout(RACE, race).await.expect("a deadlock");
        let (created, _, _) = (created.unwrap(), a.unwrap(), b.unwrap());
        let mut rows = f.replay_rows().await;
        rows.retain(|g| g.group == created.group().0);
        assert_eq!(rows.len(), 2, "its hold is gone: {created:?}");
        f.store.cancel(&created.id).await.unwrap();
        // Something for the next round to release.
        let late = f
            .log
            .commit(&created.group(), &lease(1), 0, Offset(1))
            .await;
        late.unwrap();
    }
}

/// Forgetting a removed pipeline fails its open replays, naming it, and releases what they hold;
/// ended replays and other pipelines' are left alone.
pub async fn forgetting_a_pipeline_fails_its_replays(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let mine = ConsumerGroup(PIPELINE.into());
    f.log.join(&mine, &lease(1), 0).await.unwrap();
    let running = f.two_partitions().await;
    f.store
        .claim_running(&running.id, 1, NO_LIMIT)
        .await
        .unwrap();
    let pending = f.create(spec(&[(0, 1, 3)])).await.unwrap();
    let cancelled = f.create(spec(&[(0, 1, 3)])).await.unwrap();
    f.store.cancel(&cancelled.id).await.unwrap();
    let other = ReplaySpec {
        pipeline: "other".into(),
        ..spec(&[(0, 2, 3)])
    };
    let other = f.create(other).await.unwrap();

    let forgotten = forget_pipeline(&*f.root, &*f.store, PIPELINE, ForgetBy::Grace).await;
    assert_eq!(
        forgotten.unwrap(),
        Forgotten {
            partitions: 1,
            replays: vec![running.id.clone(), pending.id.clone()]
        }
    );
    for id in [&running.id, &pending.id] {
        let replay = f.store.get(id).await.unwrap().unwrap();
        assert_eq!(replay.state, ReplayState::Failed);
        let Some(ReplayFailure::Fatal(reason)) = &replay.failure else {
            panic!("{replay:?}")
        };
        assert!(reason.contains("pipeline orders was removed"), "{reason}");
    }
    let state = async |id| f.store.get(id).await.unwrap().unwrap().state;
    assert_eq!(state(&cancelled.id).await, ReplayState::Cancelled);
    assert_eq!(state(&other.id).await, ReplayState::Pending);
    let groups = f.root.usage().await.unwrap().groups;
    let left: Vec<_> = groups.iter().map(|g| g.group.as_str()).collect();
    assert_eq!(left, [other.group().0]);
}

/// A replay whose stored keys do not decode does not hide the others: `list` returns it with the
/// error in place of its keys. It cannot run, but `cancel` and `fail` end it and release its hold.
/// `corrupt(id, json)` stores `json` as the replay's keys.
pub async fn undecodable_keys_do_not_hold_the_log(
    f: &ReplayFixture,
    corrupt: impl AsyncFn(&ReplayId, &'static str),
) {
    let good = f.two_partitions().await;
    let failure = ReplayFailure::HoldExceeded {
        limit: LimitKind::Bytes,
    };
    for fail in [false, true] {
        let bad = f.create(spec(&[(0, 1, 3)])).await.unwrap();
        corrupt(&bad.id, r#"["secret-key"]"#).await;
        let open = [ReplayState::Pending, ReplayState::Running];
        let listed = f.store.list(None, &open).await.unwrap();
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert_eq!(listed[0], good);
        assert_eq!(
            (&listed[1].id, &listed[1].keys),
            (&bad.id, &Err(UndecodableKeys))
        );
        assert!(!format!("{listed:?}").contains("secret-key"));
        // Its hold is not a leftover: it is still open.
        assert_eq!(f.store.release_ended().await.unwrap(), [""; 0]);
        f.store
            .claim_running(&bad.id, 1, NO_LIMIT)
            .await
            .unwrap_err();
        let state = if fail {
            let failed = f.store.fail(&bad.id, failure.clone()).await.unwrap();
            assert_eq!(failed.failure, Some(failure.clone()));
            failed.state
        } else {
            f.store.cancel(&bad.id).await.unwrap().state
        };
        let listed = f.store.list(None, &[state]).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].ranges[0].cursor, Some(Offset(1)));
        let rows = f.replay_rows().await;
        assert!(rows.iter().all(|g| g.group == good.group().0), "{rows:?}");
        let again = f.store.cancel(&bad.id).await.unwrap_err();
        assert!(matches!(again, ReplayError::Finished(s) if s == state));
    }
}

/// A `keys` column that does not decode is an error that quotes none of it: keys are row data.
/// `corrupt(id, json)` stores `json` as the replay's keys.
pub async fn undecodable_keys_are_not_quoted(
    f: &ReplayFixture,
    corrupt: impl AsyncFn(&ReplayId, &'static str),
) {
    let replay = f.two_partitions().await;
    corrupt(&replay.id, r#"["secret-key"]"#).await;
    let errors = [
        f.store.get(&replay.id).await.unwrap_err(),
        f.store
            .claim_running(&replay.id, 1, NO_LIMIT)
            .await
            .unwrap_err(),
        f.store.list(None, &[]).await.unwrap()[0]
            .check_keys()
            .unwrap_err(),
    ];
    for error in errors {
        assert_eq!(
            error.to_string(),
            format!(
                "replay store: replay {}: the stored keys do not decode",
                replay.id
            )
        );
        assert!(!format!("{error:?}").contains("secret-key"));
    }
}

/// `list` filters by pipeline and state and is in id order.
pub async fn list_filters_by_pipeline_and_state(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(1).await;
    f.fill(0, 1).await;
    let mut ids = Vec::new();
    // Eleven: number 10 sorts after 9, not after 1.
    for n in 0..11 {
        let pipeline = if n % 2 == 0 { PIPELINE } else { "other" };
        let spec = ReplaySpec {
            pipeline: pipeline.into(),
            ..spec(&[(0, 0, 1)])
        };
        ids.push(f.create(spec).await.unwrap().id);
    }
    f.store.claim_running(&ids[1], 1, NO_LIMIT).await.unwrap();
    f.store.cancel(&ids[2]).await.unwrap();
    let list = async |pipeline: Option<&str>, states: &[ReplayState]| -> Vec<ReplayId> {
        let listed = f.store.list(pipeline, states).await.unwrap();
        listed.into_iter().map(|r| r.id).collect()
    };
    assert_eq!(list(None, &[]).await, ids);
    let odd: Vec<_> = ids.iter().skip(1).step_by(2).cloned().collect();
    assert_eq!(list(Some("other"), &[]).await, odd);
    assert_eq!(list(Some("nobody"), &[]).await, []);
    let ended = [ReplayState::Running, ReplayState::Cancelled];
    assert_eq!(list(None, &ended).await, ids[1..3]);
    assert_eq!(list(Some(PIPELINE), &ended).await, ids[2..3]);
}

/// On a stream that starts in the frozen shared range, a replay holds both segments: `from` in
/// the shared range, at its end and past it, and the start reported for a trimmed one is the
/// stream's. `make(partitions, shared)` seeds the shared range; `trim_shared(partition, to)` of
/// the second element deletes its batches.
pub async fn create_spans_the_shared_end<T>(
    make: impl AsyncFn(u32, Vec<(u32, Change)>) -> (ReplayFixture, T),
    trim_shared: impl AsyncFn(&T, u32, Offset),
) {
    let shared = |p| vec![(p, change("other", 1, 1)), (p, change("other", 2, 2))];
    let entries = (0..3).flat_map(shared).collect();
    let (f, backend) = make(3, entries).await;
    for p in 0..3 {
        assert_eq!(f.log.shared_end(p).await.unwrap(), Offset(2));
        f.fill(p, 2).await;
    }
    let created = f.create(spec(&[(0, 1, 4), (1, 2, 4), (2, 3, 4)])).await;
    let created = created.unwrap();
    for (p, from) in [(0, 1), (1, 2), (2, 3)] {
        let at = f.log.committed(&created.group(), p).await.unwrap();
        assert_eq!(at, Some(Offset(from)));
        assert_eq!(
            f.log.read(p, Offset(from), 1).await.unwrap()[0].offset,
            Offset(from)
        );
    }
    f.store.cancel(&created.id).await.unwrap();
    trim_shared(&backend, 0, Offset(1)).await;
    trim_shared(&backend, 1, Offset(2)).await;
    match f.create(spec(&[(0, 0, 4), (1, 1, 4), (2, 0, 4)])).await {
        Err(ReplayError::RangeTrimmed { partitions }) => assert_eq!(
            partitions,
            [(0, Offset(0), Offset(1)), (1, Offset(1), Offset(2))]
        ),
        other => panic!("expected RangeTrimmed, got {other:?}"),
    }
    assert!(f.replay_rows().await.is_empty());
    f.create(spec(&[(0, 1, 4), (1, 2, 4), (2, 0, 4)]))
        .await
        .unwrap();
}

/// Of two cancels of one replay at once, one ends it and is answered the ended replay, with its
/// cursors; the other is told that it was cancelled already.
pub async fn of_two_cancels_one_gets_the_ended_replay(make: impl AsyncFn(u32) -> ReplayFixture) {
    let f = make(2).await;
    let replay = f.two_partitions().await;
    let (a, b) = tokio::join!(f.store.cancel(&replay.id), f.store.cancel(&replay.id));
    one_ended_it(&f, &replay.id, a, b).await;
}

/// What two cancels of replay `id` of [`ReplayFixture`] `f` answered: one the ended replay, one
/// [`ReplayError::Finished`].
pub async fn one_ended_it(
    f: &ReplayFixture,
    id: &ReplayId,
    a: Result<Replay, ReplayError>,
    b: Result<Replay, ReplayError>,
) {
    let (won, lost) = match (a, b) {
        (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => (won, lost),
        other => panic!("one cancel ends the replay: {other:?}"),
    };
    assert!(
        matches!(lost, ReplayError::Finished(ReplayState::Cancelled)),
        "{lost:?}"
    );
    assert_eq!(won.state, ReplayState::Cancelled);
    assert!(won.ranges.iter().all(|r| r.cursor.is_some()), "{won:?}");
    assert_eq!(f.store.get(id).await.unwrap().unwrap(), won);
}

/// Run every check that needs no shared range.
pub async fn run_all(make: impl AsyncFn(u32) -> ReplayFixture) {
    create_records_the_replay_and_holds_its_ranges(&make).await;
    ids_differ_between_databases(&make).await;
    create_replay_on_trimmed_range_rolls_back(&make).await;
    create_holds_every_range_or_none(&make).await;
    create_refuses_bad_ranges(&make).await;
    create_races_trim(&make).await;
    terminal_transition_stores_cursors_and_releases(&make).await;
    pending_replays_can_be_cancelled_or_failed(&make).await;
    cancel_finished_replay_is_an_error(&make).await;
    of_two_cancels_one_gets_the_ended_replay(&make).await;
    store_writes_are_epoch_fenced(&make).await;
    losses_are_kept_through_takeovers_and_ends(&make).await;
    a_waiting_reason_ends_with_its_run(&make).await;
    claims_respect_the_limit(&make).await;
    racing_claims_respect_the_limit(&make).await;
    finish_needs_a_failure_exactly_when_failed(&make).await;
    list_filters_by_pipeline_and_state(&make).await;
    release_ended_deletes_late_rows_only(&make).await;
    release_ended_races_create(&make).await;
    forgetting_a_pipeline_fails_its_replays(&make).await;
}
