//! Behaviour every `TransactionalSink` must have. Call `run_all` from a sink crate's tests.
//!
//! `make` builds a fresh sink for each check, so checks do not see each other's state. `visible`
//! reads what a `read_committed` consumer sees of a partition of the given sink; it takes the sink
//! because `make` returns a new one every time.

use walle_core::Change;
use walle_core::log::{LogId, Offset};
use walle_core::sink::{SinkCommit, TransactionalSink, TxnOutcome};

use crate::change;

/// The writer lease epoch of every check's commits: a reopen must report it back unchanged.
const EPOCH: u64 = 1_700_000_000_123;

fn commit(next: u64, seq: u64) -> SinkCommit {
    SinkCommit {
        next: Offset(next),
        seq,
        epoch: EPOCH,
        log: None,
    }
}

/// A fresh partition reports no commit.
pub async fn open_fresh_reports_nothing<S: TransactionalSink>(make: &impl AsyncFn() -> S) {
    let sink = make().await;
    let (_session, committed) = sink.open(0).await.expect("open");
    assert_eq!(committed, None, "fresh partition must report no commit");
}

/// A committed write is visible, and a reopen reports its commit, the writer's epoch included.
pub async fn write_then_reopen_reports_commit<S: TransactionalSink>(
    make: &impl AsyncFn() -> S,
    visible: &impl AsyncFn(&S, u32) -> Vec<Change>,
) {
    let sink = make().await;
    let batch = vec![change("src", 1, 1), change("src", 2, 2)];
    let (mut session, _) = sink.open(0).await.expect("open");
    let c = commit(2, 1);
    assert_eq!(session.write(&batch, c).await, TxnOutcome::Committed);
    assert_eq!(visible(&sink, 0).await, batch, "committed batch is visible");
    let (_session, committed) = sink.open(0).await.expect("reopen");
    assert_eq!(committed, Some(c), "reopen reports the last commit");
    // A later writer's epoch replaces the earlier one.
    let (mut session, _) = sink.open(0).await.expect("reopen");
    let later = SinkCommit {
        next: Offset(2),
        seq: 2,
        epoch: EPOCH + 1,
        log: None,
    };
    assert_eq!(session.write(&[], later).await, TxnOutcome::Committed);
    let (_session, committed) = sink.open(0).await.expect("reopen");
    assert_eq!(
        committed,
        Some(later),
        "reopen reports the latest writer's epoch"
    );
}

/// An empty batch commits: `seq` advances and nothing new becomes visible.
pub async fn offset_only_write_commits<S: TransactionalSink>(
    make: &impl AsyncFn() -> S,
    visible: &impl AsyncFn(&S, u32) -> Vec<Change>,
) {
    let sink = make().await;
    let batch = vec![change("src", 1, 1)];
    let (mut session, _) = sink.open(0).await.expect("open");
    assert_eq!(
        session.write(&batch, commit(1, 1)).await,
        TxnOutcome::Committed
    );
    let c = commit(5, 2);
    assert_eq!(session.write(&[], c).await, TxnOutcome::Committed);
    assert_eq!(
        visible(&sink, 0).await,
        batch,
        "an offset-only write adds nothing visible"
    );
    let (_session, committed) = sink.open(0).await.expect("reopen");
    assert_eq!(committed, Some(c), "reopen reports the offset-only commit");
}

/// Opening a partition fences the older session: its write is `Fenced` and invisible.
pub async fn older_session_is_fenced_by_newer_open<S: TransactionalSink>(
    make: &impl AsyncFn() -> S,
    visible: &impl AsyncFn(&S, u32) -> Vec<Change>,
) {
    let sink = make().await;
    let (mut old, _) = sink.open(0).await.expect("open old");
    let (mut new, _) = sink.open(0).await.expect("open new");
    let stale = vec![change("src", 1, 1)];
    let outcome = old.write(&stale, commit(1, 1)).await;
    assert!(
        matches!(outcome, TxnOutcome::Fenced(_)),
        "older session must be fenced, got {outcome:?}"
    );
    let fresh = vec![change("src", 2, 2)];
    assert_eq!(new.write(&fresh, commit(1, 1)).await, TxnOutcome::Committed);
    assert_eq!(
        visible(&sink, 0).await,
        fresh,
        "only the newer session's write is visible"
    );
}

/// A write containing a change the sink rejects is `Rejected` naming its index, invisible, and
/// leaves the previous commit in place.
pub async fn rejected_write_is_invisible<S: TransactionalSink>(
    make: &impl AsyncFn() -> S,
    visible: &impl AsyncFn(&S, u32) -> Vec<Change>,
    bad: Change,
) {
    let sink = make().await;
    let good = vec![change("src", 1, 1)];
    let (mut session, _) = sink.open(0).await.expect("open");
    let first = commit(1, 1);
    assert_eq!(session.write(&good, first).await, TxnOutcome::Committed);
    let batch = vec![change("src", 2, 2), bad];
    match session.write(&batch, commit(3, 2)).await {
        TxnOutcome::Rejected(rejected) => {
            let indexes: Vec<usize> = rejected.iter().map(|(i, _)| *i).collect();
            assert_eq!(indexes, vec![1], "rejection names the bad change");
        }
        other => panic!("expected Rejected, got {other:?}"),
    }
    assert_eq!(visible(&sink, 0).await, good, "rejected batch is invisible");
    let (_session, committed) = sink.open(0).await.expect("reopen");
    assert_eq!(
        committed,
        Some(first),
        "reopen still reports the previous commit"
    );
}

/// The walle log identity a commit carries comes back from a reopen, and a commit without one
/// reopens without one.
pub async fn log_identity_round_trips<S: TransactionalSink>(make: &impl AsyncFn() -> S) {
    let sink = make().await;
    let a = LogId::from_u128(0x0190_a0b0_c0d0_7e0f_8a1b_2c3d_4e5f_6a7b);
    let (mut session, _) = sink.open(0).await.expect("open");
    let with_log = SinkCommit {
        log: Some(a),
        ..commit(1, 1)
    };
    assert_eq!(
        session.write(&[change("src", 1, 1)], with_log).await,
        TxnOutcome::Committed
    );
    let (mut session, committed) = sink.open(0).await.expect("reopen");
    assert_eq!(committed, Some(with_log), "the identity round-trips");
    assert_eq!(committed.and_then(|c| c.log), Some(a));
    let without_log = commit(2, 2);
    assert_eq!(
        session.write(&[change("src", 2, 2)], without_log).await,
        TxnOutcome::Committed
    );
    let (_session, committed) = sink.open(0).await.expect("reopen");
    assert_eq!(committed, Some(without_log));
    assert_eq!(
        committed.and_then(|c| c.log),
        None,
        "no identity stays none"
    );
}

/// Runs every check. `bad` is a change the sink rejects when written; `None` skips the rejection
/// check for sinks that cannot be made to reject.
pub async fn run_all<S: TransactionalSink>(
    make: impl AsyncFn() -> S,
    bad: Option<Change>,
    visible: impl AsyncFn(&S, u32) -> Vec<Change>,
) {
    open_fresh_reports_nothing(&make).await;
    write_then_reopen_reports_commit(&make, &visible).await;
    offset_only_write_commits(&make, &visible).await;
    older_session_is_fenced_by_newer_open(&make, &visible).await;
    if let Some(bad) = bad {
        rejected_write_is_invisible(&make, &visible, bad).await;
    }
    log_identity_round_trips(&make).await;
}
