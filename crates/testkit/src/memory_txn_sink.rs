use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use walle_core::Change;
use walle_core::sink::{
    Delivery, SinkCommit, SinkError, SinkSession, TransactionalSink, TxnOutcome,
};

use crate::RecordedDelivery;

/// What the next `write` of any session does (FIFO; `Commit` when the queue is empty).
#[derive(Debug, Clone)]
pub enum TxnScript {
    Commit,
    /// Commit, then never return (the test aborts the worker: crash after the sink commit).
    CommitThenHang,
    /// Never return and never commit (crash mid-transaction).
    Hang,
    Retry(String),
    /// Commit, then report `Unknown`.
    UnknownCommitted,
    /// Do not commit, report `Unknown`.
    UnknownAborted,
    /// Do not commit the batch; set the partition's committed state to this value and report
    /// `Unknown` (a reopen that then reports an unexpected sequence).
    UnknownSetting(Option<SinkCommit>),
}

type RejectFn = Box<dyn Fn(&Change) -> bool + Send + Sync>;

#[derive(Default)]
struct Partition {
    epoch: u64,
    committed: Option<SinkCommit>,
    visible: Vec<Change>,
    opens: usize,
}

#[derive(Default)]
struct State {
    partitions: HashMap<u32, Partition>,
    script: VecDeque<TxnScript>,
    reject: Option<RejectFn>,
    fail_opens: Option<(usize, SinkError)>,
    writes: BTreeMap<&'static str, usize>,
    deliveries: Vec<(SinkCommit, RecordedDelivery)>,
}

impl State {
    fn count(&mut self, outcome: &'static str) {
        *self.writes.entry(outcome).or_default() += 1;
    }

    fn commit(&mut self, partition: u32, batch: &[Change], commit: SinkCommit) {
        let p = self.partitions.entry(partition).or_default();
        p.visible.extend_from_slice(batch);
        p.committed = Some(commit);
        self.count("committed");
    }
}

/// In-memory scriptable `TransactionalSink` for tests. Not durable.
///
/// Each `open(p)` bumps `p`'s session epoch (the sink's own fencing counter, not the writer's
/// lease epoch); a session below the current one is fenced. A write either commits atomically
/// (appends to `visible`, sets `committed` to the `SinkCommit` given, its lease epoch included)
/// or does nothing. A write is
/// resolved in this order: fencing, then `reject_if`, then the next script step. A fenced or
/// rejected write consumes no script step.
#[derive(Default)]
pub struct MemoryTxnSink {
    state: Arc<Mutex<State>>,
}

impl MemoryTxnSink {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("state lock")
    }

    /// Queue script steps for the next writes (across all sessions and partitions).
    pub fn script(&self, steps: impl IntoIterator<Item = TxnScript>) {
        self.lock().script.extend(steps);
    }

    /// Changes matching this are `Rejected` (Fatal) whenever written; the transaction is not
    /// committed.
    pub fn reject_if(&self, f: impl Fn(&Change) -> bool + Send + Sync + 'static) {
        self.lock().reject = Some(Box::new(f));
    }

    /// Fail the next `n` opens with `err`.
    pub fn fail_opens(&self, n: usize, err: SinkError) {
        self.lock().fail_opens = Some((n, err));
    }

    /// Overwrite partition `p`'s committed state (simulates expiry with `None`, or divergence).
    pub fn set_committed(&self, p: u32, c: Option<SinkCommit>) {
        self.lock().partitions.entry(p).or_default().committed = c;
    }

    pub fn committed(&self, p: u32) -> Option<SinkCommit> {
        self.lock().partitions.get(&p).and_then(|x| x.committed)
    }

    /// Every committed change of partition `p`, in commit order (what a read_committed consumer
    /// sees).
    pub fn visible(&self, p: u32) -> Vec<Change> {
        self.lock()
            .partitions
            .get(&p)
            .map(|x| x.visible.clone())
            .unwrap_or_default()
    }

    pub fn opens(&self, p: u32) -> usize {
        self.lock().partitions.get(&p).map_or(0, |x| x.opens)
    }

    /// Number of `write` calls, per outcome name ("committed", "retry", "rejected", "fenced",
    /// "unknown"), for assertions. A hang counts nothing until it returns; `CommitThenHang`
    /// counts "committed" when it commits.
    pub fn writes(&self) -> BTreeMap<&'static str, usize> {
        self.lock().writes.clone()
    }

    /// Every `write_fenced` call (of any session), as it started: its commit and its delivery
    /// context.
    pub fn deliveries(&self) -> Vec<(SinkCommit, RecordedDelivery)> {
        self.lock().deliveries.clone()
    }
}

#[async_trait]
impl TransactionalSink for MemoryTxnSink {
    fn kind(&self) -> &'static str {
        "memory_txn"
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let mut state = self.lock();
        if let Some((n, err)) = state.fail_opens.as_mut()
            && *n > 0
        {
            *n -= 1;
            return Err(err.clone());
        }
        let p = state.partitions.entry(partition).or_default();
        p.epoch += 1;
        p.opens += 1;
        let (epoch, committed) = (p.epoch, p.committed);
        drop(state);
        let session = MemorySession {
            partition,
            epoch,
            state: Arc::clone(&self.state),
        };
        Ok((Box::new(session), committed))
    }
}

struct MemorySession {
    partition: u32,
    epoch: u64,
    state: Arc<Mutex<State>>,
}

#[async_trait]
impl SinkSession for MemorySession {
    async fn write_fenced(
        &mut self,
        batch: &[Change],
        delivery: Delivery<'_>,
        commit: SinkCommit,
    ) -> TxnOutcome {
        self.state
            .lock()
            .expect("state lock")
            .deliveries
            .push((commit, RecordedDelivery::of(batch, delivery)));
        self.write(batch, commit).await
    }

    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        let hang = {
            let mut state = self.state.lock().expect("state lock");
            let current = state.partitions.entry(self.partition).or_default().epoch;
            if self.epoch < current {
                state.count("fenced");
                return TxnOutcome::Fenced("fenced by a newer session".into());
            }
            if let Some(reject) = &state.reject {
                let rejected: Vec<(usize, SinkError)> = batch
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| reject(c))
                    .map(|(i, _)| (i, SinkError::fatal("rejected by the sink")))
                    .collect();
                if !rejected.is_empty() {
                    state.count("rejected");
                    return TxnOutcome::Rejected(rejected);
                }
            }
            match state.script.pop_front().unwrap_or(TxnScript::Commit) {
                TxnScript::Commit => {
                    state.commit(self.partition, batch, commit);
                    return TxnOutcome::Committed;
                }
                TxnScript::CommitThenHang => {
                    state.commit(self.partition, batch, commit);
                    true
                }
                TxnScript::Hang => true,
                TxnScript::Retry(message) => {
                    state.count("retry");
                    return TxnOutcome::Retry(SinkError::retryable(message));
                }
                TxnScript::UnknownCommitted => {
                    state.commit(self.partition, batch, commit);
                    state.count("unknown");
                    return TxnOutcome::Unknown(SinkError::retryable("outcome unknown"));
                }
                TxnScript::UnknownAborted => {
                    state.count("unknown");
                    return TxnOutcome::Unknown(SinkError::retryable("outcome unknown"));
                }
                TxnScript::UnknownSetting(to) => {
                    state
                        .partitions
                        .entry(self.partition)
                        .or_default()
                        .committed = to;
                    state.count("unknown");
                    return TxnOutcome::Unknown(SinkError::retryable("outcome unknown"));
                }
            }
        };
        debug_assert!(hang);
        std::future::pending().await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use walle_core::log::Offset;

    use super::*;
    use crate::{change, txn_sink_conformance};

    fn commit(next: u64, seq: u64) -> SinkCommit {
        SinkCommit {
            next: Offset(next),
            seq,
            epoch: 1,
            log: None,
        }
    }

    #[tokio::test]
    async fn memory_txn_sink_conformance() {
        let bad = change("src", 99, 99);
        txn_sink_conformance::run_all(
            async || {
                let sink = MemoryTxnSink::new();
                sink.reject_if(|c| c.position == change("src", 99, 99).position);
                sink
            },
            Some(bad),
            async |sink: &MemoryTxnSink, p| sink.visible(p),
        )
        .await;
    }

    #[tokio::test]
    async fn script_commit_then_hang_commits_before_hanging() {
        let sink = MemoryTxnSink::new();
        sink.script([TxnScript::CommitThenHang]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let batch = vec![change("src", 1, 1)];
        let hung = tokio::time::timeout(
            Duration::from_millis(50),
            session.write(&batch, commit(1, 1)),
        )
        .await;
        assert!(hung.is_err(), "write must not return");
        assert_eq!(sink.committed(0), Some(commit(1, 1)));
        assert_eq!(sink.visible(0), batch);
        assert_eq!(sink.writes().get("committed"), Some(&1));
    }

    #[tokio::test]
    async fn hang_does_not_commit() {
        let sink = MemoryTxnSink::new();
        sink.script([TxnScript::Hang]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let hung = tokio::time::timeout(
            Duration::from_millis(50),
            session.write(&[change("src", 1, 1)], commit(1, 1)),
        )
        .await;
        assert!(hung.is_err());
        assert_eq!(sink.committed(0), None);
        assert!(sink.visible(0).is_empty());
        assert!(sink.writes().is_empty());
    }

    #[tokio::test]
    async fn unknown_aborted_does_not_commit() {
        let sink = MemoryTxnSink::new();
        sink.script([TxnScript::UnknownAborted]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let outcome = session.write(&[change("src", 1, 1)], commit(1, 1)).await;
        assert!(matches!(outcome, TxnOutcome::Unknown(_)));
        assert_eq!(sink.committed(0), None);
        assert!(sink.visible(0).is_empty());
        assert_eq!(sink.writes().get("unknown"), Some(&1));
    }

    #[tokio::test]
    async fn unknown_committed_commits() {
        let sink = MemoryTxnSink::new();
        sink.script([TxnScript::UnknownCommitted]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let outcome = session.write(&[change("src", 1, 1)], commit(1, 1)).await;
        assert!(matches!(outcome, TxnOutcome::Unknown(_)));
        assert_eq!(sink.committed(0), Some(commit(1, 1)));
        assert_eq!(sink.visible(0).len(), 1);
        let (_s, reported) = sink.open(0).await.unwrap();
        assert_eq!(reported, Some(commit(1, 1)));
    }

    #[tokio::test]
    async fn unknown_setting_sets_committed_without_batch() {
        let sink = MemoryTxnSink::new();
        sink.script([TxnScript::UnknownSetting(Some(commit(7, 9)))]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let outcome = session.write(&[change("src", 1, 1)], commit(1, 1)).await;
        assert!(matches!(outcome, TxnOutcome::Unknown(_)));
        assert!(sink.visible(0).is_empty());
        assert_eq!(sink.committed(0), Some(commit(7, 9)));
        let (_s, reported) = sink.open(0).await.unwrap();
        assert_eq!(reported, Some(commit(7, 9)));

        sink.script([TxnScript::UnknownSetting(None)]);
        let (mut session, _) = sink.open(0).await.unwrap();
        session.write(&[], commit(1, 1)).await;
        assert_eq!(sink.committed(0), None);
    }

    #[tokio::test]
    async fn retry_script_commits_nothing_and_is_consumed_once() {
        let sink = MemoryTxnSink::new();
        sink.script([TxnScript::Retry("boom".into())]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let batch = vec![change("src", 1, 1)];
        match session.write(&batch, commit(1, 1)).await {
            TxnOutcome::Retry(e) => assert_eq!(e.message, "boom"),
            other => panic!("expected Retry, got {other:?}"),
        }
        assert!(sink.visible(0).is_empty());
        assert_eq!(
            session.write(&batch, commit(1, 1)).await,
            TxnOutcome::Committed
        );
        let writes = sink.writes();
        assert_eq!(writes.get("retry"), Some(&1));
        assert_eq!(writes.get("committed"), Some(&1));
    }

    #[tokio::test]
    async fn reject_if_lists_every_match_and_consumes_no_script() {
        let sink = MemoryTxnSink::new();
        sink.reject_if(|c| c.position == change("src", 9, 9).position);
        sink.script([TxnScript::Retry("later".into())]);
        let (mut session, _) = sink.open(0).await.unwrap();
        let bad = change("src", 9, 9);
        let batch = vec![bad.clone(), change("src", 1, 1), bad];
        match session.write(&batch, commit(3, 1)).await {
            TxnOutcome::Rejected(r) => {
                assert_eq!(r.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![0, 2]);
                assert!(
                    r.iter()
                        .all(|(_, e)| e.class == walle_core::sink::ErrorClass::Fatal)
                );
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
        assert!(sink.visible(0).is_empty());
        // The Retry step was not consumed by the rejected write.
        assert!(matches!(
            session.write(&[], commit(3, 1)).await,
            TxnOutcome::Retry(_)
        ));
        assert_eq!(sink.writes().get("rejected"), Some(&1));
    }

    #[tokio::test]
    async fn fenced_write_consumes_no_script() {
        let sink = MemoryTxnSink::new();
        let (mut old, _) = sink.open(0).await.unwrap();
        let (_new, _) = sink.open(0).await.unwrap();
        sink.script([TxnScript::Hang]);
        let outcome = old.write(&[change("src", 1, 1)], commit(1, 1)).await;
        assert_eq!(
            outcome,
            TxnOutcome::Fenced("fenced by a newer session".into())
        );
        assert_eq!(sink.writes().get("fenced"), Some(&1));
        assert_eq!(sink.opens(0), 2);
    }

    #[tokio::test]
    async fn partitions_are_independent() {
        let sink = MemoryTxnSink::new();
        let (mut a, _) = sink.open(0).await.unwrap();
        let (mut b, _) = sink.open(1).await.unwrap();
        assert_eq!(
            a.write(&[change("src", 1, 1)], commit(1, 1)).await,
            TxnOutcome::Committed
        );
        assert_eq!(b.write(&[], commit(4, 1)).await, TxnOutcome::Committed);
        assert_eq!(sink.visible(0).len(), 1);
        assert!(sink.visible(1).is_empty());
        assert_eq!(sink.committed(1), Some(commit(4, 1)));
    }

    #[tokio::test]
    async fn fail_opens_then_succeeds_and_set_committed_is_reported() {
        let sink = MemoryTxnSink::new();
        sink.fail_opens(2, SinkError::retryable("down"));
        assert!(sink.open(0).await.is_err());
        assert!(sink.open(0).await.is_err());
        assert_eq!(sink.opens(0), 0);
        sink.set_committed(0, Some(commit(3, 3)));
        let (_s, reported) = sink.open(0).await.unwrap();
        assert_eq!(reported, Some(commit(3, 3)));
        assert_eq!(sink.opens(0), 1);
    }
}
