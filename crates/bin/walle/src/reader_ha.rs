//! Reader high availability (D6, `cluster.mode: distributed`).
//!
//! Every reader process that lists a source registers in the `readers` scope; the coordinator
//! grants one of them the lease `reader:<source>`. A [`ReaderSupervisor`] runs the source only
//! while its process holds that lease:
//!
//! - **Standby** (no valid guard for the source): nothing runs. The readiness flag is set, with
//!   role `standby`, so `/readyz` stays 200.
//! - A guard is adopted ([`LeaseGuard::adopt`]) before its term starts; a guard the coordinator
//!   abandoned (at a stop, before this supervisor took it: the coordinator hands that lease back
//!   itself) is skipped.
//! - **Leader**: the emitter of the term is built from the guard (`reader:<source>` at the lease
//!   epoch, see [`leased_emitter`]), so the source's own first step, `Emitter::fence` of its
//!   writer and `backfill:<source>`, records the new epoch before any append: an in-flight append
//!   of the old leader either committed before it or is `Fenced`, and its position was never
//!   acknowledged. The emitter refuses every append once the guard is invalid
//!   (`LogError::LeaseLost`). The readiness flag has role `leader` and is set by the source once
//!   it streams (the source must be built with the same flag, `PostgresSource::with_readiness`).
//! - The source is cancelled when the guard is **lost** (deadline, or marked lost), when it is
//!   **revoked** (only at shutdown: readers are sticky), when the supervisor's `stop` fires, or
//!   when the guard leaves the published map. After a revoke or a stop, once `Source::run`
//!   returned, the supervisor calls [`LeaseHandback::release`] if the guard is still valid; after
//!   a loss it calls [`LeaseHandback::relinquish`] (never `release`). Exactly one call per term.
//! - A start that finds the replication slot busy (`SourceError::SlotBusy`: a stale leader's
//!   walsender, which `takeover_terminate` terminates) is retried while the guard is valid, after
//!   1 s doubling to 30 s (reset by a run that lasts 30 s). The source classifies a failure as
//!   busy only when its pipeline never streamed. As a backstop, busy starts that go on in one
//!   term for [`busy_limit`] halt the source like any other error (reported, halt backoff).
//! - Any other error halts the source on its leader: it keeps the lease and restarts after a
//!   backoff of 30 s doubling to 5 min, reported through [`ReaderSupervisor::state`] (WARN on
//!   every halt); a restarted run that lasts 30 s clears the report and the backoff. One bad
//!   source therefore never crashes every reader in turn. An error once the guard is invalid, or
//!   `Fenced`/`LeaseLost` from the emitter (a newer leader exists), counts as a loss. A panic of
//!   the source's run is such an error too: it halts the source rather than the process.
//!
//! A supervisor whose `run` future is dropped makes no handback call; the coordinator takes the
//! lease again once `lease_ttl` has passed without one.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt as _;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use walle_core::cluster::{LeaseGuard, LeaseHandback, LeaseName};
use walle_core::emit::{AppendGate, Emitter, LogEmitter};
use walle_core::health::ReadyFlag;
use walle_core::log::{LogError, LogStore, WriterLease};
use walle_core::source::{Source, SourceError};

/// First restart delay of a halted source.
pub const HALT_BACKOFF: Duration = Duration::from_secs(30);
/// Longest restart delay of a halted source.
pub const HALT_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// First delay before a start that found the slot busy is tried again.
pub const BUSY_RETRY: Duration = Duration::from_secs(1);
/// Longest delay between busy starts; a run that lasts this long resets it to [`BUSY_RETRY`].
pub const BUSY_RETRY_MAX: Duration = Duration::from_secs(30);

/// How long busy starts may go on in one term before the source halts (reported, with the halt
/// backoff), so a fault classified as a busy slot cannot hide behind retries for ever:
/// `SLOT_RELEASE_WAIT` (60 s) plus twice `takeover_terminate`'s `terminate_after` (the cluster's
/// `lease_ttl`), or 3 min without takeover (the server's `wal_sender_timeout` frees the slot).
pub fn busy_limit(terminate_after: Option<Duration>) -> Duration {
    const SLOT_RELEASE_WAIT: Duration = Duration::from_secs(60);
    terminate_after.map_or(Duration::from_secs(180), |t| SLOT_RELEASE_WAIT + t * 2)
}

/// The lease guards a member holds in the `readers` scope, by item (source id).
pub type Guards = BTreeMap<String, LeaseGuard>;

/// Builds the emitter of one leadership term from its guard.
pub type EmitterFactory = Box<dyn Fn(LeaseGuard) -> Arc<dyn Emitter> + Send + Sync>;

/// The emitter factory of a reader in distributed mode: `LogEmitter` as `reader:<source>` at the
/// guard's epoch, through `gate` scoped to `source` (decision N7), refusing appends once the
/// guard is invalid.
pub fn leased_emitter(
    log: Arc<dyn LogStore>,
    gate: AppendGate,
    source: &str,
) -> impl Fn(LeaseGuard) -> Arc<dyn Emitter> + Send + Sync + 'static {
    let writer = format!("reader:{source}");
    let gate = gate.for_source(&walle_core::SourceId::from(source));
    move |guard: LeaseGuard| -> Arc<dyn Emitter> {
        Arc::new(
            LogEmitter::new(
                Arc::clone(&log),
                WriterLease {
                    writer: writer.clone(),
                    epoch: guard.epoch(),
                },
            )
            .with_gate(gate.clone())
            .with_guard(guard),
        )
    }
}

/// What a reader supervisor is doing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReaderState {
    /// It holds no lease for its source.
    Standby,
    /// It leads the source at `epoch`.
    Leading { epoch: u64 },
    /// It leads the source at `epoch`, which stopped on `error` and restarts after a backoff.
    Halted { epoch: u64, error: String },
}

/// Runs one source while this process holds its reader lease. See the module docs.
pub struct ReaderSupervisor {
    source_id: String,
    source: Arc<dyn Source>,
    emitter_factory: EmitterFactory,
    guards: watch::Receiver<Guards>,
    handback: Arc<dyn LeaseHandback>,
    readiness: ReadyFlag,
    state: watch::Sender<ReaderState>,
    busy_limit: Duration,
}

/// How one leadership term ended, or why its source run stopped.
#[derive(Debug)]
enum Stop {
    Revoked,
    Lost(String),
    /// The supervisor's `stop`, or the guard left the published map.
    Shutdown,
    Halted(SourceError),
    Busy(SourceError),
}

impl ReaderSupervisor {
    /// A supervisor of `source` (id `source_id`), leading it while `guards` (the coordinator's
    /// published map for the `readers` scope) holds a valid guard of `reader:<source_id>`.
    /// `readiness` is the reader's component flag, shared with the source.
    pub fn new(
        source_id: impl Into<String>,
        source: Arc<dyn Source>,
        emitter_factory: impl Fn(LeaseGuard) -> Arc<dyn Emitter> + Send + Sync + 'static,
        guards: watch::Receiver<Guards>,
        handback: Arc<dyn LeaseHandback>,
        readiness: ReadyFlag,
    ) -> Self {
        Self {
            source_id: source_id.into(),
            source,
            emitter_factory: Box::new(emitter_factory),
            guards,
            handback,
            readiness,
            state: watch::channel(ReaderState::Standby).0,
            busy_limit: busy_limit(None),
        }
    }

    /// Halt the source once busy starts have gone on for `limit` in one term (default
    /// [`busy_limit`]`(None)`; pass `busy_limit(Some(lease_ttl))` with `takeover_terminate`).
    #[must_use]
    pub fn with_busy_limit(mut self, limit: Duration) -> Self {
        self.busy_limit = limit;
        self
    }

    /// Follows what the supervisor is doing (for the readiness report, heartbeats and logs).
    pub fn state(&self) -> watch::Receiver<ReaderState> {
        self.state.subscribe()
    }

    /// Lead or stand by until `stop` fires; returns once the source stopped and its lease was
    /// handed back.
    pub async fn run(mut self, stop: CancellationToken) {
        let name = LeaseName::Reader {
            source: self.source_id.clone(),
        };
        // The epoch of the last term: handed back, so a guard of that epoch (or older) still in
        // the map is never run again. Epochs only grow per lease.
        let mut ended: Option<u64> = None;
        let mut watching = true;
        loop {
            self.readiness.set_standby();
            self.state.send_replace(ReaderState::Standby);
            let guard = loop {
                let current = self.current(&name).filter(|guard| {
                    guard.is_valid() && ended.is_none_or(|last| guard.epoch() > last)
                });
                if let Some(guard) = current {
                    if guard.adopt() {
                        break guard;
                    }
                    // Abandoned by the coordinator (it stops and hands the lease back itself).
                    ended = Some(guard.epoch());
                    continue;
                }
                tokio::select! {
                    () = stop.cancelled() => return,
                    // `Err`: the coordinator is gone; no lease comes any more.
                    changed = self.guards.changed(), if watching => watching = changed.is_ok(),
                }
            };
            ended = Some(guard.epoch());
            self.lead(&guard, &stop, &mut watching).await;
            if stop.is_cancelled() {
                return;
            }
        }
    }

    /// The published guard of `name`, if any.
    fn current(&mut self, name: &LeaseName) -> Option<LeaseGuard> {
        self.guards
            .borrow_and_update()
            .values()
            .find(|guard| guard.name() == name)
            .cloned()
    }

    /// Whether the published map still holds `name` at `epoch`.
    fn published(&mut self, name: &LeaseName, epoch: u64) -> bool {
        self.current(name)
            .is_some_and(|guard| guard.epoch() == epoch)
    }

    /// One leadership term under `guard`: runs the source (restarting it after busy starts and
    /// halts) until the term ends, then hands the lease back.
    async fn lead(&mut self, guard: &LeaseGuard, stop: &CancellationToken, watching: &mut bool) {
        let name = guard.name().clone();
        let epoch = guard.epoch();
        let source = self.source_id.clone();
        tracing::info!(source, epoch, "reader leading");
        self.readiness.set_leader();
        self.state.send_replace(ReaderState::Leading { epoch });
        let mut halt_delay = HALT_BACKOFF;
        let mut busy_delay = BUSY_RETRY;
        // When the current streak of busy starts began.
        let mut busy_since: Option<tokio::time::Instant> = None;
        let mut halted = false;
        let end = loop {
            let started = tokio::time::Instant::now();
            let token = CancellationToken::new();
            let emitter = (self.emitter_factory)(guard.clone());
            let source_run = Arc::clone(&self.source);
            // A panic in the run halts the source like any other error instead of unwinding out
            // of the supervisor (single mode, which has no supervisor, still fails on a panic).
            let mut run = pin!(
                AssertUnwindSafe(source_run.run(emitter, token.clone()))
                    .catch_unwind()
                    .map(|caught| caught.unwrap_or_else(|panic| Err(panicked(&*panic))))
            );
            // A restart after a halt clears the report once it has lasted `HALT_BACKOFF`.
            let mut clear = pin!(tokio::time::sleep(HALT_BACKOFF));
            let mut cause: Option<Stop> = None;
            let result = loop {
                tokio::select! {
                    biased;
                    () = guard.lost(), if cause.is_none() => {
                        cause = Some(Stop::Lost("the lease was lost".into()));
                        token.cancel();
                    }
                    () = stop.cancelled(), if cause.is_none() => {
                        cause = Some(Stop::Shutdown);
                        token.cancel();
                    }
                    () = guard.revoked(), if cause.is_none() => {
                        cause = Some(Stop::Revoked);
                        token.cancel();
                    }
                    changed = self.guards.changed(), if cause.is_none() && *watching => {
                        *watching = changed.is_ok();
                        if *watching && !self.published(&name, epoch) {
                            // Gone from the map (dropped as lost, or replaced): stop.
                            cause = Some(Stop::Shutdown);
                            token.cancel();
                        }
                    }
                    result = &mut run => break result,
                    () = &mut clear, if halted => {
                        halted = false;
                        halt_delay = HALT_BACKOFF;
                        self.state.send_replace(ReaderState::Leading { epoch });
                    }
                }
            };
            if started.elapsed() >= BUSY_RETRY_MAX {
                busy_delay = BUSY_RETRY;
            }
            let mut stop_as = Self::classify(cause, result, guard);
            match &stop_as {
                Stop::Busy(error) => {
                    let since = *busy_since.get_or_insert(started);
                    if since.elapsed() >= self.busy_limit {
                        busy_since = None;
                        busy_delay = BUSY_RETRY;
                        stop_as = Stop::Halted(SourceError::Other(format!(
                            "the replication slot stayed busy for {:?}: {error}",
                            self.busy_limit
                        )));
                    }
                }
                _ => busy_since = None,
            }
            let delay = match stop_as {
                Stop::Busy(error) => {
                    let delay = busy_delay;
                    busy_delay = (busy_delay * 2).min(BUSY_RETRY_MAX);
                    tracing::info!(source, epoch, %error, retry_in = ?delay, "replication slot busy; retrying the start");
                    delay
                }
                Stop::Halted(error) => {
                    let delay = halt_delay;
                    halt_delay = (halt_delay * 2).min(HALT_BACKOFF_MAX);
                    halted = true;
                    tracing::warn!(
                        source,
                        epoch,
                        %error,
                        retry_in = ?delay,
                        "reader halted; it keeps its lease and restarts after a backoff"
                    );
                    self.state.send_replace(ReaderState::Halted {
                        epoch,
                        error: error.to_string(),
                    });
                    delay
                }
                ended => break ended,
            };
            let waited = tokio::time::sleep(delay);
            let mut waited = pin!(waited);
            let interrupted = loop {
                tokio::select! {
                    biased;
                    () = guard.lost() => break Some(Stop::Lost("the lease was lost while the reader waited to restart".into())),
                    () = stop.cancelled() => break Some(Stop::Shutdown),
                    () = guard.revoked() => break Some(Stop::Revoked),
                    changed = self.guards.changed(), if *watching => {
                        *watching = changed.is_ok();
                        if *watching && !self.published(&name, epoch) {
                            break Some(Stop::Shutdown);
                        }
                    }
                    () = &mut waited => break None,
                }
            };
            if let Some(end) = interrupted {
                break end;
            }
        };
        self.readiness.set_standby();
        self.state.send_replace(ReaderState::Standby);
        match end {
            Stop::Revoked | Stop::Shutdown if guard.is_valid() => {
                tracing::info!(source, epoch, "reader stopped; releasing its lease");
                self.handback.release(&name, epoch);
            }
            Stop::Revoked | Stop::Shutdown => {
                self.handback.relinquish(
                    &name,
                    epoch,
                    "the lease was lost while the reader stopped",
                );
            }
            Stop::Lost(reason) => {
                tracing::warn!(source, epoch, %reason, "reader lost its lease; relinquishing");
                self.handback.relinquish(&name, epoch, &reason);
            }
            Stop::Halted(_) | Stop::Busy(_) => unreachable!("halts and busy starts restart"),
        }
    }

    /// Why a source run ended: `cause` is the event that cancelled it, if one did.
    fn classify(cause: Option<Stop>, result: Result<(), SourceError>, guard: &LeaseGuard) -> Stop {
        if !guard.is_valid() {
            return match (cause, result) {
                (Some(Stop::Lost(reason)), _) => Stop::Lost(reason),
                (_, Err(e)) => Stop::Lost(format!("lease lost: {e}")),
                (_, Ok(())) => Stop::Lost("the lease was lost".into()),
            };
        }
        match (cause, result) {
            (Some(cause), _) => cause,
            (
                None,
                Err(SourceError::Emit(e @ (LogError::LeaseLost { .. } | LogError::Fenced { .. }))),
            ) => Stop::Lost(e.to_string()),
            (None, Err(e @ SourceError::SlotBusy(_))) => Stop::Busy(e),
            (None, Err(e)) => Stop::Halted(e),
            (None, Ok(())) => {
                Stop::Halted(SourceError::Other("the source stopped by itself".into()))
            }
        }
    }
}

/// The error a panicked source run halts with.
fn panicked(panic: &(dyn std::any::Any + Send)) -> SourceError {
    let message = panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic without a message".to_owned());
    SourceError::Other(format!("the source panicked: {message}"))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use tokio::time::Instant;
    use walle_core::Change;
    use walle_core::cluster::{GuardControl, TokioClock};
    use walle_core::log::{
        ConsumerGroup, ConsumerLease, Floor, LogEntry, Offset, OffsetRange, OldestRetained,
        WriterLease,
    };
    use walle_testkit::MemoryLog;

    use super::*;

    const SOURCE: &str = "src";

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Event {
        Started(u64),
        Returned(u64),
        Released(u64),
        Relinquished(u64),
    }

    #[derive(Debug, Clone, Copy)]
    enum Behaviour {
        /// Dispatch one change, set ready, wait for the shutdown.
        Stream,
        Busy,
        Fatal,
        /// Panics after the fence.
        Panic,
    }

    type Events = Arc<Mutex<Vec<(Instant, Event)>>>;

    /// A source that fences like the Postgres source, then behaves as scripted (`Stream` once the
    /// script is empty).
    struct FakeSource {
        script: Mutex<VecDeque<Behaviour>>,
        events: Events,
        ready: ReadyFlag,
        lsn: Mutex<u64>,
    }

    #[async_trait]
    impl Source for FakeSource {
        fn kind(&self) -> &'static str {
            "fake"
        }

        async fn run(
            &self,
            emitter: Arc<dyn Emitter>,
            shutdown: CancellationToken,
        ) -> Result<(), SourceError> {
            let epoch = emitter.epoch();
            push(&self.events, Event::Started(epoch));
            let behaviour = self
                .script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Behaviour::Stream);
            let result = async {
                emitter.fence(&[&format!("backfill:{SOURCE}")]).await?;
                match behaviour {
                    Behaviour::Busy => Err(SourceError::SlotBusy("slot in use".into())),
                    Behaviour::Fatal => Err(SourceError::Other("boom".into())),
                    Behaviour::Panic => panic!("source exploded"),
                    Behaviour::Stream => {
                        let lsn = {
                            let mut lsn = self.lsn.lock().unwrap();
                            *lsn += 1;
                            *lsn
                        };
                        emitter
                            .dispatch(vec![walle_testkit::change(SOURCE, lsn, 1)])
                            .await?;
                        self.ready.set(true);
                        shutdown.cancelled().await;
                        self.ready.set(false);
                        Ok(())
                    }
                }
            }
            .await;
            push(&self.events, Event::Returned(epoch));
            result
        }
    }

    fn push(events: &Events, event: Event) {
        events.lock().unwrap().push((Instant::now(), event));
    }

    struct Handback(Events);

    impl LeaseHandback for Handback {
        fn release(&self, name: &LeaseName, epoch: u64) {
            assert_eq!(name, &lease_name());
            push(&self.0, Event::Released(epoch));
        }

        fn relinquish(&self, name: &LeaseName, epoch: u64, _reason: &str) {
            assert_eq!(name, &lease_name());
            push(&self.0, Event::Relinquished(epoch));
        }
    }

    /// Records every append `(writer, epoch, changes)` in order, over a `MemoryLog`.
    struct Recording {
        inner: MemoryLog,
        appends: Mutex<Vec<(String, u64, usize)>>,
    }

    #[async_trait]
    impl LogStore for Recording {
        fn partitions(&self) -> u32 {
            self.inner.partitions()
        }

        async fn identity(
            &self,
            group: &walle_core::log::ConsumerGroup,
        ) -> Result<walle_core::log::LogIdentity, walle_core::log::LogError> {
            self.inner.identity(group).await
        }

        async fn shared_end(
            &self,
            partition: u32,
        ) -> Result<walle_core::log::Offset, walle_core::log::LogError> {
            self.inner.shared_end(partition).await
        }

        async fn append(
            &self,
            lease: &WriterLease,
            partition: u32,
            batch: Vec<Change>,
        ) -> Result<OffsetRange, LogError> {
            self.appends
                .lock()
                .unwrap()
                .push((lease.writer.clone(), lease.epoch, batch.len()));
            self.inner.append(lease, partition, batch).await
        }

        async fn read(&self, p: u32, from: Offset, max: usize) -> Result<Vec<LogEntry>, LogError> {
            self.inner.read(p, from, max).await
        }

        async fn end(&self, p: u32) -> Result<Offset, LogError> {
            self.inner.end(p).await
        }

        async fn wait_for(&self, p: u32, after: Offset, t: Duration) -> Result<bool, LogError> {
            self.inner.wait_for(p, after, t).await
        }

        async fn commit(
            &self,
            g: &ConsumerGroup,
            l: &ConsumerLease,
            p: u32,
            o: Offset,
        ) -> Result<(), LogError> {
            self.inner.commit(g, l, p, o).await
        }

        async fn committed(&self, g: &ConsumerGroup, p: u32) -> Result<Option<Offset>, LogError> {
            self.inner.committed(g, p).await
        }

        async fn join(
            &self,
            g: &ConsumerGroup,
            l: &ConsumerLease,
            p: u32,
        ) -> Result<Offset, LogError> {
            self.inner.join(g, l, p).await
        }

        async fn claim(
            &self,
            g: &ConsumerGroup,
            l: &ConsumerLease,
            p: u32,
        ) -> Result<Offset, LogError> {
            self.inner.claim(g, l, p).await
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

        async fn floor(&self, g: &ConsumerGroup, p: u32) -> Result<Option<Floor>, LogError> {
            self.inner.floor(g, p).await
        }
    }

    fn lease_name() -> LeaseName {
        LeaseName::Reader {
            source: SOURCE.into(),
        }
    }

    /// A guard of `reader:src` at `epoch`, valid for `ttl` unless extended.
    fn issue(epoch: u64, ttl: Duration) -> (GuardControl, LeaseGuard) {
        LeaseGuard::issue(
            lease_name(),
            epoch,
            Instant::now() + ttl,
            Arc::new(TokioClock),
        )
    }

    struct Harness {
        events: Events,
        ready: ReadyFlag,
        guards: watch::Sender<Guards>,
        log: Arc<Recording>,
        state: watch::Receiver<ReaderState>,
        stop: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    fn start(script: &[Behaviour]) -> Harness {
        start_with(script, busy_limit(None))
    }

    fn start_with(script: &[Behaviour], limit: Duration) -> Harness {
        let events: Events = Arc::default();
        let ready = ReadyFlag::detached();
        let source = Arc::new(FakeSource {
            script: Mutex::new(script.iter().copied().collect()),
            events: Arc::clone(&events),
            ready: ready.clone(),
            lsn: Mutex::new(0),
        });
        let log = Arc::new(Recording {
            inner: MemoryLog::new(1),
            appends: Mutex::default(),
        });
        let (guards, rx) = watch::channel(Guards::new());
        let supervisor = ReaderSupervisor::new(
            SOURCE,
            source,
            leased_emitter(log.clone(), AppendGate::open(), SOURCE),
            rx,
            Arc::new(Handback(Arc::clone(&events))),
            ready.clone(),
        )
        .with_busy_limit(limit);
        let state = supervisor.state();
        let stop = CancellationToken::new();
        let task = tokio::spawn(supervisor.run(stop.clone()));
        Harness {
            events,
            ready,
            guards,
            log,
            state,
            stop,
            task,
        }
    }

    impl Harness {
        fn events(&self) -> Vec<Event> {
            self.events
                .lock()
                .unwrap()
                .iter()
                .map(|(_, e)| e.clone())
                .collect()
        }

        fn timed(&self) -> Vec<(Instant, Event)> {
            self.events.lock().unwrap().clone()
        }

        /// Leading, and the source set the flag.
        fn streaming(&self) -> bool {
            self.ready.role() == Some(walle_core::health::RoleState::Leader)
                && self.ready.is_ready()
        }

        fn grant(&self, guard: &LeaseGuard) {
            self.guards
                .send_replace(Guards::from([(SOURCE.into(), guard.clone())]));
        }

        async fn until(&self, what: &str, mut f: impl FnMut(&Self) -> bool) {
            for _ in 0..100_000 {
                if f(self) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("never: {what}: {:?}", self.events());
        }

        async fn stop(self) {
            self.stop.cancel();
            self.task.await.unwrap();
        }
    }

    const LONG: Duration = Duration::from_secs(3600);

    #[tokio::test(start_paused = true)]
    async fn standby_is_ready_and_runs_nothing() {
        let h = start(&[]);
        // A guard of another source is not ours.
        let (_other_control, other) = LeaseGuard::issue(
            LeaseName::Reader {
                source: "other".into(),
            },
            3,
            Instant::now() + LONG,
            Arc::new(TokioClock),
        );
        h.guards
            .send_replace(Guards::from([("other".into(), other)]));
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(h.events().is_empty(), "{:?}", h.events());
        assert!(h.ready.is_ready(), "a standby is ready");
        assert_eq!(h.ready.role(), Some(walle_core::health::RoleState::Standby));
        assert_eq!(*h.state.borrow(), ReaderState::Standby);
        assert!(h.log.appends.lock().unwrap().is_empty());
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn leader_fences_with_lease_epoch_before_first_append() {
        let h = start(&[]);
        // The previous leader appended at epoch 5.
        let old = LogEmitter::new(
            h.log.clone(),
            WriterLease {
                writer: format!("reader:{SOURCE}"),
                epoch: 5,
            },
        );
        old.dispatch(vec![walle_testkit::change(SOURCE, 1, 1)])
            .await
            .unwrap();
        h.log.appends.lock().unwrap().clear();

        let (_control, guard) = issue(9, LONG);
        h.grant(&guard);
        h.until("streaming", Harness::streaming).await;
        assert_eq!(h.ready.role(), Some(walle_core::health::RoleState::Leader));
        assert_eq!(*h.state.borrow(), ReaderState::Leading { epoch: 9 });
        let appends = h.log.appends.lock().unwrap().clone();
        let first_change = appends.iter().position(|(_, _, n)| *n > 0).unwrap();
        let mut fences: Vec<_> = appends[..first_change].to_vec();
        fences.sort();
        assert_eq!(
            fences,
            [
                (format!("backfill:{SOURCE}"), 9, 0),
                (format!("reader:{SOURCE}"), 9, 0),
            ],
            "{appends:?}"
        );
        assert!(appends.iter().all(|(_, epoch, _)| *epoch == 9));
        // The old leader's late append is fenced.
        assert!(matches!(
            old.dispatch(vec![walle_testkit::change(SOURCE, 2, 1)])
                .await,
            Err(LogError::Fenced {
                epoch: 5,
                current: 9,
                ..
            })
        ));
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lost_lease_cancels_source_and_does_not_release() {
        let h = start(&[]);
        let (_control, guard) = issue(4, Duration::from_secs(10));
        h.grant(&guard);
        h.until("streaming", Harness::streaming).await;
        // No renewal: the deadline passes.
        h.until("relinquished", |h| {
            h.events().contains(&Event::Relinquished(4))
        })
        .await;
        assert_eq!(
            h.events(),
            [
                Event::Started(4),
                Event::Returned(4),
                Event::Relinquished(4)
            ]
        );
        let returned = h.timed()[1].0;
        assert!(returned - h.timed()[0].0 >= Duration::from_secs(10));
        assert!(h.ready.is_ready(), "back to a ready standby");
        assert_eq!(h.ready.role(), Some(walle_core::health::RoleState::Standby));
        assert_eq!(*h.state.borrow(), ReaderState::Standby);
        // The lost guard still in the map is not run again; a new grant is.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(h.events().len(), 3);
        let (_control, next) = issue(6, LONG);
        h.grant(&next);
        h.until("leading again", |h| h.events().contains(&Event::Started(6)))
            .await;
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn revoke_stops_source_then_releases() {
        let h = start(&[]);
        let (control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("streaming", Harness::streaming).await;
        control.request_revoke();
        h.until("released", |h| h.events().contains(&Event::Released(4)))
            .await;
        // The release comes after the source returned, and is the only handback.
        assert_eq!(
            h.events(),
            [Event::Started(4), Event::Returned(4), Event::Released(4)]
        );
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn stop_stops_source_then_releases() {
        let h = start(&[]);
        let (_control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("streaming", Harness::streaming).await;
        let events = Arc::clone(&h.events);
        h.stop().await;
        let events: Vec<_> = events
            .lock()
            .unwrap()
            .iter()
            .map(|(_, e)| e.clone())
            .collect();
        assert_eq!(
            events,
            [Event::Started(4), Event::Returned(4), Event::Released(4)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn busy_slot_start_is_retried_not_fatal() {
        let h = start(&[Behaviour::Busy, Behaviour::Busy, Behaviour::Busy]);
        let (_control, guard) = issue(4, LONG);
        h.grant(&guard);
        let mut halted = false;
        for _ in 0..1_000 {
            halted |= matches!(*h.state.borrow(), ReaderState::Halted { .. });
            if h.streaming() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(h.streaming(), "{:?}", h.events());
        assert!(!halted, "a busy slot never halts the source");
        let timed = h.timed();
        let starts: Vec<Instant> = timed
            .iter()
            .filter(|(_, e)| *e == Event::Started(4))
            .map(|(t, _)| *t)
            .collect();
        assert_eq!(starts.len(), 4, "{timed:?}");
        let gaps: Vec<Duration> = starts.windows(2).map(|p| p[1] - p[0]).collect();
        for (gap, expected) in gaps
            .iter()
            .zip([BUSY_RETRY, BUSY_RETRY * 2, BUSY_RETRY * 4])
        {
            assert!(
                *gap >= expected && *gap < expected + Duration::from_millis(500),
                "{gaps:?}"
            );
        }
        assert!(
            !h.events()
                .iter()
                .any(|e| matches!(e, Event::Released(_) | Event::Relinquished(_))),
            "the lease is kept"
        );
        h.stop().await;
    }

    /// Fix round 1 backstop: busy starts that persist in one term beyond the limit halt the
    /// source (reported, halt backoff), keeping the lease.
    #[tokio::test(start_paused = true)]
    async fn persistent_busy_starts_escalate_to_halted() {
        let h = start_with(&[Behaviour::Busy; 40], Duration::from_secs(10));
        let (_control, guard) = issue(4, LONG);
        h.grant(&guard);
        let granted = Instant::now();
        h.until("halted", |h| {
            matches!(*h.state.borrow(), ReaderState::Halted { .. })
        })
        .await;
        assert!(granted.elapsed() >= Duration::from_secs(10));
        match &*h.state.borrow() {
            ReaderState::Halted { error, .. } => {
                assert!(error.contains("stayed busy"), "{error}");
            }
            other => panic!("{other:?}"),
        }
        // Starts at 0, 1, 3, 7 s were busy within the limit; the one at 15 s escalated.
        let starts = h
            .events()
            .iter()
            .filter(|e| **e == Event::Started(4))
            .count();
        assert_eq!(starts, 5, "{:?}", h.events());
        assert!(
            !h.events()
                .iter()
                .any(|e| matches!(e, Event::Released(_) | Event::Relinquished(_))),
            "a halted source keeps its lease"
        );
        assert_eq!(
            busy_limit(Some(Duration::from_secs(10))),
            Duration::from_secs(80)
        );
        assert_eq!(busy_limit(None), Duration::from_secs(180));
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn fatal_reader_error_halts_source_with_backoff() {
        let h = start(&[Behaviour::Fatal, Behaviour::Fatal, Behaviour::Fatal]);
        let (_control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("first halt", |h| {
            matches!(*h.state.borrow(), ReaderState::Halted { .. })
        })
        .await;
        assert_eq!(
            *h.state.borrow(),
            ReaderState::Halted {
                epoch: 4,
                error: "boom".into()
            }
        );
        assert!(!h.ready.is_ready(), "a halted leader is not ready");
        h.until("streaming", Harness::streaming).await;
        let timed = h.timed();
        let starts: Vec<Instant> = timed
            .iter()
            .filter(|(_, e)| *e == Event::Started(4))
            .map(|(t, _)| *t)
            .collect();
        assert_eq!(starts.len(), 4, "{timed:?}");
        let gaps: Vec<Duration> = starts.windows(2).map(|p| p[1] - p[0]).collect();
        let expected = [HALT_BACKOFF, HALT_BACKOFF * 2, HALT_BACKOFF * 4];
        for (gap, expected) in gaps.iter().zip(expected) {
            assert!(
                *gap >= expected && *gap < expected + Duration::from_secs(1),
                "{gaps:?}"
            );
        }
        assert!(
            !h.events()
                .iter()
                .any(|e| matches!(e, Event::Released(_) | Event::Relinquished(_))),
            "a halted source keeps its lease"
        );
        // A restarted run that lasts the backoff clears the report.
        tokio::time::sleep(HALT_BACKOFF + Duration::from_secs(1)).await;
        assert_eq!(*h.state.borrow(), ReaderState::Leading { epoch: 4 });
        h.stop().await;
    }

    /// A panic in the source's run halts the source like a fatal error: the supervisor (and the
    /// process) keeps running, keeps the lease, and restarts the source after the backoff.
    #[tokio::test(start_paused = true)]
    async fn panicking_source_halts_with_backoff() {
        let h = start(&[Behaviour::Panic]);
        let (_control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("halted", |h| {
            matches!(*h.state.borrow(), ReaderState::Halted { .. })
        })
        .await;
        match &*h.state.borrow() {
            ReaderState::Halted { epoch: 4, error } => {
                assert!(
                    error.contains("panicked") && error.contains("source exploded"),
                    "{error}"
                );
            }
            other => panic!("{other:?}"),
        }
        h.until("streaming", Harness::streaming).await;
        assert!(
            !h.events()
                .iter()
                .any(|e| matches!(e, Event::Released(_) | Event::Relinquished(_))),
            "a halted source keeps its lease"
        );
        h.stop().await;
    }

    /// A loss while a halted source waits to restart ends the term at once, without a restart.
    #[tokio::test(start_paused = true)]
    async fn loss_during_halt_backoff_relinquishes() {
        let h = start(&[Behaviour::Fatal]);
        let (control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("halted", |h| {
            matches!(*h.state.borrow(), ReaderState::Halted { .. })
        })
        .await;
        control.mark_lost();
        h.until("relinquished", |h| {
            h.events().contains(&Event::Relinquished(4))
        })
        .await;
        assert_eq!(
            h.events(),
            [
                Event::Started(4),
                Event::Returned(4),
                Event::Relinquished(4)
            ]
        );
        assert_eq!(*h.state.borrow(), ReaderState::Standby);
        h.stop().await;
    }

    /// A newer leader's fence (the emitter's append is `Fenced`) ends the term as a loss.
    #[tokio::test(start_paused = true)]
    async fn fenced_by_a_newer_leader_relinquishes() {
        let h = start(&[]);
        // A newer leader already recorded epoch 8.
        LogEmitter::new(
            h.log.clone(),
            WriterLease {
                writer: format!("reader:{SOURCE}"),
                epoch: 8,
            },
        )
        .fence(&[])
        .await
        .unwrap();
        let (_control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("relinquished", |h| {
            h.events().contains(&Event::Relinquished(4))
        })
        .await;
        assert!(!h.events().contains(&Event::Released(4)));
        assert!(!matches!(*h.state.borrow(), ReaderState::Halted { .. }));
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn append_after_guard_deadline_is_lease_lost() {
        let log = Arc::new(MemoryLog::new(1));
        let factory = leased_emitter(log.clone(), AppendGate::open(), SOURCE);
        let (_control, guard) = issue(7, Duration::from_secs(10));
        let emitter = factory(guard);
        assert_eq!(emitter.epoch(), 7);
        emitter
            .dispatch(vec![walle_testkit::change(SOURCE, 1, 1)])
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(emitter.holds_lease(), Some(false));
        let result = emitter
            .dispatch(vec![walle_testkit::change(SOURCE, 2, 1)])
            .await;
        assert!(
            matches!(&result, Err(LogError::LeaseLost { writer, epoch: 7 }) if writer == "reader:src"),
            "{result:?}"
        );
        // Nothing reached the log: the position stays unacknowledged for the next leader.
        let entries = log.read(0, Offset(0), 10).await.unwrap();
        assert_eq!(entries.len(), 1);
    }

    /// A guard the coordinator abandoned is never led; a later fresh one is, and can no longer be
    /// abandoned.
    #[tokio::test(start_paused = true)]
    async fn abandoned_guard_is_never_led() {
        let h = start(&[]);
        let (control, guard) = issue(3, LONG);
        assert!(control.abandon());
        h.grant(&guard);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(h.events().is_empty(), "{:?}", h.events());
        assert_eq!(*h.state.borrow(), ReaderState::Standby);
        let (control, guard) = issue(4, LONG);
        h.grant(&guard);
        h.until("streaming", Harness::streaming).await;
        assert!(!control.abandon(), "a led guard was abandoned");
        h.stop().await;
    }

    /// A store on tokio's (paused) clock, in unix microseconds.
    fn lease_store() -> Arc<walle_testkit::MemoryLeases> {
        let start = Instant::now();
        let base: i64 = 1_800_000_000_000_000;
        Arc::new(walle_testkit::MemoryLeases::with_clock(Arc::new(
            move || base + i64::try_from(start.elapsed().as_micros()).unwrap(),
        )))
    }

    /// A standby whose coordinator is granted the source just as the shared stop fires: it never
    /// leads, and the lease is handed back at once, not renewed until the shutdown timeout.
    #[tokio::test(start_paused = true)]
    async fn standby_granted_the_source_at_stop_hands_it_back() {
        use walle_core::cluster::{
            ClusterSettings, Coordinator, LeaseStore as _, MemberId, ScopeKind, ScopeSpec,
        };
        let events: Events = Arc::default();
        let ready = ReadyFlag::detached();
        let source = Arc::new(FakeSource {
            script: Mutex::default(),
            events: Arc::clone(&events),
            ready: ready.clone(),
            lsn: Mutex::new(0),
        });
        let log = Arc::new(MemoryLog::new(1));
        let gated = Arc::new(walle_testkit::GatedLeases::new(
            lease_store(),
            Duration::from_millis(10),
        ));
        let stop = CancellationToken::new();
        let (handle, coordinator) = Coordinator::spawn(
            gated.clone(),
            MemberId(uuid::Uuid::from_u128(1)),
            ClusterSettings {
                lease_ttl: Duration::from_secs(10),
                renew_interval: Duration::from_secs(2),
                safety_margin: Duration::from_secs(2),
                shutdown_timeout: Duration::from_secs(5),
            },
            vec![ScopeSpec {
                scope: "readers".into(),
                items: vec![SOURCE.into()],
                kind: ScopeKind::Readers,
                digest: String::new(),
            }],
            stop.clone(),
        )
        .unwrap();
        let supervisor = ReaderSupervisor::new(
            SOURCE,
            source,
            leased_emitter(log, AppendGate::open(), SOURCE),
            handle.subscribe("readers"),
            Arc::new(handle.clone()),
            ready,
        );
        let task = tokio::spawn(supervisor.run(stop.clone()));
        for _ in 0..1000 {
            if gated.acquires() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(gated.acquires(), 1, "the acquire is in flight");
        let start = Instant::now();
        stop.cancel();
        gated.open();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("the supervisor returns promptly")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), coordinator)
            .await
            .expect("the coordinator leaves")
            .unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "stopped after {:?}",
            start.elapsed()
        );
        assert!(events.lock().unwrap().is_empty(), "the standby led");
        let view = gated.list().await.unwrap();
        assert!(
            view.leases.iter().all(|l| l.holder.is_none()),
            "{:?}",
            view.leases
        );
    }
}
