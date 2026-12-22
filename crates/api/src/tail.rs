//! The live tail's shared hub (D20): per source, one reader per partition of the source's view of
//! the log (its namespace, plan 12c) per process, while at least one stream of that source is
//! open, fanning out through one bounded broadcast.
//!
//! The first [`TailHub::subscribe`] of a source reads every partition's end in its view and
//! starts a reader task per partition from there, so a stream shows what is appended after it
//! opened, never history. Further subscribers of the source share the same readers: opening
//! another stream adds no log reads. A subscriber that falls more than `buffer` entries behind
//! loses the oldest ones (`RecvError::Lagged`), so a slow client costs at most `buffer` entries
//! of memory and never slows the readers, the other streams or the workers. A source's readers
//! stop 30 s after its last subscriber has gone, and at shutdown. A reader whose next entry retention trimmed
//! (`LogError::Truncated`) jumps to the log start and sends every subscriber a
//! [`TailItem::Gap`] counting the entries it skipped.
//!
//! [`PipelineView`] turns the hub's entries into what a pipeline's sink would receive: other
//! sources' changes are skipped, the schema is resolved through the shared [`SchemaCache`] and
//! the pipeline's [`Transform`] runs exactly as in the worker.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use opentelemetry::metrics::{Meter, MeterProvider as _, UpDownCounter};
use tokio::sync::broadcast;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::log::{LogEntry, LogError, LogStore, Offset};
use walle_core::{Change, Op, SourceId};
use walle_transform::{Outputs, Runner, Transform, Verdict};
use walle_worker::SchemaCache;

/// Most entries read from the log per call; a hub whose `buffer` is smaller reads `buffer`.
pub const READ_BATCH: usize = 500;

/// How long a reader waits for an append before reading again.
pub const WAIT_TIMEOUT: Duration = Duration::from_secs(1);

/// The readers stop this long after the last subscriber has gone.
pub const IDLE_STOP: Duration = Duration::from_secs(30);

/// A failure that skips entries (a schema the registry cannot give, a transform error, a log
/// read error) is logged at most this often per pipeline (or per partition, for the readers).
pub const WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// Longest the first subscriber waits for the log ends; the tail route has no request timeout.
pub const END_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// How often the hub checks whether any subscriber is left.
const IDLE_CHECK: Duration = Duration::from_secs(1);

/// A log entry and the partition it was read from.
#[derive(Debug)]
pub struct TailEntry {
    pub partition: u32,
    pub entry: LogEntry,
}

/// What the hub sends its subscribers (always behind an `Arc`, so the variants' sizes do not
/// matter).
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum TailItem {
    Entry(TailEntry),
    /// Retention trimmed `dropped` entries of `partition` before its reader read them; the
    /// reader went on from the log start.
    Gap {
        partition: u32,
        dropped: u64,
    },
}

impl TailItem {
    /// The entry, or `None` for a gap.
    pub fn entry(&self) -> Option<&TailEntry> {
        match self {
            Self::Entry(entry) => Some(entry),
            Self::Gap { .. } => None,
        }
    }
}

/// Why [`TailHub::subscribe`] failed.
#[derive(Debug, thiserror::Error)]
pub enum TailError {
    #[error("reading the log end: {0}")]
    Log(#[from] LogError),
    #[error("no view of source {0}'s log namespace")]
    NoSuchSource(SourceId),
    #[error("the api is shutting down")]
    ShuttingDown,
    #[error(
        "reading the log end took longer than {}",
        humantime::format_duration(END_READ_TIMEOUT)
    )]
    Timeout,
}

/// One per process; see the module docs.
pub struct TailHub {
    /// Each source's view of the log.
    logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
    schemas: Arc<SchemaCache>,
    buffer: usize,
    shutdown: CancellationToken,
    /// The readers of each source with any.
    running: tokio::sync::Mutex<HashMap<SourceId, Running>>,
    streams: AtomicUsize,
    /// `walle.api.tail.streams`.
    streams_gauge: UpDownCounter<i64>,
    /// When each key's last skip warning was logged.
    warned: Mutex<HashMap<String, Instant>>,
}

/// The readers of one start, which stop together.
struct Running {
    sender: broadcast::Sender<Arc<TailItem>>,
    stop: CancellationToken,
}

impl TailHub {
    /// A hub over each source's view of the log in `logs`, resolving schemas through
    /// `schemas`, whose subscribers may fall `buffer` entries behind (at least 1). Its stream
    /// gauge is a no-op until [`TailHub::with_meter`].
    pub fn new(
        logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
        schemas: Arc<SchemaCache>,
        buffer: usize,
    ) -> Self {
        let noop = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        Self {
            logs,
            schemas,
            buffer: buffer.max(1),
            shutdown: CancellationToken::new(),
            running: tokio::sync::Mutex::new(HashMap::new()),
            streams: AtomicUsize::new(0),
            streams_gauge: streams_gauge(&noop),
            warned: Mutex::default(),
        }
    }

    /// The schema cache the hub resolves changes through, shared with the dry run and export.
    pub fn schemas(&self) -> &SchemaCache {
        &self.schemas
    }

    /// Records `walle.api.tail.streams` on `meter`.
    pub fn with_meter(mut self, meter: &Meter) -> Self {
        self.streams_gauge = streams_gauge(meter);
        self
    }

    /// A receiver of every entry appended to any partition of `source`'s view from now on. The
    /// source's first subscriber (or the first after its readers stopped) reads every
    /// partition's end and starts the readers there; the others share them.
    pub async fn subscribe(
        self: &Arc<Self>,
        source: &SourceId,
    ) -> Result<broadcast::Receiver<Arc<TailItem>>, TailError> {
        if self.shutdown.is_cancelled() {
            return Err(TailError::ShuttingDown);
        }
        let log = self
            .logs
            .get(source)
            .ok_or_else(|| TailError::NoSuchSource(source.clone()))?;
        let mut running = self.running.lock().await;
        if let Some(running) = running.get(source).filter(|r| !r.stop.is_cancelled()) {
            return Ok(running.sender.subscribe());
        }
        // Under the lock, but bounded: a stuck system DB neither holds the other subscribers
        // nor the shutdown.
        let read_ends = async {
            let mut ends = Vec::new();
            for partition in 0..log.partitions() {
                ends.push(log.end(partition).await?);
            }
            Ok::<_, LogError>(ends)
        };
        let ends = tokio::select! {
            () = self.shutdown.cancelled() => return Err(TailError::ShuttingDown),
            ends = tokio::time::timeout(END_READ_TIMEOUT, read_ends) => {
                ends.map_err(|_| TailError::Timeout)??
            }
        };
        let (sender, receiver) = broadcast::channel(self.buffer);
        let stop = self.shutdown.child_token();
        for (partition, from) in (0..).zip(ends) {
            tokio::spawn(read_partition(
                Arc::clone(log),
                partition,
                from,
                READ_BATCH.min(self.buffer),
                sender.clone(),
                stop.clone(),
            ));
        }
        tokio::spawn(stop_when_idle(
            Arc::downgrade(self),
            source.clone(),
            stop.clone(),
        ));
        tracing::debug!(%source, partitions = log.partitions(), "tail readers started");
        running.insert(source.clone(), Running { sender, stop });
        Ok(receiver)
    }

    /// A slot for one more stream, or `None` when `max` are open. The slot is given back when
    /// it drops.
    pub fn open_stream(self: &Arc<Self>, max: usize) -> Option<StreamSlot> {
        let mut open = self.streams.load(Ordering::SeqCst);
        loop {
            if open >= max {
                return None;
            }
            match self.streams.compare_exchange_weak(
                open,
                open + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(now) => open = now,
            }
        }
        self.streams_gauge.add(1, &[]);
        Some(StreamSlot {
            hub: Arc::clone(self),
        })
    }

    /// The streams open now.
    pub fn active_streams(&self) -> usize {
        self.streams.load(Ordering::SeqCst)
    }

    /// The entries the fullest source's broadcast holds now, at most `buffer`.
    pub async fn buffered(&self) -> usize {
        self.running
            .lock()
            .await
            .values()
            .map(|r| r.sender.len())
            .max()
            .unwrap_or(0)
    }

    /// Fires at shutdown: the readers stop, and the streams end.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Whether a skip warning for `key` may be logged now (at most one per
    /// [`WARNING_INTERVAL`]).
    fn should_warn(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        match warned.get(key) {
            Some(last) if now.duration_since(*last) < WARNING_INTERVAL => false,
            _ => {
                warned.insert(key.to_owned(), now);
                true
            }
        }
    }
}

fn streams_gauge(meter: &Meter) -> UpDownCounter<i64> {
    meter
        .i64_up_down_counter("walle.api.tail.streams")
        .with_description("Open live tail streams")
        .build()
}

/// One open stream's place in `max_streams`; given back on drop, so a client that goes away
/// frees it.
pub struct StreamSlot {
    hub: Arc<TailHub>,
}

impl Drop for StreamSlot {
    fn drop(&mut self) {
        self.hub.streams.fetch_sub(1, Ordering::SeqCst);
        self.hub.streams_gauge.add(-1, &[]);
    }
}

/// Reads `partition` from `from` into `sender` until `stop`, `batch` entries at a time.
///
/// `batch` is at most the broadcast's capacity, and the reader yields after sending each batch,
/// so a subscriber that keeps up gets to receive before the next batch could overwrite what it
/// has not read yet.
async fn read_partition(
    log: Arc<dyn LogStore>,
    partition: u32,
    mut from: Offset,
    batch: usize,
    sender: broadcast::Sender<Arc<TailItem>>,
    stop: CancellationToken,
) {
    let mut last_warning: Option<Instant> = None;
    loop {
        let read = tokio::select! {
            () = stop.cancelled() => return,
            read = log.read(partition, from, batch) => read,
        };
        let failed = match read {
            Ok(entries) if !entries.is_empty() => {
                for entry in entries {
                    from = Offset(entry.offset.0 + 1);
                    // No receiver is not an error: the idle check stops the readers.
                    let _ = sender.send(Arc::new(TailItem::Entry(TailEntry { partition, entry })));
                }
                tokio::task::yield_now().await;
                continue;
            }
            Ok(_) => tokio::select! {
                () = stop.cancelled() => return,
                waited = log.wait_for(partition, from, WAIT_TIMEOUT) => waited.err(),
            },
            // Retention trimmed past this reader (it fell behind a trim, or the log start
            // moved under it): go on from the start, and tell the subscribers what was skipped.
            Err(LogError::Truncated { start, .. }) if start > from.0 => {
                let dropped = start - from.0;
                from = Offset(start);
                let _ = sender.send(Arc::new(TailItem::Gap { partition, dropped }));
                continue;
            }
            Err(error) => Some(error),
        };
        let Some(error) = failed else { continue };
        if last_warning.is_none_or(|at| at.elapsed() >= WARNING_INTERVAL) {
            last_warning = Some(Instant::now());
            tracing::warn!(partition, %error, "tail reader cannot read the log; retrying");
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(WAIT_TIMEOUT) => {}
        }
    }
}

/// Stops `source`'s readers of `stop` once no subscriber has been left for [`IDLE_STOP`].
async fn stop_when_idle(hub: Weak<TailHub>, source: SourceId, stop: CancellationToken) {
    let mut idle_since: Option<Instant> = None;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(IDLE_CHECK) => {}
        }
        let Some(hub) = hub.upgrade() else {
            stop.cancel();
            return;
        };
        // Under the lock, so a subscriber cannot join readers that are stopping.
        let mut running = hub.running.lock().await;
        let receivers = running
            .get(&source)
            .map_or(0, |r| r.sender.receiver_count());
        if receivers > 0 {
            idle_since = None;
            continue;
        }
        let since = *idle_since.get_or_insert_with(Instant::now);
        if since.elapsed() >= IDLE_STOP {
            running.remove(&source);
            stop.cancel();
            tracing::debug!(%source, "tail readers stopped: no stream for 30 s");
            return;
        }
    }
}

/// Whether a view of `pipeline` (reading `source` through `transform`), narrowed to `table`
/// (namespace, table) and `op` when set, shows `change`: what the worker skips before resolving
/// the schema (other sources, backfill rows for other pipelines, the table and op selection),
/// then the view's own filters. The transform never changes a change's namespace, table or op,
/// so checking them before it shows the same as checking after, without a clone.
pub(crate) fn shows(
    change: &Change,
    source: &SourceId,
    pipeline: &str,
    transform: &Transform,
    table: Option<&(String, String)>,
    op: Option<Op>,
) -> bool {
    change.source_id == *source
        && change.origin.targets(pipeline)
        && transform.selects(change).is_ok()
        && table.is_none_or(|(ns, t)| change.namespace == *ns && change.table == *t)
        && op.is_none_or(|op| change.op == op)
}

/// What one stream shows of a pipeline: its source's changes, after its transform, narrowed by
/// the stream's `table` and `op`.
pub struct PipelineView {
    hub: Arc<TailHub>,
    pipeline: String,
    source: SourceId,
    transform: Arc<Transform>,
    runner: Runner,
    table: Option<(String, String)>,
    op: Option<Op>,
}

impl PipelineView {
    /// `pipeline` reads `source` through `transform`; only changes of `table` (namespace,
    /// table) and `op` are shown when they are set.
    pub fn new(
        hub: Arc<TailHub>,
        pipeline: &str,
        source: SourceId,
        transform: Arc<Transform>,
        table: Option<(String, String)>,
        op: Option<Op>,
    ) -> Self {
        Self {
            hub,
            pipeline: pipeline.to_owned(),
            source,
            runner: transform.runner(),
            transform,
            table,
            op,
        }
    }

    /// The changes the pipeline's sink would receive for `entry`: one, or every output of a
    /// fan-out in order. `None` when the pipeline does not deliver it or the stream's filters
    /// leave it out. A schema the registry cannot give, or a transform error, skips the entry
    /// (logged at most once a minute per pipeline).
    pub async fn apply(&mut self, entry: &TailEntry) -> Option<Outputs> {
        let change = &entry.entry.change;
        if !shows(
            change,
            &self.source,
            &self.pipeline,
            &self.transform,
            self.table.as_ref(),
            self.op,
        ) {
            return None;
        }
        let mut change = change.clone();
        if let Err(error) = self
            .hub
            .schemas
            .resolve(std::slice::from_mut(&mut change))
            .await
        {
            if self.hub.should_warn(&format!("schema:{}", self.pipeline)) {
                tracing::warn!(
                    pipeline = %self.pipeline,
                    partition = entry.partition,
                    offset = entry.entry.offset.0,
                    %error,
                    "tail skips a change whose schema cannot be resolved"
                );
            }
            return None;
        }
        match self.runner.apply(change) {
            Verdict::Deliver(outputs) => Some(outputs),
            Verdict::Filtered(_) => None,
            Verdict::Failed(error) => {
                if self
                    .hub
                    .should_warn(&format!("transform:{}", self.pipeline))
                {
                    tracing::warn!(
                        pipeline = %self.pipeline,
                        partition = entry.partition,
                        offset = entry.entry.offset.0,
                        %error,
                        "tail skips a change the transform failed on"
                    );
                }
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use async_trait::async_trait;
    use walle_core::log::{
        ConsumerGroup, ConsumerLease, Floor, OffsetRange, OldestRetained, WriterLease,
    };
    use walle_core::schema::{NewSchema, Registered, SchemaError, SchemaRegistry, TableSchema};
    use walle_testkit::{MemoryLog, MemorySchemaRegistry};

    use super::*;

    /// A [`MemoryLog`] that counts reads.
    struct Counting {
        inner: MemoryLog,
        reads: AtomicUsize,
        /// `end` never returns.
        stuck_end: std::sync::atomic::AtomicBool,
        /// `end` says 0, as if read before everything was appended.
        stale_end: std::sync::atomic::AtomicBool,
    }

    impl Counting {
        fn new(partitions: u32) -> Self {
            Self {
                inner: MemoryLog::new(partitions),
                reads: AtomicUsize::new(0),
                stuck_end: std::sync::atomic::AtomicBool::new(false),
                stale_end: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl LogStore for Counting {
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
            if self.stuck_end.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if self.stale_end.load(Ordering::SeqCst) {
                return Ok(Offset(0));
            }
            self.inner.end(partition).await
        }
        async fn wait_for(
            &self,
            partition: u32,
            after: Offset,
            timeout: Duration,
        ) -> Result<bool, LogError> {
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

        async fn floor(
            &self,
            group: &ConsumerGroup,
            partition: u32,
        ) -> Result<Option<Floor>, LogError> {
            self.inner.floor(group, partition).await
        }
    }

    fn hub(log: Arc<dyn LogStore>, buffer: usize) -> Arc<TailHub> {
        let schemas = Arc::new(SchemaCache::new(Arc::new(MemorySchemaRegistry::new())));
        Arc::new(TailHub::new(
            BTreeMap::from([(main(), log)]),
            schemas,
            buffer,
        ))
    }

    fn main() -> SourceId {
        SourceId::from("main")
    }

    /// Appends `count` changes of source `main` to `partition`, from Postgres position `lsn`.
    async fn append(log: &dyn LogStore, partition: u32, lsn: u64, count: u64) {
        let lease = WriterLease {
            writer: format!("test-{partition}"),
            epoch: 1,
        };
        let batch = (0..count)
            .map(|i| walle_testkit::change("main", lsn + i, (lsn + i) as i64))
            .collect();
        log.append(&lease, partition, batch).await.unwrap();
    }

    async fn recv_item(rx: &mut broadcast::Receiver<Arc<TailItem>>) -> Arc<TailItem> {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("an item within 5 s")
            .expect("an item")
    }

    /// The next item, which must be an entry: `(partition, offset)`.
    async fn recv(rx: &mut broadcast::Receiver<Arc<TailItem>>) -> (u32, u64) {
        let item = recv_item(rx).await;
        let entry = item.entry().expect("an entry, not a gap");
        (entry.partition, entry.entry.offset.0)
    }

    #[tokio::test]
    async fn tail_starts_at_end_not_beginning() {
        let log = Arc::new(MemoryLog::new(2));
        append(&*log, 0, 100, 3).await;
        append(&*log, 1, 100, 2).await;
        let hub = hub(log.clone(), 64);
        let mut rx = hub.subscribe(&main()).await.unwrap();
        append(&*log, 1, 200, 1).await;
        append(&*log, 0, 200, 1).await;
        let mut got: Vec<(u32, u64)> = Vec::new();
        for _ in 0..2 {
            got.push(recv(&mut rx).await);
        }
        got.sort();
        assert_eq!(got, [(0, 3), (1, 2)]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.is_empty(), "nothing older was sent");
    }

    /// A source's stream reads its own view of the log (plan 12c): another source's appends,
    /// in its own namespace, never reach it, and a source with no view is refused.
    #[tokio::test]
    async fn each_source_tails_its_own_namespace() {
        use walle_core::log::LogNamespaces as _;
        let log = MemoryLog::new(1);
        let other = SourceId::from("other");
        let views = BTreeMap::from([
            (main(), log.open(&main()).await.unwrap()),
            (other.clone(), log.open(&other).await.unwrap()),
        ]);
        let schemas = Arc::new(SchemaCache::new(Arc::new(MemorySchemaRegistry::new())));
        let hub = Arc::new(TailHub::new(views.clone(), schemas, 64));
        let mut rx = hub.subscribe(&main()).await.unwrap();
        append(&*views[&other], 0, 100, 3).await;
        // Past the other append's positions: this helper's writer is one name for both.
        append(&*views[&main()], 0, 200, 1).await;
        let item = recv_item(&mut rx).await;
        let entry = item.entry().expect("an entry");
        assert_eq!(entry.entry.offset.0, 0, "main's first entry");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.is_empty(), "other's entries never reach main's stream");
        assert!(matches!(
            hub.subscribe(&SourceId::from("nope")).await,
            Err(TailError::NoSuchSource(_))
        ));
    }

    /// The log reads made in 10 s (paused clock) by a hub with `subscribers` subscribers that
    /// each receive the same 5 appended entries.
    async fn reads_with(subscribers: usize) -> usize {
        let log = Arc::new(Counting::new(2));
        let hub = hub(log.clone(), 64);
        let mut receivers = Vec::new();
        for _ in 0..subscribers {
            receivers.push(hub.subscribe(&main()).await.unwrap());
        }
        append(&*log, 0, 100, 5).await;
        for rx in &mut receivers {
            for offset in 0..5 {
                assert_eq!(recv(rx).await.1, offset);
            }
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
        log.reads()
    }

    #[tokio::test(start_paused = true)]
    async fn two_subscribers_share_one_reader() {
        let one = reads_with(1).await;
        let two = reads_with(2).await;
        assert!(one > 0);
        assert_eq!(one, two, "a second subscriber adds no reads");
    }

    #[tokio::test(start_paused = true)]
    async fn reader_stops_after_last_unsubscribe() {
        let log = Arc::new(Counting::new(1));
        let hub = hub(log.clone(), 64);
        drop(hub.subscribe(&main()).await.unwrap());

        // Still reading 25 s after the last subscriber left.
        tokio::time::sleep(Duration::from_secs(20)).await;
        let at_20 = log.reads();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(log.reads() > at_20, "reading at 25 s");

        // Stopped by 32 s, and no read since.
        tokio::time::sleep(Duration::from_secs(7)).await;
        let at_32 = log.reads();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(log.reads(), at_32, "no read after the stop");

        // A new subscriber starts the readers again, at the end as it is then.
        append(&*log, 0, 100, 3).await;
        let mut rx = hub.subscribe(&main()).await.unwrap();
        append(&*log, 0, 200, 1).await;
        assert_eq!(recv(&mut rx).await.1, 3);
        assert!(log.reads() > at_32);
    }

    #[tokio::test(start_paused = true)]
    async fn subscriber_within_30_s_keeps_the_readers() {
        let log = Arc::new(Counting::new(1));
        let hub = hub(log.clone(), 64);
        drop(hub.subscribe(&main()).await.unwrap());
        tokio::time::sleep(Duration::from_secs(20)).await;
        let mut rx = hub.subscribe(&main()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(40)).await;
        let at_60 = log.reads();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(log.reads() > at_60, "still reading at 65 s");
        append(&*log, 0, 100, 1).await;
        assert_eq!(recv(&mut rx).await.1, 0);
    }

    /// Review Focus 4: a subscriber that never receives holds the hub to `buffer` entries and
    /// learns how many it lost.
    #[tokio::test]
    async fn slow_client_gets_lagged_event_bounded_memory() {
        let log = Arc::new(MemoryLog::new(1));
        let hub = hub(log.clone(), 16);
        let mut rx = hub.subscribe(&main()).await.unwrap();
        let mut most = 0;
        for chunk in 0..100 {
            append(&*log, 0, 1_000 + chunk * 100, 100).await;
            most = most.max(hub.buffered().await);
        }
        // Wait until the reader has sent all 10,000.
        let deadline = Instant::now() + Duration::from_secs(10);
        while rx.len() < 10_000 {
            most = most.max(hub.buffered().await);
            assert!(Instant::now() < deadline, "sent {} of 10000", rx.len());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(most <= 16, "the broadcast held {most} entries");
        assert_eq!(hub.buffered().await, 16);
        match rx.recv().await {
            Err(broadcast::error::RecvError::Lagged(n)) => assert_eq!(n, 10_000 - 16),
            other => panic!("expected Lagged, got {other:?}"),
        }
        // Then the newest 16, in order.
        for offset in 10_000 - 16..10_000 {
            assert_eq!(recv(&mut rx).await.1, offset);
        }
    }

    /// A buffer smaller than [`READ_BATCH`]: the readers send at most `buffer` entries before
    /// yielding, so a subscriber that keeps up loses nothing.
    #[tokio::test]
    async fn small_buffer_does_not_lag_a_client_that_keeps_up() {
        let log = Arc::new(MemoryLog::new(1));
        let hub = hub(log.clone(), 4);
        let mut rx = hub.subscribe(&main()).await.unwrap();
        let receiver = tokio::spawn(async move {
            let mut offsets = Vec::new();
            while offsets.len() < 40 {
                match rx.recv().await {
                    Ok(item) => offsets.push(item.entry().expect("an entry").entry.offset.0),
                    Err(error) => panic!("after {} entries: {error}", offsets.len()),
                }
            }
            offsets
        });
        append(&*log, 0, 100, 40).await;
        let offsets = tokio::time::timeout(Duration::from_secs(5), receiver)
            .await
            .expect("40 entries within 5 s")
            .unwrap();
        assert_eq!(offsets, (0..40).collect::<Vec<_>>());
    }

    /// A reader whose next entry was trimmed jumps to the log start and tells its subscribers
    /// how many entries it skipped, instead of retrying the trimmed offset forever.
    #[tokio::test]
    async fn trimmed_reader_jumps_to_the_log_start_with_a_gap() {
        use walle_core::retention::LogRetention as _;

        let log = Arc::new(Counting::new(1));
        append(&log.inner, 0, 100, 10).await;
        let group = ConsumerGroup("g".into());
        let lease = ConsumerLease {
            member: "m".into(),
            epoch: 1,
        };
        log.inner.join(&group, &lease, 0).await.unwrap();
        log.inner
            .commit(&group, &lease, 0, Offset(10))
            .await
            .unwrap();
        let trimmed = log
            .inner
            .trim(
                log.inner.default_physical(0).await,
                Duration::ZERO,
                u32::MAX,
                None,
            )
            .await
            .unwrap();
        assert_eq!(trimmed.map(|t| t.start), Some(Offset(10)));
        // The reader starts at 0, below the log start.
        log.stale_end.store(true, Ordering::SeqCst);
        let hub = hub(log.clone(), 64);
        let mut rx = hub.subscribe(&main()).await.unwrap();
        match &*recv_item(&mut rx).await {
            TailItem::Gap { partition, dropped } => assert_eq!((*partition, *dropped), (0, 10)),
            other => panic!("expected a gap, got {other:?}"),
        }
        append(&log.inner, 0, 200, 2).await;
        assert_eq!(recv(&mut rx).await, (0, 10));
        assert_eq!(recv(&mut rx).await, (0, 11));
    }

    #[tokio::test]
    async fn stream_slots_are_given_back_on_drop() {
        let hub = hub(Arc::new(MemoryLog::new(1)), 16);
        let first = hub.open_stream(2).unwrap();
        let second = hub.open_stream(2).unwrap();
        assert!(hub.open_stream(2).is_none());
        assert_eq!(hub.active_streams(), 2);
        drop(first);
        assert_eq!(hub.active_streams(), 1);
        let third = hub.open_stream(2).unwrap();
        drop((second, third));
        assert_eq!(hub.active_streams(), 0);
    }

    #[tokio::test]
    async fn shutdown_stops_the_readers_and_refuses_subscribers() {
        let log = Arc::new(Counting::new(1));
        let hub = hub(log.clone(), 16);
        let _rx = hub.subscribe(&main()).await.unwrap();
        hub.shutdown_token().cancel();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let reads = log.reads();
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(log.reads(), reads, "no read after shutdown");
        assert!(matches!(
            hub.subscribe(&main()).await,
            Err(TailError::ShuttingDown)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn stuck_log_end_times_out_or_yields_to_shutdown() {
        let log = Arc::new(Counting::new(1));
        log.stuck_end.store(true, Ordering::SeqCst);
        let hub = hub(log.clone(), 16);
        let started = Instant::now();
        assert!(matches!(
            hub.subscribe(&main()).await,
            Err(TailError::Timeout)
        ));
        assert_eq!(started.elapsed(), END_READ_TIMEOUT);

        let waiting = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move { hub.subscribe(&main()).await.map(drop) }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        hub.shutdown_token().cancel();
        assert!(matches!(
            waiting.await.unwrap(),
            Err(TailError::ShuttingDown)
        ));
        assert_eq!(started.elapsed(), END_READ_TIMEOUT + Duration::from_secs(1));
    }

    /// Fails every lookup of table `broken`, and delegates the rest.
    struct Broken(MemorySchemaRegistry);

    #[async_trait]
    impl SchemaRegistry for Broken {
        async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError> {
            self.0.register(schema).await
        }
        async fn get(
            &self,
            source: &SourceId,
            namespace: &str,
            table: &str,
            version: u32,
        ) -> Result<Option<Arc<TableSchema>>, SchemaError> {
            if table == "broken" {
                return Err(SchemaError::Backend("registry down".into()));
            }
            self.0.get(source, namespace, table, version).await
        }
        async fn history(&self, source: &SourceId) -> Result<Vec<TableSchema>, SchemaError> {
            self.0.history(source).await
        }
        async fn forget(
            &self,
            source: &SourceId,
            namespace: &str,
            table: &str,
        ) -> Result<u64, SchemaError> {
            self.0.forget(source, namespace, table).await
        }
    }

    fn entry(offset: u64, change: Change) -> TailEntry {
        TailEntry {
            partition: 0,
            entry: LogEntry {
                offset: Offset(offset),
                change,
            },
        }
    }

    #[tokio::test]
    async fn schema_failure_skips_the_entry_not_the_stream() {
        let schemas = Arc::new(SchemaCache::new(Arc::new(Broken(
            MemorySchemaRegistry::new(),
        ))));
        let hub = Arc::new(TailHub::new(
            BTreeMap::from([(main(), Arc::new(MemoryLog::new(1)) as Arc<dyn LogStore>)]),
            schemas,
            16,
        ));
        let mut view = PipelineView::new(
            hub,
            "orders",
            SourceId::from("main"),
            Arc::new(Transform::identity()),
            None,
            None,
        );
        let mut broken = walle_testkit::change("main", 1, 1);
        broken.table = "broken".into();
        assert!(view.apply(&entry(0, broken.clone())).await.is_none());
        assert!(view.apply(&entry(1, broken)).await.is_none());
        let fine = view
            .apply(&entry(2, walle_testkit::change("main", 2, 2)))
            .await
            .expect("the next change is shown");
        let [fine] = fine.as_slice() else {
            panic!("one output: {fine:?}")
        };
        assert_eq!(fine.table, "t");
        assert!(fine.schema.is_some(), "resolved");
    }

    #[tokio::test]
    async fn view_skips_other_sources_and_other_pipelines_backfills() {
        let hub = hub(Arc::new(MemoryLog::new(1)), 16);
        let mut view = PipelineView::new(
            hub,
            "orders",
            SourceId::from("main"),
            Arc::new(Transform::identity()),
            None,
            Some(Op::Insert),
        );
        let other = walle_testkit::change("other", 1, 1);
        assert!(view.apply(&entry(0, other)).await.is_none());
        let mut backfill = walle_testkit::change("main", 2, 2);
        backfill.origin = walle_core::Origin::Backfill {
            backfill_id: "bf".into(),
            pipelines: Some(vec!["audit".into()]),
        };
        assert!(view.apply(&entry(1, backfill)).await.is_none());
        let mut delete = walle_testkit::change("main", 3, 3);
        delete.op = Op::Delete;
        assert!(view.apply(&entry(2, delete)).await.is_none(), "op filter");
        let mine = walle_testkit::change("main", 4, 4);
        assert!(view.apply(&entry(3, mine)).await.is_some());
    }
}
