//! The manager against a scripted fake source, a fake emitter and `MemoryBackfills`, on tokio's
//! paused clock.

use std::collections::{HashMap, VecDeque};
use std::sync::OnceLock;

use etl::schema::{ColumnSchema, TableId, TableName, Type};
use futures::channel::oneshot;
use walle_core::backfill::{NewBackfill, StartPlan, ThrottleView};
use walle_core::emit::{EmitFuture, Emitter};
use walle_core::log::{LogError, WriterLease};
use walle_core::{Txn, Value};
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::{MemoryBackfills, MemorySchemaRegistry};

use super::*;
use crate::backfill::reconcile::StreamBatch;
use crate::backfill::throttle::{SignalRequest, SourceSignals};

const SOURCE: &str = "src";

/// What a scripted read does instead of the default (snapshot `10:20:`, the next rows).
#[derive(Debug, Clone)]
enum Script {
    /// Read the rows with this snapshot.
    Snapshot(&'static str),
    SchemaMismatch,
    /// The key resolves to another one than the backfill recorded.
    KeyChanged,
    Source,
    /// A row's text does not parse (the chunk reader's decode error).
    Decode,
    /// The server fails the chunk query with this SQLSTATE (e.g. `57014`, a statement timeout).
    Database(&'static str),
    /// Before returning, the stream dispatches an update of `key` by raw xid `xid` (committing
    /// at LSN 1), recorded in the chunk's open window.
    StreamWrite {
        key: i64,
        xid: u32,
    },
    /// Like `StreamWrite`, with a partial update (an unchanged TOAST column omitted), dispatched
    /// through the harness's emitter so it shows in the dispatch log as writer `reader`.
    StreamPartial {
        key: i64,
        xid: u32,
    },
    /// Delete the row with this key from the table before the read.
    Remove(i64),
}

/// What one read asked for: the keyset bound, or the keys of a follow-up chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Scope {
    After(Option<i64>),
    Keys(Vec<i64>),
}

/// The fake source database.
struct World {
    /// The table's keys, ascending; each row is `(key, key * 10)`.
    keys: Vec<i64>,
    /// The activation snapshot (its xmax is the history floor).
    floor: &'static str,
    slot: Option<u64>,
    probe: Result<Option<u64>, &'static str>,
    script: VecDeque<Script>,
    /// `(after, when)` per keyset read started.
    reads: Vec<(Option<i64>, Instant)>,
    /// `(scope, filter)` per read started, keyset or follow-up.
    scopes: Vec<(Scope, Option<String>)>,
    /// The filter the harness creates the backfill with.
    backfill_filter: Option<&'static str>,
    /// The insert LSN of read n (0-based) is `lsn_step * (n + 1)`.
    lsn_step: u64,
    /// The harness publishes the (empty) seeded schemas before the manager starts.
    seeded: bool,
    /// The key columns the harness creates the backfill with (declared).
    backfill_key: Option<Vec<String>>,
    /// The key the table resolves to, at the probe and at every chunk.
    table_key: (KeySource, Vec<String>),
    /// The `declared` key each probe was given.
    probed: Vec<Option<Vec<String>>>,
    /// `(declared, expected, expected_columns)` per read.
    key_requests: Vec<KeyAsked>,
    /// The bytes the fake reports per row read.
    row_bytes: u64,
    /// The `limit` of each read started, keyset or follow-up.
    limits: Vec<u32>,
    /// The ranges the probe plans; one open range by default.
    plan: Vec<RangeSpec>,
    /// What each probe was asked to plan.
    range_requests: Vec<RangeRequest>,
    /// The range of each read started (`None` for none given), keyset or follow-up.
    read_ranges: Vec<Option<RangeSpec>>,
    /// The parallelism the harness creates the backfill with.
    backfill_parallelism: Option<u32>,
    /// Scripts of the reads of one range (by range number), taken before `script`.
    range_script: HashMap<u32, VecDeque<Script>>,
    /// How long each read takes.
    read_delay: Duration,
    /// Reads running now, and the most that ever ran at once.
    reading: usize,
    most_reading: usize,
    /// Source connections open now, and the most that were ever open at once.
    connections: usize,
    most_connections: usize,
    /// The backend pid of the next connection opened.
    next_pid: i32,
    /// What the throttle's signal query returns (its `ddl_waiting_on` aside).
    signals: SourceSignals,
    /// The next this many signal queries report a session waiting on every chunk read asked
    /// about.
    ddl_waits: u32,
    /// Every signal query: the chunk pids it asked about.
    signal_requests: Vec<Vec<i32>>,
    /// Every signal query: whether it read the load signals.
    signal_loads: Vec<bool>,
    /// How long each signal query takes.
    signal_delay: Duration,
    /// When each read started (before its `read_delay`), cancelled ones included.
    read_starts: Vec<Instant>,
}

/// What one read asked of its key.
type KeyAsked = (Option<Vec<String>>, Option<KeySource>, Option<Vec<String>>);

impl Default for World {
    fn default() -> Self {
        Self {
            keys: Vec::new(),
            floor: "1:10:",
            slot: Some(u64::MAX),
            probe: Ok(Some(42)),
            script: VecDeque::new(),
            reads: Vec::new(),
            scopes: Vec::new(),
            backfill_filter: None,
            lsn_step: 1,
            seeded: true,
            backfill_key: None,
            table_key: (KeySource::PrimaryKey, vec!["id".to_owned()]),
            probed: Vec::new(),
            key_requests: Vec::new(),
            row_bytes: 16,
            limits: Vec::new(),
            plan: crate::backfill::ranges::single_range(),
            range_requests: Vec::new(),
            read_ranges: Vec::new(),
            backfill_parallelism: None,
            range_script: HashMap::new(),
            read_delay: Duration::ZERO,
            reading: 0,
            most_reading: 0,
            connections: 0,
            most_connections: 0,
            next_pid: 100,
            signals: SourceSignals {
                slot_lag: Some(0),
                active_backends: Some(0),
                lock_waiters: Some(0),
                longest_query: Some(Duration::ZERO),
                ..SourceSignals::default()
            },
            ddl_waits: 0,
            signal_requests: Vec::new(),
            signal_loads: Vec::new(),
            signal_delay: Duration::ZERO,
            read_starts: Vec::new(),
        }
    }
}

/// Counts an open fake connection until dropped.
struct Live(Arc<Mutex<World>>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.lock().unwrap().connections -= 1;
    }
}

#[derive(Clone, Default)]
struct Fake {
    world: Arc<Mutex<World>>,
    reconciler: Arc<OnceLock<Arc<Reconciler>>>,
    emits: Arc<OnceLock<Arc<Emits>>>,
    /// Set on a connection (not on the database): counts it open until dropped.
    _live: Option<Arc<Live>>,
    /// A connection's backend pid.
    pid: Option<i32>,
}

impl Fake {
    fn world(&self) -> std::sync::MutexGuard<'_, World> {
        self.world.lock().unwrap()
    }

    fn reads(&self) -> Vec<(Option<i64>, Instant)> {
        self.world().reads.clone()
    }

    /// The declared key of each probe, and what each read asked of its key.
    fn key_log(&self) -> (Vec<Option<Vec<String>>>, Vec<KeyAsked>) {
        let world = self.world();
        (world.probed.clone(), world.key_requests.clone())
    }

    fn scopes(&self) -> Vec<Scope> {
        self.world().scopes.iter().map(|(s, _)| s.clone()).collect()
    }

    /// `(range, after)` per keyset read started.
    fn range_reads(&self) -> Vec<(u32, Option<i64>)> {
        let world = self.world();
        world
            .scopes
            .iter()
            .zip(&world.read_ranges)
            .filter_map(|((scope, _), range)| match scope {
                Scope::After(after) => Some((range.as_ref().map_or(0, |r| r.no), *after)),
                Scope::Keys(_) => None,
            })
            .collect()
    }
}

#[async_trait]
impl SourceDb for Fake {
    async fn connect(&self) -> Result<Box<dyn SourceConn>, ChunkError> {
        let pid = {
            let mut world = self.world();
            world.connections += 1;
            world.most_connections = world.most_connections.max(world.connections);
            world.next_pid += 1;
            world.next_pid
        };
        Ok(Box::new(Fake {
            _live: Some(Arc::new(Live(Arc::clone(&self.world)))),
            pid: Some(pid),
            ..self.clone()
        }))
    }
}

fn schema() -> ReplicatedTableSchema {
    ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "t".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("v".to_owned(), Type::INT8, -1, 2, true),
        ],
    )))
}

fn stream_change(key: i64, xid: u32) -> Change {
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from(SOURCE),
        namespace: "public".into(),
        table: "t".into(),
        op: Op::Update,
        key: Row(vec![Value::Int(key)]),
        before: None,
        after: None,
        changed_cols: None,
        schema_version: 1,
        position: Position::postgres(1, 0),
        txn: Some(Txn {
            id: u64::from(xid),
            commit_ts: 0,
            seq: 0,
            last: true,
        }),
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
    }
}

#[async_trait]
impl SourceConn for Fake {
    async fn snapshot(&mut self) -> Result<PgSnapshot, ChunkError> {
        Ok(PgSnapshot::parse(self.world().floor).unwrap())
    }

    async fn probe(
        &mut self,
        _namespace: &str,
        _table: &str,
        _publication: &str,
        declared: Option<&[String]>,
        ranges: RangeRequest,
    ) -> Result<Probed, ChunkError> {
        let mut world = self.world();
        world.probed.push(declared.map(<[String]>::to_vec));
        world.range_requests.push(ranges);
        match world.probe {
            Ok(estimate) => Ok(Probed {
                estimate,
                key_source: world.table_key.0,
                key_columns: world.table_key.1.clone(),
                ranges: world.plan.clone(),
            }),
            Err("not_published") => Err(ChunkError::NotPublished),
            Err("schema_mismatch") => Err(ChunkError::SchemaMismatch(
                "column v: catalog type int8, source type text".into(),
            )),
            Err(_) => Err(ChunkError::NoKey(
                "table public.t has no primary key or replica identity index".into(),
            )),
        }
    }

    async fn read_chunk(
        &mut self,
        req: ChunkRequest<'_>,
        stream: Option<ReplicatedTableSchema>,
        seeded: Option<Arc<TableSchema>>,
    ) -> Result<ChunkRead, ChunkError> {
        /// Counts a read as running until it returns or is dropped (cancelled).
        struct Reading(Arc<Mutex<World>>);
        impl Drop for Reading {
            fn drop(&mut self) {
                self.0.lock().unwrap().reading -= 1;
            }
        }
        let delay = {
            let mut world = self.world();
            world.reading += 1;
            world.most_reading = world.most_reading.max(world.reading);
            world.read_starts.push(Instant::now());
            world.read_delay
        };
        let _reading = Reading(Arc::clone(&self.world));
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.read_now(req, stream, seeded)
    }

    async fn confirmed_flush(&mut self, _slot: &str) -> Result<Option<u64>, ChunkError> {
        Ok(self.world().slot)
    }

    fn backend_pid(&self) -> Option<i32> {
        self.pid
    }

    async fn signals(&mut self, req: SignalRequest<'_>) -> Result<SourceSignals, ChunkError> {
        let delay = {
            let mut world = self.world();
            world.signal_requests.push(req.chunk_pids.to_vec());
            world.signal_loads.push(req.load);
            world.signal_delay
        };
        // The sessions waiting are seen when the query runs, on the reads it was asked about.
        let ddl = {
            let mut world = self.world();
            if world.ddl_waits > 0 && !req.chunk_pids.is_empty() {
                world.ddl_waits -= 1;
                req.chunk_pids.to_vec()
            } else {
                Vec::new()
            }
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let world = self.world();
        let mut signals = if req.load {
            world.signals.clone()
        } else {
            SourceSignals::default()
        };
        signals.ddl_waiting_on = ddl;
        Ok(signals)
    }
}

impl Fake {
    fn read_now(
        &mut self,
        req: ChunkRequest<'_>,
        _stream: Option<ReplicatedTableSchema>,
        _seeded: Option<Arc<TableSchema>>,
    ) -> Result<ChunkRead, ChunkError> {
        let parse = |k: &[Option<String>]| k[0].as_deref().unwrap().parse::<i64>().unwrap();
        let scope = match req.scope {
            ChunkScope::After(after) => Scope::After(after.map(parse)),
            ChunkScope::Keys(keys) => Scope::Keys(keys.iter().map(|k| parse(k)).collect()),
        };
        let table_key = self.world().table_key.clone();
        let (script, keys, insert_lsn, row_bytes) = {
            let mut world = self.world();
            let ranged = req
                .range
                .and_then(|r| world.range_script.get_mut(&r.no))
                .and_then(VecDeque::pop_front);
            let mut script = match ranged {
                Some(script) => Some(script),
                None => world.script.pop_front(),
            };
            if let Some(Script::Remove(gone)) = script {
                world.keys.retain(|&k| k != gone);
                script = None;
            }
            if let Scope::After(after) = scope {
                world.reads.push((after, Instant::now()));
            }
            world.limits.push(req.limit);
            world.read_ranges.push(req.range.cloned());
            // A keyset read stays in its range; a point read names its keys.
            let bound = |b: &Option<String>| b.as_deref().map(|t| t.parse::<i64>().unwrap());
            let (lo, hi) = match (&scope, req.range) {
                (Scope::After(_), Some(r)) => (bound(&r.lo), bound(&r.hi)),
                _ => (None, None),
            };
            world
                .scopes
                .push((scope.clone(), req.filter.map(str::to_owned)));
            world.key_requests.push((
                req.key.declared.map(<[String]>::to_vec),
                req.key.expected,
                req.key.expected_columns.map(<[String]>::to_vec),
            ));
            let n = world.scopes.len() as u64;
            let keys: Vec<i64> = match &scope {
                Scope::After(after) => world
                    .keys
                    .iter()
                    .copied()
                    .filter(|&k| after.is_none_or(|a| k > a))
                    .filter(|&k| lo.is_none_or(|lo| k >= lo) && hi.is_none_or(|hi| k < hi))
                    .take(req.limit as usize)
                    .collect(),
                Scope::Keys(asked) => world
                    .keys
                    .iter()
                    .copied()
                    .filter(|k| asked.contains(k))
                    .collect(),
            };
            (script, keys, world.lsn_step * n, world.row_bytes)
        };
        let mut snapshot = "10:20:";
        match script {
            None => {}
            Some(Script::Snapshot(s)) => snapshot = s,
            Some(Script::SchemaMismatch) => {
                return Err(ChunkError::SchemaMismatch("columns differ".into()));
            }
            Some(Script::KeyChanged) => {
                return Err(ChunkError::KeyChanged("the index was dropped".into()));
            }
            Some(Script::Source) => return Err(ChunkError::Source(sqlx::Error::PoolClosed)),
            Some(Script::Database(code)) => {
                return Err(ChunkError::Source(sqlx::Error::Database(Box::new(
                    DbError(code),
                ))));
            }
            Some(Script::Decode) => {
                return Err(ChunkError::Source(sqlx::Error::Decode(
                    "column v: bad text".into(),
                )));
            }
            Some(Script::Remove(_)) => unreachable!("applied above"),
            Some(Script::StreamPartial { key, xid }) => {
                let reconciler = self.reconciler.get().unwrap();
                let emits = Arc::clone(self.emits.get().unwrap());
                let mut change = stream_change(key, xid);
                change.changed_cols = Some(vec![0]);
                drop(reconciler.dispatch_stream(
                    StreamBatch {
                        changes: vec![change],
                        commit_end_lsn: Some(1),
                        moved_keys: Vec::new(),
                    },
                    move |batch| emits.dispatch(batch),
                ));
            }
            Some(Script::StreamWrite { key, xid }) => {
                let reconciler = self.reconciler.get().unwrap();
                drop(reconciler.dispatch_stream(
                    StreamBatch {
                        changes: vec![stream_change(key, xid)],
                        commit_end_lsn: Some(1),
                        moved_keys: Vec::new(),
                    },
                    |_| futures::future::ok(()).boxed(),
                ));
            }
        }
        Ok(ChunkRead {
            snapshot: PgSnapshot::parse(snapshot).unwrap(),
            insert_lsn,
            schema: schema(),
            last: matches!(scope, Scope::After(_)) && keys.len() < req.limit as usize,
            rows: keys
                .iter()
                .map(|&k| vec![Cell::I64(k), Cell::I64(k * 10)])
                .collect(),
            keys_text: keys.iter().map(|k| vec![Some(k.to_string())]).collect(),
            key_source: table_key.0,
            key_columns: table_key.1,
            bytes: keys.len() as u64 * row_bytes,
        })
    }
}

/// A server error with a SQLSTATE, like the one Postgres sends for a statement timeout.
#[derive(Debug)]
struct DbError(&'static str);

impl std::fmt::Display for DbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Like Postgres's error: the message.
        f.write_str(sqlx::error::DatabaseError::message(self))
    }
}

impl std::error::Error for DbError {}

impl sqlx::error::DatabaseError for DbError {
    fn message(&self) -> &str {
        "canceling statement due to statement timeout"
    }

    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(self.0.into())
    }

    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

/// How the next chunk emit resolves.
enum Plan {
    Ok,
    Hold(oneshot::Receiver<()>),
    Fail,
}

/// `(writer, positions, keys)` of one `dispatch_as`.
type Dispatch = (String, Vec<Position>, Vec<i64>);

/// Records every dispatch, stream (writer `reader`) and chunk, in dispatch order; resolves each
/// chunk emit as planned (immediately `Ok` by default). Like the log emitter, a failed emit
/// poisons it: every later dispatch fails until `reset`.
#[derive(Default)]
struct Emits {
    log: Mutex<Vec<Dispatch>>,
    plan: Mutex<VecDeque<Plan>>,
    poisoned: Arc<std::sync::atomic::AtomicBool>,
    resets: std::sync::atomic::AtomicUsize,
    /// The reader's lease is gone (distributed mode): `holds_lease` is false.
    lost: Arc<std::sync::atomic::AtomicBool>,
    /// No lease at all (single mode): `holds_lease` is `None`.
    single: std::sync::atomic::AtomicBool,
    /// Holds the emit of the chunk with this key until the sender fires (or is dropped).
    hold_key: Mutex<HashMap<i64, oneshot::Receiver<()>>>,
}

fn poisoned() -> LogError {
    LogError::Poisoned {
        writer: "backfill:src".into(),
    }
}

impl Emits {
    fn dispatches(&self) -> Vec<Dispatch> {
        self.log.lock().unwrap().clone()
    }

    fn plan(&self, plan: Plan) {
        self.plan.lock().unwrap().push_back(plan);
    }

    /// Holds the emit of the chunk holding `key`; returns its release.
    fn hold(&self, key: i64) -> oneshot::Sender<()> {
        let (tx, rx) = oneshot::channel();
        self.hold_key.lock().unwrap().insert(key, rx);
        tx
    }
}

impl Emitter for Emits {
    fn dispatch(&self, batch: Vec<Change>) -> EmitFuture {
        self.record("reader", &batch);
        if self.poisoned.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(poisoned()) });
        }
        Box::pin(async { Ok(()) })
    }

    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture {
        self.record(writer, &batch);
        if self.poisoned.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(poisoned()) });
        }
        let held = {
            let mut holds = self.hold_key.lock().unwrap();
            batch.iter().find_map(|c| match c.key.0[0] {
                Value::Int(k) => holds.remove(&k),
                _ => None,
            })
        };
        if let Some(rx) = held {
            return Box::pin(async move {
                let _ = rx.await;
                Ok(())
            });
        }
        match self.plan.lock().unwrap().pop_front() {
            None | Some(Plan::Ok) => Box::pin(async { Ok(()) }),
            Some(Plan::Hold(rx)) => Box::pin(async move {
                let _ = rx.await;
                Ok(())
            }),
            Some(Plan::Fail) => {
                let poisoned_flag = Arc::clone(&self.poisoned);
                Box::pin(async move {
                    poisoned_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    Err(poisoned())
                })
            }
        }
    }

    fn epoch(&self) -> u64 {
        7
    }

    fn fence(&self, _writers: &[&str]) -> EmitFuture {
        Box::pin(async { Ok(()) })
    }

    fn reset(&self) {
        self.resets
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.poisoned
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    fn holds_lease(&self) -> Option<bool> {
        if self.single.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        Some(!self.lost.load(std::sync::atomic::Ordering::SeqCst))
    }
}

impl Emits {
    fn record(&self, writer: &str, batch: &[Change]) {
        self.log.lock().unwrap().push((
            writer.to_owned(),
            batch.iter().map(|c| c.position.clone()).collect(),
            batch
                .iter()
                .map(|c| match c.key.0[0] {
                    Value::Int(k) => k,
                    ref other => panic!("key {other:?}"),
                })
                .collect(),
        ));
    }

    /// The chunk dispatches only.
    fn chunks(&self) -> Vec<Dispatch> {
        self.dispatches()
            .into_iter()
            .filter(|(w, _, _)| w.starts_with("backfill:"))
            .collect()
    }
}

/// A fenced store write other than `fail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Write {
    Start,
    ChunkDone,
    RecordKey,
    NoteError,
    Throttle,
}

/// `MemoryBackfills` that records every `chunk_done` call.
#[derive(Default)]
struct Recording {
    inner: MemoryBackfills,
    done: Mutex<Vec<ChunkDone>>,
    /// The range of each `chunk_done`, in the order of `done`.
    done_ranges: Mutex<Vec<u32>>,
    /// Every `note_error`, in order.
    noted: Mutex<Vec<String>>,
    /// The fence of every `fail`, in order.
    fences: Mutex<Vec<Option<WriterLease>>>,
    /// Record a newer epoch for the fenced writer right before a fenced `fail` runs, and then
    /// mark this lease (the emitter's) lost: the stale reader is stopping.
    newer_leader_before_fail: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
    /// The same (a newer epoch, the lease lost) right before the next write of this kind runs.
    takeover_at: Mutex<Option<(Write, Arc<std::sync::atomic::AtomicBool>)>>,
    /// The fence of every write other than `fail`, in order.
    write_fences: Mutex<Vec<(Write, Option<WriterLease>)>>,
    /// Refuse (with a backend error) the next `chunk_done` that gives up a key.
    fail_next_gave_up: std::sync::atomic::AtomicBool,
    /// `record_throttle` waits for ever (its row is locked).
    hold_throttle: std::sync::atomic::AtomicBool,
    /// Every `record_throttle`, in order.
    throttles: Mutex<Vec<ThrottleView>>,
}

impl Recording {
    /// Records the fence of `write`; at a planned takeover ([`Recording::takeover_at`]) a newer
    /// leader fences the writer now, after the guard check of the write passed. The lease (the
    /// emitter's) is marked lost with it, as the stale reader is stopping.
    async fn before(&self, write: Write, fence: Option<&WriterLease>) {
        self.write_fences
            .lock()
            .unwrap()
            .push((write, fence.cloned()));
        let lost = {
            let mut at = self.takeover_at.lock().unwrap();
            at.take_if(|(planned, _)| *planned == write)
                .map(|(_, lost)| lost)
        };
        if let (Some(fence), Some(lost)) = (fence, lost) {
            self.inner
                .record_epoch(&fence.writer, fence.epoch + 1)
                .await;
            lost.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// The fences of every `write`, in order.
    fn fences_of(&self, write: Write) -> Vec<Option<WriterLease>> {
        let fences = self.write_fences.lock().unwrap();
        fences
            .iter()
            .filter(|(w, _)| *w == write)
            .map(|(_, fence)| fence.clone())
            .collect()
    }

    fn done(&self) -> Vec<ChunkDone> {
        self.done.lock().unwrap().clone()
    }

    /// The `chunk_done` calls of range `no`, in order.
    fn done_of(&self, no: u32) -> Vec<ChunkDone> {
        let ranges = self.done_ranges.lock().unwrap().clone();
        self.done()
            .into_iter()
            .zip(ranges)
            .filter(|(_, r)| *r == no)
            .map(|(d, _)| d)
            .collect()
    }
}

#[async_trait]
impl BackfillStore for Recording {
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError> {
        self.inner.create(new).await
    }

    async fn create_initial(
        &self,
        source: &SourceId,
        initial: &str,
        pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>,
    ) -> Result<Vec<Backfill>, BackfillError> {
        self.inner
            .create_initial(source, initial, pipelines, tables)
            .await
    }

    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError> {
        self.inner.get(id).await
    }

    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError> {
        self.inner.list(source, states).await
    }

    async fn start(
        &self,
        id: &str,
        estimated_rows: Option<u64>,
        plan: StartPlan,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.before(Write::Start, fence).await;
        self.inner.start(id, estimated_rows, plan, fence).await
    }

    async fn chunk_done(
        &self,
        id: &str,
        range: u32,
        done: ChunkDone,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.done.lock().unwrap().push(done.clone());
        self.done_ranges.lock().unwrap().push(range);
        if done.gave_up > 0
            && self
                .fail_next_gave_up
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(BackfillError::Backend("injected".into()));
        }
        self.before(Write::ChunkDone, fence).await;
        self.inner.chunk_done(id, range, done, fence).await
    }

    async fn record_key(
        &self,
        id: &str,
        key_source: walle_core::backfill::KeySource,
        key_columns: Vec<String>,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.before(Write::RecordKey, fence).await;
        self.inner
            .record_key(id, key_source, key_columns, fence)
            .await
    }
    async fn note_error(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.noted.lock().unwrap().push(error.to_owned());
        self.before(Write::NoteError, fence).await;
        self.inner.note_error(id, error, fence).await
    }

    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.fences.lock().unwrap().push(fence.cloned());
        let newer = self.newer_leader_before_fail.lock().unwrap().clone();
        if let (Some(fence), Some(lost)) = (fence, newer) {
            // A newer leader fenced the writer after the guard check passed.
            self.inner
                .record_epoch(&fence.writer, fence.epoch + 1)
                .await;
            let result = self.inner.fail(id, error, Some(fence)).await;
            lost.store(true, std::sync::atomic::Ordering::SeqCst);
            return result;
        }
        self.inner.fail(id, error, fence).await
    }

    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError> {
        self.inner.cancel(id).await
    }

    async fn record_throttle(
        &self,
        source: &SourceId,
        view: &ThrottleView,
        fence: Option<&WriterLease>,
    ) -> Result<(), BackfillError> {
        self.throttles.lock().unwrap().push(view.clone());
        self.before(Write::Throttle, fence).await;
        if self.hold_throttle.load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.record_throttle(source, view, fence).await
    }

    async fn throttle(&self, source: &SourceId) -> Result<Option<ThrottleView>, BackfillError> {
        self.inner.throttle(source).await
    }
}

struct Harness {
    store: Arc<Recording>,
    fake: Fake,
    emits: Arc<Emits>,
    reconciler: Arc<Reconciler>,
    seeded: Arc<SeededSchemas>,
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    id: String,
    /// Publishes the source's block state (`discard: block`).
    block: watch::Sender<walle_core::emit::BlockMap>,
}

fn config() -> BackfillConfig {
    BackfillConfig {
        chunk_size: 5,
        ..BackfillConfig::default()
    }
}

/// A manager over a table with keys `1..=rows` and one backfill of it, started.
async fn start(
    config: BackfillConfig,
    rows: i64,
    world: impl FnOnce(&mut World),
    emits: impl FnOnce(&Emits),
    metrics: Option<BackfillMetrics>,
) -> Harness {
    start_with(config, rows, world, emits, metrics, |_| {}).await
}

/// [`start`], with `store` set up before the manager runs.
async fn start_with(
    config: BackfillConfig,
    rows: i64,
    world: impl FnOnce(&mut World),
    emits: impl FnOnce(&Emits),
    metrics: Option<BackfillMetrics>,
    store: impl FnOnce(&Recording),
) -> Harness {
    let fake = Fake::default();
    {
        let mut w = fake.world();
        w.keys = (1..=rows).collect();
        world(&mut w);
    }
    let emitter = Arc::new(Emits::default());
    emits(&emitter);
    let reconciler = Arc::new(Reconciler::new(SourceId::from(SOURCE), emitter.clone()));
    fake.reconciler.set(reconciler.clone()).ok().unwrap();
    fake.emits.set(emitter.clone()).ok().unwrap();
    let recording = Arc::new(Recording::default());
    store(&recording);
    let store = recording;
    let filter = fake.world().backfill_filter.map(str::to_owned);
    let key = fake.world().backfill_key.clone();
    let parallelism = fake.world().backfill_parallelism;
    let id = store
        .create(NewBackfill {
            source_id: SourceId::from(SOURCE),
            namespace: "public".into(),
            table: "t".into(),
            filter,
            pipelines: Some(vec!["p".into()]),
            initial: None,
            key,
            parallelism,
        })
        .await
        .unwrap()
        .id;
    let source = SourceId::from(SOURCE);
    let recorder = match metrics {
        Some(metrics) => BackfillRecorder::new(metrics, &source),
        None => BackfillRecorder::noop(&source),
    };
    let seeded = Arc::new(SeededSchemas::default());
    if fake.world().seeded {
        seeded.replace(&[]);
    }
    let (block, gate) = AppendGate::channel();
    let gate = gate.for_source(&source);
    let manager = Manager::new(ManagerParts {
        source_id: source,
        publication: "pub".into(),
        slot: "slot".into(),
        store: store.clone(),
        db: Arc::new(fake.clone()),
        reconciler: reconciler.clone(),
        recovery: Arc::new(IdleRecovery::new(
            Arc::default(),
            emitter.clone(),
            reconciler.clone(),
        )),
        stream_schemas: Arc::default(),
        seeded: seeded.clone(),
        registry: Arc::new(MemorySchemaRegistry::new()),
        config,
        recorder,
        gate,
        backlog: None,
    });
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(manager.run(shutdown.clone()));
    Harness {
        store,
        fake,
        emits: emitter,
        reconciler,
        seeded,
        shutdown,
        task,
        id,
        block,
    }
}

impl Harness {
    async fn backfill(&self) -> Backfill {
        self.store.get(&self.id).await.unwrap().unwrap()
    }

    /// Waits (on the paused clock) until the backfill is in `state`.
    async fn until_state(&self, state: BackfillState) -> Backfill {
        for _ in 0..100_000 {
            let b = self.backfill().await;
            if b.state == state {
                return b;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "backfill never reached {state:?}: {:?}",
            self.backfill().await
        );
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.task.await.unwrap();
    }
}

/// Waits (on the paused clock) until `f` holds.
async fn until(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..100_000 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

fn cursor(k: i64) -> Vec<Option<String>> {
    vec![Some(k.to_string())]
}

#[tokio::test(start_paused = true)]
async fn cursor_advances_only_over_durable_prefix() {
    let (tx1, rx1) = oneshot::channel();
    let (tx2, rx2) = oneshot::channel();
    let h = start(
        config(),
        10,
        |_| {},
        |e| {
            e.plan(Plan::Hold(rx1));
            e.plan(Plan::Hold(rx2));
        },
        None,
    )
    .await;
    until("both chunks dispatched", || h.emits.dispatches().len() == 2).await;
    tx2.send(()).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(h.store.done().is_empty(), "chunk 2 is durable, chunk 1 not");
    assert_eq!(h.backfill().await.cursor, None);

    tx1.send(()).unwrap();
    let b = h.until_state(BackfillState::Completed).await;
    let cursors: Vec<_> = h
        .store
        .done()
        .into_iter()
        .filter_map(|d| d.cursor)
        .collect();
    assert_eq!(cursors, vec![cursor(5), cursor(10), cursor(10)]);
    assert_eq!((b.rows, b.chunks), (10, 3));
    // Each chunk's rows are the backfill's own writer, targets carried.
    let keys: Vec<i64> = h
        .emits
        .dispatches()
        .into_iter()
        .inspect(|(w, _, _)| assert_eq!(w, "backfill:src"))
        .flat_map(|(_, _, k)| k)
        .collect();
    assert_eq!(keys, (1..=10).collect::<Vec<_>>());
    h.stop().await;
}

/// Also the idle-stream case: no stream write ever comes, so the manager's idle recover resets
/// the poisoned emitter and the redo completes.
#[tokio::test(start_paused = true)]
async fn failed_chunk_is_redone_with_new_positions() {
    let h = start(config(), 5, |_| {}, |e| e.plan(Plan::Fail), None).await;
    until("chunk 1 dispatched", || h.emits.chunks().len() == 1).await;
    let reads_before = h.fake.reads().len();
    let b = h.until_state(BackfillState::Completed).await;
    // Recovered once, by the manager (there is no stream write), then redone.
    assert_eq!(h.reconciler.recoveries(), 1);
    assert_eq!(h.emits.resets.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(h.emits.dispatches().iter().all(|(w, _, _)| w != "reader"));
    let reads = h.fake.reads();
    assert_eq!(
        reads[reads_before].0, None,
        "redo starts at the durable cursor"
    );
    let dispatches = h.emits.chunks();
    assert_eq!(dispatches.len(), 2);
    let failed_max = dispatches[0].1.iter().max().unwrap();
    assert!(dispatches[1].1.iter().all(|p| p > failed_max));
    assert_eq!(dispatches[0].2, dispatches[1].2);
    assert_eq!(b.rows, 5);
    h.stop().await;
}

/// The idle recover changes no order: a stream batch dispatched before the redo's chunk is in
/// the dispatch log before it, one dispatched after it after it.
#[tokio::test(start_paused = true)]
async fn idle_recover_keeps_dispatch_order() {
    let h = start(
        config(),
        5,
        // The slot exists but its frontier never passes a chunk.
        |w| {
            w.slot = Some(0);
            w.lsn_step = 10;
        },
        |e| e.plan(Plan::Fail),
        None,
    )
    .await;
    let stream = |key: i64| {
        let emits = h.emits.clone();
        drop(h.reconciler.dispatch_stream(
            StreamBatch {
                changes: vec![stream_change(key, 5)],
                commit_end_lsn: Some(1_000),
                moved_keys: Vec::new(),
            },
            move |batch| emits.dispatch(batch),
        ));
    };
    until("chunk 1 read", || !h.fake.reads().is_empty()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Passes chunk 1's insert LSN: chunk 1 is dispatched and fails, poisoning the emitter.
    stream(100);
    until("chunk 1 failed", || h.emits.chunks().len() == 1).await;
    // The idle recover rolled the frontier back; the redo waits for the stream again.
    until("the redo read", || {
        h.fake
            .reads()
            .iter()
            .skip(1)
            .any(|(after, _)| after.is_none())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(h.reconciler.recoveries(), 1);
    assert_eq!(h.emits.chunks().len(), 1, "the redo waits for the frontier");
    stream(101);
    until("redo dispatched", || h.emits.chunks().len() == 2).await;
    stream(102);
    let order: Vec<(String, Vec<i64>)> = h
        .emits
        .dispatches()
        .into_iter()
        .map(|(w, _, k)| (w, k))
        .collect();
    let chunk = (1..=5).collect::<Vec<i64>>();
    assert_eq!(
        order,
        vec![
            ("reader".to_owned(), vec![100]),
            ("backfill:src".to_owned(), chunk.clone()),
            ("reader".to_owned(), vec![101]),
            ("backfill:src".to_owned(), chunk),
            ("reader".to_owned(), vec![102]),
        ]
    );
    h.until_state(BackfillState::Completed).await;
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn decode_errors_fail_after_five_retries() {
    let h = start(
        config(),
        10,
        |w| w.script.extend(std::iter::repeat_n(Script::Decode, 6)),
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Failed).await;
    assert_eq!(h.fake.reads().len(), 6);
    let error = b.error.as_deref().unwrap();
    assert!(
        error.contains("bad text") && error.contains("after 5 retries"),
        "{b:?}"
    );
    assert!(h.emits.dispatches().is_empty());
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn no_chunk_is_read_before_the_first_seed() {
    let h = start(config(), 3, |w| w.seeded = false, |_| {}, None).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(h.fake.reads().is_empty());
    assert_eq!(h.backfill().await.state, BackfillState::Pending);
    h.seeded.replace(&[]);
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.rows, 3);
    h.stop().await;
}

/// On a source's first start etl creates the apply slot asynchronously. A chunk snapshot taken
/// before the slot's consistent point could miss a transaction committing between the two (not
/// in the chunk, never streamed), so nothing starts until the slot has a confirmed position.
#[tokio::test(start_paused = true)]
async fn no_table_starts_before_the_apply_slot_exists() {
    let h = start(config(), 3, |w| w.slot = None, |_| {}, None).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(h.fake.reads().is_empty());
    assert_eq!(h.backfill().await.state, BackfillState::Pending);
    assert_eq!(h.reconciler.open_windows(), 0);
    h.fake.world().slot = Some(1);
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.rows, 3);
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn read_limits_follow_the_sizer() {
    let h = start(
        BackfillConfig {
            chunk_size: 5000,
            chunk_bytes: 8 * 1024 * 1024,
            ..BackfillConfig::default()
        },
        2500,
        |w| w.row_bytes = 100,
        |_| {},
        None,
    )
    .await;
    h.until_state(BackfillState::Completed).await;
    assert_eq!(h.fake.world().limits, [100, 400, 1600, 5000]);
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn wide_rows_shrink_the_next_read_and_the_sizer_survives_a_redo() {
    let h = start(
        BackfillConfig {
            chunk_size: 5000,
            chunk_bytes: 8 * 1024 * 1024,
            ..BackfillConfig::default()
        },
        300,
        |w| {
            w.row_bytes = 1024 * 1024;
            // The first read is abandoned and redone.
            w.script = VecDeque::from([Script::Snapshot("5:20:")]);
        },
        |_| {},
        None,
    )
    .await;
    until("three reads", || h.fake.world().limits.len() >= 3).await;
    let limits = h.fake.world().limits.clone();
    assert_eq!(limits[0], 100);
    assert!(limits[1..].iter().all(|&l| l == 8), "{limits:?}");
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn pending_chunks_are_capped() {
    let h = start(
        BackfillConfig {
            max_pending_chunks: 2,
            ..config()
        },
        100,
        // The slot exists but its frontier never passes a chunk.
        |w| w.slot = Some(0),
        |_| {},
        None,
    )
    .await;
    until("two reads", || h.fake.reads().len() == 2).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(h.fake.reads().len(), 2, "the third read never starts");
    assert!(h.emits.dispatches().is_empty());
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn cancel_stops_dispatch() {
    let h = start(
        config(),
        20,
        |w| {
            w.lsn_step = 100;
            w.slot = Some(100);
        },
        |_| {},
        None,
    )
    .await;
    until("chunk 1 durable", || h.store.done().len() == 1).await;
    h.store.cancel(&h.id).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    // The frontier now passes every chunk, but the cancel was seen.
    h.fake.world().slot = Some(u64::MAX);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(h.emits.dispatches().len(), 1);
    assert_eq!(h.backfill().await.state, BackfillState::Cancelled);
    assert_eq!(h.reconciler.open_windows(), 0);
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn abandon_retries_with_backoff_then_succeeds() {
    let h = start(
        config(),
        3,
        // xmin 5 is below the history floor 10.
        |w| w.script.push_back(Script::Snapshot("5:20:")),
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    let reads = h.fake.reads();
    assert_eq!(reads.len(), 2);
    assert_eq!((reads[0].0, reads[1].0), (None, None));
    let gap = reads[1].1 - reads[0].1;
    assert!(
        gap >= Duration::from_secs(1) && gap < Duration::from_millis(1500),
        "{gap:?}"
    );
    assert_eq!(h.emits.dispatches().len(), 1);
    assert_eq!(b.rows, 3);
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn rate_limit_paces_reads() {
    let h = start(
        BackfillConfig {
            max_rows_per_second: Some(10),
            ..config()
        },
        100,
        |_| {},
        |_| {},
        None,
    )
    .await;
    until("eight reads", || h.fake.reads().len() >= 8).await;
    let reads = h.fake.reads();
    let t0 = reads[0].1;
    let in_first_two_seconds = reads
        .iter()
        .filter(|(_, at)| *at - t0 < Duration::from_secs(2))
        .count();
    assert_eq!(in_first_two_seconds, 4, "two chunks of 5 rows per second");
    for pair in reads.windows(2) {
        assert!(pair[1].1 - pair[0].1 >= Duration::from_millis(500));
    }
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn metrics_recorded_per_outcome() {
    let capture = MetricsCapture::new();
    let h = start(
        config(),
        10,
        |w| {
            w.script.extend([
                Script::Snapshot("5:20:"),
                Script::SchemaMismatch,
                // Xid 25 is invisible to `10:20:`: key 3 is evicted.
                Script::StreamWrite { key: 3, xid: 25 },
            ]);
        },
        |e| {
            e.plan(Plan::Ok);
            e.plan(Plan::Fail);
        },
        Some(BackfillMetrics::new(&capture.meter())),
    )
    .await;
    // The idle recover resets the emitter; the chunk is redone.
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!((b.rows, b.evicted), (9, 1));
    h.stop().await;

    let m = capture.collect().await;
    let table = [("source", SOURCE), ("table", "t")];
    let chunks = |outcome: &str, reason: Option<&str>| {
        let mut attributes = vec![("source", SOURCE), ("table", "t"), ("outcome", outcome)];
        attributes.extend(reason.map(|r| ("reason", r)));
        m.counter("walle.backfill.chunks", &attributes)
    };
    assert_eq!(chunks("abandoned", Some("history_gap")), Some(1.0));
    assert_eq!(chunks("abandoned", Some("schema_mismatch")), Some(1.0));
    assert_eq!(chunks("failed", None), Some(1.0));
    // Keys 1..=5 (3 evicted), the redo of 6..=10, and the empty last chunk.
    assert_eq!(chunks("emitted", None), Some(3.0));
    assert_eq!(
        m.counter("walle.backfill.rows", &table),
        Some(b.rows as f64)
    );
    assert_eq!(
        m.counter("walle.backfill.evicted", &table),
        Some(b.evicted as f64)
    );
    for phase in ["select", "wait", "emit"] {
        assert!(
            m.histogram_count(
                "walle.backfill.chunk.duration",
                &[("source", SOURCE), ("phase", phase)]
            )
            .unwrap()
                > 0,
            "{phase}"
        );
    }
    assert_eq!(m.gauge("walle.backfill.estimated_rows", &table), Some(42.0));
    assert_eq!(
        m.gauge("walle.backfill.active", &[("source", SOURCE)]),
        Some(0.0)
    );
}

#[tokio::test(start_paused = true)]
async fn invalid_table_fails_without_emitting() {
    for (probe, reason) in [
        ("not_published", "not in the publication"),
        ("no_pk", "no primary key or replica identity index"),
    ] {
        let h = start(config(), 10, |w| w.probe = Err(probe), |_| {}, None).await;
        let b = h.until_state(BackfillState::Failed).await;
        assert!(b.error.as_deref().unwrap().contains(reason), "{b:?}");
        assert!(h.fake.reads().is_empty());
        assert!(h.emits.dispatches().is_empty());
        h.stop().await;
    }
}

/// A probe that fails transiently (here a schema mismatch from the catalog read) is retried
/// every poll; the reason is recorded on the backfill so `walle backfill status` shows why it
/// stays pending, and the first chunk clears it.
#[tokio::test(start_paused = true)]
async fn a_retried_probe_failure_is_recorded_on_the_backfill() {
    let h = start(
        config(),
        10,
        |w| w.probe = Err("schema_mismatch"),
        |_| {},
        None,
    )
    .await;
    until("the probe failure noted", || {
        !h.store.noted.lock().unwrap().is_empty()
    })
    .await;
    let b = h.backfill().await;
    assert_eq!(b.state, BackfillState::Pending, "{b:?}");
    assert!(
        b.error
            .as_deref()
            .is_some_and(|e| e.contains("schema does not match the catalog")),
        "{b:?}"
    );
    assert!(h.emits.dispatches().is_empty());

    h.fake.world().probe = Ok(Some(10));
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.error, None, "the first chunk clears it");
    h.stop().await;
}

/// A stale leader (distributed mode) records no probe failure on a backfill the new leader runs.
#[tokio::test(start_paused = true)]
async fn a_stale_leader_records_no_probe_failure() {
    let h = start(
        config(),
        10,
        |w| w.probe = Err("schema_mismatch"),
        |e| e.lost.store(true, std::sync::atomic::Ordering::SeqCst),
        None,
    )
    .await;
    until("two probes", || h.fake.key_log().0.len() >= 2).await;
    assert!(h.store.noted.lock().unwrap().is_empty());
    let b = h.backfill().await;
    assert_eq!((b.state, b.error), (BackfillState::Pending, None));
    h.stop().await;
}

fn strings(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

/// The probe's key is recorded with the plan, and every chunk checks against it.
#[tokio::test(start_paused = true)]
async fn resolved_key_is_recorded_and_checked_at_every_chunk() {
    let h = start(
        config(),
        12,
        |w| w.table_key = (KeySource::ReplicaIdentity, strings(&["a", "b"])),
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.key_source, Some(KeySource::ReplicaIdentity));
    assert_eq!(b.key_columns, Some(strings(&["a", "b"])));
    let (probed, key_requests) = h.fake.key_log();
    assert_eq!(probed, vec![None]);
    assert_eq!(key_requests.len(), 3);
    for asked in &key_requests {
        assert_eq!(
            asked,
            &(
                None,
                Some(KeySource::ReplicaIdentity),
                Some(strings(&["a", "b"]))
            )
        );
    }
    h.stop().await;
}

/// A declared key goes to the probe and to every chunk.
#[tokio::test(start_paused = true)]
async fn declared_key_reaches_the_probe_and_every_chunk() {
    let h = start(
        config(),
        3,
        |w| {
            w.backfill_key = Some(strings(&["code"]));
            w.table_key = (KeySource::Declared, strings(&["code"]));
        },
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.key_source, Some(KeySource::Declared));
    let (probed, key_requests) = h.fake.key_log();
    assert_eq!(probed, vec![Some(strings(&["code"]))]);
    assert!(!key_requests.is_empty());
    for asked in &key_requests {
        assert_eq!(
            asked,
            &(
                Some(strings(&["code"])),
                Some(KeySource::Declared),
                Some(strings(&["code"]))
            )
        );
    }
    h.stop().await;
}

/// A backfill planned before key strategies (no key columns recorded) records the key its next
/// chunk resolved, and later chunks check against it.
#[tokio::test(start_paused = true)]
async fn migrated_backfill_records_its_key_at_the_next_chunk() {
    let h = start(config(), 12, |w| w.seeded = false, |_| {}, None).await;
    h.store
        .start(
            &h.id,
            None,
            StartPlan {
                key_source: KeySource::PrimaryKey,
                key_columns: Vec::new(),
                ranges: vec![RangeSpec {
                    no: 0,
                    lo: None,
                    hi: None,
                }],
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(h.backfill().await.key_columns, None);
    h.seeded.replace(&[]);
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.key_source, Some(KeySource::PrimaryKey));
    assert_eq!(b.key_columns, Some(strings(&["id"])));
    let (_, key_requests) = h.fake.key_log();
    let expected: Vec<_> = key_requests.iter().map(|k| k.2.clone()).collect();
    assert_eq!(expected[0], None, "the first chunk checks the source alone");
    assert!(
        expected[1..].iter().all(|c| c == &Some(strings(&["id"]))),
        "{expected:?}"
    );
    assert!(
        key_requests
            .iter()
            .all(|k| k.1 == Some(KeySource::PrimaryKey))
    );
    h.stop().await;
}

/// A newer leader fenced the writer right before a chunk recorded the key of a migrated backfill:
/// nothing of the chunk is recorded.
#[tokio::test(start_paused = true)]
async fn a_fenced_key_is_not_recorded() {
    let h = start(config(), 12, |w| w.seeded = false, |_| {}, None).await;
    h.store
        .inner
        .start(
            &h.id,
            None,
            StartPlan {
                key_source: KeySource::PrimaryKey,
                key_columns: Vec::new(),
                ranges: vec![RangeSpec {
                    no: 0,
                    lo: None,
                    hi: None,
                }],
            },
            None,
        )
        .await
        .unwrap();
    *h.store.takeover_at.lock().unwrap() = Some((Write::RecordKey, Arc::clone(&h.emits.lost)));
    h.seeded.replace(&[]);
    until("the fenced record_key", || {
        !h.store.fences_of(Write::RecordKey).is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(h.store.fences_of(Write::RecordKey), [Some(stale_lease())]);
    let b = h.backfill().await;
    assert_eq!((b.state, b.key_columns), (BackfillState::Running, None));
    assert!(h.store.done().is_empty());
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn key_changed_fails_after_five_retries() {
    let capture = MetricsCapture::new();
    let h = start(
        config(),
        10,
        |w| w.script.extend(std::iter::repeat_n(Script::KeyChanged, 6)),
        |_| {},
        Some(BackfillMetrics::new(&capture.meter())),
    )
    .await;
    let b = h.until_state(BackfillState::Failed).await;
    assert_eq!(h.fake.reads().len(), 6);
    let error = b.error.as_deref().unwrap();
    assert!(
        error.contains("key changed") && error.contains("the index was dropped"),
        "{b:?}"
    );
    assert!(h.emits.dispatches().is_empty());
    let m = capture.collect().await;
    assert_eq!(
        m.counter(
            "walle.backfill.chunks",
            &[
                ("source", SOURCE),
                ("table", "t"),
                ("outcome", "abandoned"),
                ("reason", "key_changed")
            ]
        ),
        Some(6.0)
    );
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn schema_mismatch_fails_after_five_retries() {
    let h = start(
        config(),
        10,
        |w| {
            w.script
                .extend(std::iter::repeat_n(Script::SchemaMismatch, 6))
        },
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Failed).await;
    assert_eq!(h.fake.reads().len(), 6);
    assert!(b.error.as_deref().unwrap().contains("schema"), "{b:?}");
    // Backoff 1 + 2 + 4 + 8 + 16 s between the six reads.
    let reads = h.fake.reads();
    assert!(reads[5].1 - reads[0].1 >= Duration::from_secs(31));
    assert!(h.emits.dispatches().is_empty());
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn source_error_reconnects_and_resumes() {
    let h = start(
        config(),
        10,
        |w| w.script.extend([Script::Source, Script::Source]),
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.rows, 10);
    h.stop().await;
}

#[tokio::test(start_paused = true)]
async fn rows_carry_targets_and_read_op() {
    // Through the reconciler's dispatch: rows are `Op::Read` with the backfill's origin.
    struct Capture(Mutex<Vec<Change>>);
    impl Emitter for Capture {
        fn dispatch(&self, _batch: Vec<Change>) -> EmitFuture {
            Box::pin(async { Ok(()) })
        }
        fn dispatch_as(&self, _writer: &str, batch: Vec<Change>) -> EmitFuture {
            self.0.lock().unwrap().extend(batch);
            Box::pin(async { Ok(()) })
        }
        fn epoch(&self) -> u64 {
            7
        }
        fn fence(&self, _writers: &[&str]) -> EmitFuture {
            Box::pin(async { Ok(()) })
        }
        fn reset(&self) {}
    }
    let capture = Arc::new(Capture(Mutex::new(Vec::new())));
    let fake = Fake::default();
    fake.world().keys = vec![1, 2];
    let reconciler = Arc::new(Reconciler::new(SourceId::from(SOURCE), capture.clone()));
    fake.reconciler.set(reconciler.clone()).ok().unwrap();
    let store = Arc::new(MemoryBackfills::new());
    let id = store
        .create(NewBackfill {
            source_id: SourceId::from(SOURCE),
            namespace: "public".into(),
            table: "t".into(),
            filter: None,
            pipelines: Some(vec!["p".into()]),
            initial: None,
            key: None,
            parallelism: None,
        })
        .await
        .unwrap()
        .id;
    let seeded = Arc::new(SeededSchemas::default());
    seeded.replace(&[]);
    let manager = Manager::new(ManagerParts {
        source_id: SourceId::from(SOURCE),
        publication: "pub".into(),
        slot: "slot".into(),
        store: store.clone(),
        db: Arc::new(fake.clone()),
        recovery: Arc::new(IdleRecovery::new(
            Arc::default(),
            capture.clone(),
            reconciler.clone(),
        )),
        reconciler,
        stream_schemas: Arc::default(),
        seeded,
        registry: Arc::new(MemorySchemaRegistry::new()),
        config: config(),
        recorder: BackfillRecorder::noop(&SourceId::from(SOURCE)),
        gate: AppendGate::open(),
        backlog: None,
    });
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(manager.run(shutdown.clone()));
    for _ in 0..10_000 {
        if store.get(&id).await.unwrap().unwrap().state == BackfillState::Completed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    task.await.unwrap();
    let rows = capture.0.lock().unwrap().clone();
    assert_eq!(rows.len(), 2);
    for (row, k) in rows.iter().zip([1i64, 2]) {
        assert_eq!(row.op, Op::Read);
        assert_eq!(row.key, Row(vec![Value::Int(k)]));
        assert_eq!(
            row.after,
            Some(Row(vec![Value::Int(k), Value::Int(k * 10)]))
        );
        assert_eq!(
            row.origin,
            Origin::Backfill {
                backfill_id: id.clone(),
                pipelines: Some(vec!["p".into()]),
            }
        );
        assert!(row.txn.is_none() && row.before.is_none() && row.changed_cols.is_none());
        assert!(row.position.as_backfill().is_some());
        assert!(row.schema_version > 0, "registered: {row:?}");
    }
}

/// A chunk query the server keeps failing the same way (a statement timeout, say) is retried,
/// shows as the backfill's error while it runs, and fails the backfill on the tenth in a row.
#[tokio::test(start_paused = true)]
async fn repeated_server_errors_show_and_fail_after_ten() {
    let h = start(
        config(),
        10,
        |w| {
            w.script
                .extend(std::iter::repeat_n(Script::Database("57014"), 10));
        },
        |_| {},
        None,
    )
    .await;
    until("the first failure noted", || {
        !h.store.noted.lock().unwrap().is_empty()
    })
    .await;
    let running = h.backfill().await;
    assert_eq!(running.state, BackfillState::Running);
    assert!(
        running
            .error
            .as_deref()
            .unwrap()
            .contains("statement timeout"),
        "{running:?}"
    );
    let b = h.until_state(BackfillState::Failed).await;
    assert_eq!(h.fake.reads().len(), 10);
    let error = b.error.as_deref().unwrap();
    assert!(
        error.contains("statement timeout") && error.contains("10 consecutive"),
        "{error}"
    );
    assert!(h.emits.dispatches().is_empty());
    h.stop().await;
}

/// Nine failures of one class, then a good chunk: the count starts over, and the last durable
/// chunk clears the shown error. Failures of different classes do not add up.
#[tokio::test(start_paused = true)]
async fn server_error_count_resets_on_success_and_class_change() {
    let mut script: Vec<Script> = std::iter::repeat_n(Script::Database("57014"), 9).collect();
    // The first chunk (keys 1..=5) succeeds.
    script.push(Script::Snapshot("10:20:"));
    script.extend(std::iter::repeat_n(Script::Database("57014"), 9));
    script.push(Script::Database("53200"));
    script.extend(std::iter::repeat_n(Script::Database("57014"), 9));
    let h = start(config(), 10, |w| w.script.extend(script), |_| {}, None).await;
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.rows, 10);
    assert_eq!(b.error, None);
    assert_eq!(h.store.noted.lock().unwrap().len(), 28);
    h.stop().await;
}

/// The source being unreachable is not a failure of the backfill: it retries for as long as it
/// takes (the reader itself waits the outage out), showing the error meanwhile.
#[tokio::test(start_paused = true)]
async fn connection_errors_never_fail_the_backfill() {
    let h = start(
        config(),
        5,
        |w| w.script.extend(std::iter::repeat_n(Script::Source, 15)),
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(b.rows, 5);
    assert_eq!(h.store.noted.lock().unwrap().len(), 15);
    h.stop().await;
}

/// Audit (D6): a stale leader whose chunk emit committed before the new leader's fence must not
/// record the cursor after it lost its lease; the new leader's cursor would move back under it.
#[tokio::test(start_paused = true)]
async fn stale_leader_records_no_cursor_after_losing_its_lease() {
    let (tx, rx) = oneshot::channel();
    let h = start(config(), 10, |_| {}, |e| e.plan(Plan::Hold(rx)), None).await;
    until("chunk 1 dispatched", || !h.emits.chunks().is_empty()).await;
    h.emits
        .lost
        .store(true, std::sync::atomic::Ordering::SeqCst);
    tx.send(()).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(h.store.done().is_empty(), "{:?}", h.store.done());
    let b = h.backfill().await;
    assert_eq!((b.state, b.cursor), (BackfillState::Running, None));
    h.stop().await;
}

/// Audit (D6): a stale leader does not fail a backfill the new leader runs.
#[tokio::test(start_paused = true)]
async fn stale_leader_does_not_fail_a_backfill() {
    let h = start(
        config(),
        10,
        |w| w.script.extend(std::iter::repeat_n(Script::Decode, 6)),
        |e| e.lost.store(true, std::sync::atomic::Ordering::SeqCst),
        None,
    )
    .await;
    until("six reads", || h.fake.reads().len() >= 6).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let b = h.backfill().await;
    assert_eq!(b.state, BackfillState::Running, "{b:?}");
    assert_eq!(b.error, None);
    h.stop().await;
}

/// The guard check passed, then a newer leader fenced the writer before the write: the store
/// refuses the failure (`Fenced`) and the backfill is unchanged.
#[tokio::test(start_paused = true)]
async fn fenced_fail_after_a_takeover_leaves_the_backfill_unchanged() {
    let h = start(
        config(),
        10,
        |w| w.script.extend(std::iter::repeat_n(Script::Decode, 6)),
        |_| {},
        None,
    )
    .await;
    *h.store.newer_leader_before_fail.lock().unwrap() = Some(Arc::clone(&h.emits.lost));
    until("the fenced fail", || {
        !h.store.fences.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let fences = h.store.fences.lock().unwrap().clone();
    assert_eq!(
        fences,
        [Some(WriterLease {
            writer: "backfill:src".into(),
            epoch: 7
        })]
    );
    let b = h.backfill().await;
    assert_eq!(
        (b.state, b.error.as_deref()),
        (BackfillState::Running, None),
        "{b:?}"
    );
    h.stop().await;
}

/// A chunk's guard check passed, then a newer leader fenced the writer before `chunk_done`: the
/// store refuses it, and the range ends with no cursor, failure or retry reason recorded.
#[tokio::test(start_paused = true)]
async fn fenced_chunk_done_after_a_takeover_ends_the_range() {
    let h = start(config(), 10, |_| {}, |_| {}, None).await;
    *h.store.takeover_at.lock().unwrap() = Some((Write::ChunkDone, Arc::clone(&h.emits.lost)));
    until("the fenced chunk_done", || !h.store.done().is_empty()).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(h.store.done().len(), 1, "nothing recorded after the fence");
    assert_eq!(h.store.fences_of(Write::ChunkDone), [Some(stale_lease())]);
    assert!(h.store.noted.lock().unwrap().is_empty());
    assert!(h.store.fences.lock().unwrap().is_empty(), "no failure");
    let b = h.backfill().await;
    assert_eq!(
        (b.state, b.error.as_deref(), b.rows, b.chunks),
        (BackfillState::Running, None, 0, 0),
        "{b:?}"
    );
    assert_eq!(b.ranges[0].cursor, None);
    h.stop().await;
}

/// One range's `chunk_done` refused as fenced ends every range of the table.
#[tokio::test(start_paused = true)]
async fn a_fenced_chunk_done_ends_every_range() {
    let mut held = None;
    let h = start(
        BackfillConfig {
            parallelism: 2,
            ..config()
        },
        20,
        |w| {
            w.plan = vec![
                RangeSpec {
                    no: 0,
                    lo: None,
                    hi: Some("11".into()),
                },
                RangeSpec {
                    no: 1,
                    lo: Some("11".into()),
                    hi: None,
                },
            ];
        },
        |e| held = Some(e.hold(1)),
        None,
    )
    .await;
    *h.store.takeover_at.lock().unwrap() = Some((Write::ChunkDone, Arc::clone(&h.emits.lost)));
    until("range 1's fenced chunk_done", || !h.store.done().is_empty()).await;
    held.take().unwrap().send(()).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(h.store.done_of(1).len(), 1);
    assert!(h.store.done_of(0).is_empty(), "{:?}", h.store.done());
    let b = h.backfill().await;
    assert_eq!(
        (b.state, b.error.as_deref()),
        (BackfillState::Running, None)
    );
    assert!(b.ranges.iter().all(|r| r.cursor.is_none()), "{b:?}");
    h.stop().await;
}

/// A newer leader fenced the writer right before `start`: no plan is recorded.
#[tokio::test(start_paused = true)]
async fn a_fenced_start_records_no_plan() {
    let h = start(config(), 10, |_| {}, |_| {}, None).await;
    *h.store.takeover_at.lock().unwrap() = Some((Write::Start, Arc::clone(&h.emits.lost)));
    until("the fenced start", || {
        !h.store.fences_of(Write::Start).is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(h.store.fences_of(Write::Start)[0], Some(stale_lease()));
    let b = h.backfill().await;
    assert_eq!((b.state, b.ranges.len()), (BackfillState::Pending, 0));
    assert!(h.store.done().is_empty());
    h.stop().await;
}

/// A newer leader fenced the writer right before a retry reason was recorded: it is not.
#[tokio::test(start_paused = true)]
async fn a_fenced_retry_reason_is_not_recorded() {
    let h = start(
        config(),
        10,
        |w| w.probe = Err("schema_mismatch"),
        |_| {},
        None,
    )
    .await;
    *h.store.takeover_at.lock().unwrap() = Some((Write::NoteError, Arc::clone(&h.emits.lost)));
    until("the fenced note_error", || {
        !h.store.fences_of(Write::NoteError).is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        h.store.fences_of(Write::NoteError),
        [Some(stale_lease())],
        "the lease is seen to be gone from then on"
    );
    let b = h.backfill().await;
    assert_eq!((b.state, b.error), (BackfillState::Pending, None));
    h.stop().await;
}

/// The first throttle record, written before the scheduler's loop, waits for a lock: a stop does
/// not wait for it.
#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_the_first_throttle_record() {
    let h = start_with(
        config(),
        10,
        |_| {},
        |_| {},
        None,
        |s| {
            s.hold_throttle
                .store(true, std::sync::atomic::Ordering::SeqCst);
        },
    )
    .await;
    until("the first record", || {
        !h.store.fences_of(Write::Throttle).is_empty()
    })
    .await;
    assert!(h.store.fences_of(Write::Start).is_empty(), "still waiting");
    tokio::time::timeout(Duration::from_secs(60), h.stop())
        .await
        .expect("the manager stops");
}

/// The fence of the harness's emitter.
fn stale_lease() -> WriterLease {
    WriterLease {
        writer: "backfill:src".into(),
        epoch: 7,
    }
}

/// Single mode (no lease): progress is recorded unfenced.
#[tokio::test(start_paused = true)]
async fn single_mode_progress_is_unfenced() {
    let h = start(
        config(),
        10,
        |_| {},
        |e| e.single.store(true, std::sync::atomic::Ordering::SeqCst),
        None,
    )
    .await;
    h.until_state(BackfillState::Completed).await;
    let fences = h.store.write_fences.lock().unwrap().clone();
    assert!(fences.iter().any(|(w, _)| *w == Write::Start));
    assert!(fences.iter().any(|(w, _)| *w == Write::ChunkDone));
    assert!(
        fences.iter().all(|(_, fence)| fence.is_none()),
        "{fences:?}"
    );
    h.stop().await;
}

/// Single mode (no lease): the failure is recorded unfenced, as before.
#[tokio::test(start_paused = true)]
async fn single_mode_fail_is_unfenced() {
    let h = start(
        config(),
        10,
        |w| w.script.extend(std::iter::repeat_n(Script::Decode, 6)),
        |e| e.single.store(true, std::sync::atomic::Ordering::SeqCst),
        None,
    )
    .await;
    h.until_state(BackfillState::Failed).await;
    assert_eq!(*h.store.fences.lock().unwrap(), [None]);
    h.stop().await;
}

/// Keys evicted by a partial update the chunk's snapshot did not see, read again.
mod followups {
    use super::*;

    fn one_pending() -> BackfillConfig {
        BackfillConfig {
            max_pending_chunks: 1,
            ..config()
        }
    }

    fn followup(k: i64, attempts: u32) -> FollowUp {
        FollowUp {
            key: cursor(k),
            attempts,
        }
    }

    fn followups(m: &walle_telemetry::testing::Snapshot, outcome: &str) -> Option<f64> {
        m.counter(
            "walle.backfill.followups",
            &[("source", SOURCE), ("table", "t"), ("outcome", outcome)],
        )
    }

    #[tokio::test(start_paused = true)]
    async fn refetch_keys_are_persisted_with_the_chunk_that_evicted_them() {
        let h = start(
            config(),
            10,
            |w| {
                w.script
                    .push_back(Script::StreamPartial { key: 1, xid: 25 })
            },
            |_| {},
            None,
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        let done = h.store.done();
        assert_eq!(
            done[0].cursor,
            Some(cursor(5)),
            "the cursor moves past key 1"
        );
        assert_eq!((done[0].rows, done[0].evicted), (4, 1));
        assert_eq!(done[0].requeue, vec![followup(1, 1)]);
        assert!(done[0].settled.is_empty());
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn followup_chunk_runs_before_the_next_keyset_chunk_and_settles() {
        let h = start(
            one_pending(),
            10,
            |w| {
                w.script
                    .push_back(Script::StreamPartial { key: 1, xid: 25 })
            },
            |_| {},
            None,
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(
            h.fake.scopes(),
            vec![
                Scope::After(None),
                Scope::Keys(vec![1]),
                Scope::After(Some(5)),
                Scope::After(Some(10)),
            ]
        );
        let done = h.store.done();
        assert_eq!(
            done[1],
            ChunkDone {
                cursor: None,
                rows: 1,
                evicted: 0,
                last: false,
                requeue: Vec::new(),
                settled: vec![cursor(1)],
                gave_up: 0,
                gave_up_keys: Vec::new(),
            }
        );
        assert_eq!((b.rows, b.evicted, b.gave_up), (10, 1, 0));
        assert!(b.ranges[0].followups.is_empty());
        h.stop().await;
    }

    /// k1 is evicted by a partial update, its follow-up chunk is evicted by another, and the
    /// second follow-up chunk lands: after both stream changes, which its snapshot saw.
    #[tokio::test(start_paused = true)]
    async fn followup_reevicted_key_keeps_order() {
        let h = start(
            one_pending(),
            10,
            |w| {
                w.script.extend([
                    Script::StreamPartial { key: 1, xid: 25 },
                    Script::StreamPartial { key: 1, xid: 26 },
                ]);
            },
            |_| {},
            None,
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        let k1: Vec<(String, Vec<i64>)> = h
            .emits
            .dispatches()
            .into_iter()
            .filter(|(_, _, keys)| keys.contains(&1))
            .map(|(w, _, keys)| (w, keys))
            .collect();
        assert_eq!(
            k1,
            vec![
                ("reader".to_owned(), vec![1]),
                ("reader".to_owned(), vec![1]),
                ("backfill:src".to_owned(), vec![1]),
            ]
        );
        let done = h.store.done();
        assert_eq!(done[1].requeue, vec![followup(1, 2)]);
        assert!(done[1].settled.is_empty());
        assert_eq!(done[2].settled, vec![cursor(1)]);
        assert_eq!((b.rows, b.gave_up), (10, 0));
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn followup_gives_up_after_three_attempts() {
        let capture = MetricsCapture::new();
        let h = start(
            one_pending(),
            10,
            |w| {
                w.script.extend([
                    Script::StreamPartial { key: 1, xid: 25 },
                    Script::StreamPartial { key: 1, xid: 26 },
                    Script::StreamPartial { key: 1, xid: 27 },
                ]);
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.gave_up, 1);
        assert_eq!(b.rows, 9, "key 1 only ever came from the stream");
        let done = h.store.done();
        assert_eq!(done[2].gave_up, 1);
        assert_eq!(done[2].gave_up_keys, vec![cursor(1)]);
        assert_eq!(b.gave_up_keys, vec![cursor(1)]);
        assert_eq!(done[2].settled, vec![cursor(1)]);
        assert!(done[2].requeue.is_empty());
        assert!(
            h.emits
                .chunks()
                .iter()
                .all(|(_, _, keys)| !keys.contains(&1))
        );
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(followups(&m, "queued"), Some(1.0));
        assert_eq!(followups(&m, "requeued"), Some(1.0));
        assert_eq!(followups(&m, "gave_up"), Some(1.0));
        assert_eq!(followups(&m, "emitted"), None);
    }

    const GAVE_UP_LOG: &str = "gave up re-reading keys evicted by partial updates after";

    /// The give-up is logged and metered only once the store recorded it: a refused `chunk_done`
    /// does neither, and the redo that follows (the script is spent, so the key lands) does not
    /// either.
    #[tokio::test(start_paused = true)]
    async fn gave_up_is_logged_and_metered_only_after_chunk_done_succeeds() {
        let log = walle_testkit::logs::Capture::start();
        let capture = MetricsCapture::new();
        let h = start_with(
            one_pending(),
            10,
            |w| {
                w.script.extend([
                    Script::StreamPartial { key: 1, xid: 25 },
                    Script::StreamPartial { key: 1, xid: 26 },
                    Script::StreamPartial { key: 1, xid: 27 },
                ]);
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
            |store| {
                store
                    .fail_next_gave_up
                    .store(true, std::sync::atomic::Ordering::SeqCst)
            },
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert!(
            h.store.done().iter().any(|d| d.gave_up == 1),
            "the refused chunk_done was attempted"
        );
        assert_eq!(b.gave_up, 0, "the store never recorded it");
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(followups(&m, "gave_up"), None);
        assert!(!log.text().contains(GAVE_UP_LOG), "{}", log.text());
    }

    /// The counterpart: when the store records the give-up, one WARN counts the keys. It names
    /// the backfill, not the keys: they are row data, shown only by status and the API (with
    /// `data:read`).
    #[tokio::test(start_paused = true)]
    async fn gave_up_key_is_logged_when_recorded() {
        let log = walle_testkit::logs::Capture::start();
        let h = start(
            one_pending(),
            10,
            |w| {
                w.script.extend([
                    Script::StreamPartial { key: 1, xid: 25 },
                    Script::StreamPartial { key: 1, xid: 26 },
                    Script::StreamPartial { key: 1, xid: 27 },
                ]);
            },
            |_| {},
            None,
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.gave_up, 1);
        h.stop().await;
        let text = log.text();
        assert_eq!(text.matches(GAVE_UP_LOG).count(), 1, "{text}");
        let line = text.lines().find(|l| l.contains(GAVE_UP_LOG)).unwrap();
        assert!(
            line.contains("keys=1") && line.contains("backfill="),
            "{line}"
        );
        assert!(!line.contains("key="), "{line}");
    }

    #[tokio::test(start_paused = true)]
    async fn absent_followup_key_settles() {
        let capture = MetricsCapture::new();
        let h = start(
            one_pending(),
            10,
            |w| {
                w.script
                    .extend([Script::StreamPartial { key: 1, xid: 25 }, Script::Remove(1)]);
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        let done = h.store.done();
        assert_eq!(done[1].cursor, None);
        assert_eq!(done[1].rows, 0);
        assert_eq!(done[1].settled, vec![cursor(1)]);
        assert_eq!((b.rows, b.gave_up), (9, 0));
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(followups(&m, "absent"), Some(1.0));
        assert_eq!(followups(&m, "emitted"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn followup_respects_the_filter() {
        let h = start(
            one_pending(),
            10,
            |w| {
                w.backfill_filter = Some("v > 0");
                w.script
                    .push_back(Script::StreamPartial { key: 1, xid: 25 });
            },
            |_| {},
            None,
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        let scopes = h.fake.world().scopes.clone();
        assert_eq!(
            scopes[1],
            (Scope::Keys(vec![1]), Some("v > 0".to_owned())),
            "{scopes:?}"
        );
        h.stop().await;
    }

    /// A reader restart picks up the persisted follow-ups and reads them before resuming the
    /// keyset scan at the cursor.
    #[tokio::test(start_paused = true)]
    async fn persisted_followups_are_read_on_resume() {
        let h = start(one_pending(), 10, |w| w.seeded = false, |_| {}, None).await;
        h.store
            .start(
                &h.id,
                None,
                StartPlan {
                    key_source: KeySource::PrimaryKey,
                    key_columns: Vec::new(),
                    ranges: vec![RangeSpec {
                        no: 0,
                        lo: None,
                        hi: None,
                    }],
                },
                None,
            )
            .await
            .unwrap();
        h.store
            .chunk_done(
                &h.id,
                0,
                ChunkDone {
                    cursor: Some(cursor(5)),
                    rows: 4,
                    evicted: 1,
                    last: false,
                    requeue: vec![followup(1, 1)],
                    settled: Vec::new(),
                    gave_up: 0,
                    gave_up_keys: Vec::new(),
                },
                None,
            )
            .await
            .unwrap();
        h.seeded.replace(&[]);
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(
            h.fake.scopes(),
            vec![
                Scope::Keys(vec![1]),
                Scope::After(Some(5)),
                Scope::After(Some(10)),
            ]
        );
        assert_eq!(b.rows, 10);
        h.stop().await;
    }
}

fn range(no: u32, lo: Option<i64>, hi: Option<i64>) -> RangeSpec {
    RangeSpec {
        no,
        lo: lo.map(|k| k.to_string()),
        hi: hi.map(|k| k.to_string()),
    }
}

/// The probe plans with the backfill's own parallelism, else the config's, capped at 64; a
/// backfill with a stored plan plans nothing.
#[tokio::test(start_paused = true)]
async fn ranges_are_planned_with_the_backfill_parallelism_else_the_config() {
    let config = BackfillConfig {
        parallelism: 3,
        min_rows_per_range: 1_000,
        ..config()
    };
    let h = start(config.clone(), 3, |_| {}, |_| {}, None).await;
    h.until_state(BackfillState::Completed).await;
    assert_eq!(
        h.fake.world().range_requests,
        [RangeRequest {
            parallelism: 3,
            min_rows_per_range: 1_000,
        }]
    );
    h.stop().await;

    for (asked, planned) in [(Some(5), 5), (Some(1_000), 64), (Some(0), 1)] {
        let h = start(
            config.clone(),
            3,
            |w| w.backfill_parallelism = asked,
            |_| {},
            None,
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        assert_eq!(
            h.fake.world().range_requests[0].parallelism,
            planned,
            "{asked:?}"
        );
        h.stop().await;
    }

    // Resumed with a stored plan: the probe is asked for one range, and the stored plan stays.
    let h = start(config, 10, |w| w.seeded = false, |_| {}, None).await;
    h.store
        .start(
            &h.id,
            None,
            StartPlan {
                key_source: KeySource::PrimaryKey,
                key_columns: vec!["id".into()],
                ranges: vec![range(0, None, Some(6)), range(1, Some(6), None)],
            },
            None,
        )
        .await
        .unwrap();
    h.seeded.replace(&[]);
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(h.fake.world().range_requests[0].parallelism, 1);
    assert_eq!(b.ranges.len(), 2);
    assert_eq!(b.rows, 10);
    h.stop().await;
}

/// A plan of several ranges is stored. Read with parallelism 1 (e.g. a plan stored under a
/// higher one), its ranges are read one after another, each keyset read bounded by its range,
/// every key exactly once and in order.
#[tokio::test(start_paused = true)]
async fn planned_ranges_are_stored_and_read_one_after_another() {
    let plan = vec![
        range(0, None, Some(5)),
        range(1, Some(5), Some(9)),
        range(2, Some(9), None),
    ];
    let h = start(
        BackfillConfig {
            parallelism: 1,
            ..config()
        },
        12,
        |w| w.plan = plan.clone(),
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    let specs: Vec<RangeSpec> = b.ranges.iter().map(|r| r.spec.clone()).collect();
    assert_eq!(specs, plan, "the planned ranges are stored");
    assert!(b.ranges.iter().all(RangeState::is_settled));
    assert_eq!(
        b.ranges.iter().map(|r| r.rows).collect::<Vec<_>>(),
        [4, 4, 4]
    );
    assert_eq!(b.rows, 12);
    let keys: Vec<i64> = h
        .emits
        .chunks()
        .into_iter()
        .flat_map(|(_, _, k)| k)
        .collect();
    assert_eq!(keys, (1..=12).collect::<Vec<_>>());
    // Range by range: no read of a range after a read of a later one.
    let read: Vec<u32> = h
        .fake
        .world()
        .read_ranges
        .iter()
        .map(|r| r.as_ref().expect("every read names its range").no)
        .collect();
    assert!(read.windows(2).all(|w| w[0] <= w[1]), "{read:?}");
    assert_eq!(read.first(), Some(&0));
    assert_eq!(read.last(), Some(&2));
    // Each range's keyset scan starts at its own beginning.
    let read_ranges = h.fake.world().read_ranges.clone();
    let starts: Vec<(u32, Option<i64>)> = read_ranges
        .iter()
        .zip(h.fake.reads())
        .map(|(r, (after, _))| (r.as_ref().unwrap().no, after))
        .collect();
    for no in 0..3 {
        assert_eq!(
            starts.iter().find(|(n, _)| *n == no).map(|(_, a)| *a),
            Some(None),
            "range {no} starts with no bound: {starts:?}"
        );
    }
    h.stop().await;
}

/// A resume reads only the ranges not yet settled, each from its own cursor.
#[tokio::test(start_paused = true)]
async fn resume_reads_only_unsettled_ranges_from_their_cursors() {
    let h = start(config(), 12, |w| w.seeded = false, |_| {}, None).await;
    h.store
        .start(
            &h.id,
            None,
            StartPlan {
                key_source: KeySource::PrimaryKey,
                key_columns: vec!["id".into()],
                ranges: vec![
                    range(0, None, Some(5)),
                    range(1, Some(5), Some(9)),
                    range(2, Some(9), None),
                ],
            },
            None,
        )
        .await
        .unwrap();
    let done = |key: i64, rows: u64, last: bool| ChunkDone {
        cursor: Some(cursor(key)),
        rows,
        evicted: 0,
        last,
        requeue: Vec::new(),
        settled: Vec::new(),
        gave_up: 0,
        gave_up_keys: Vec::new(),
    };
    h.store
        .chunk_done(&h.id, 0, done(4, 4, true), None)
        .await
        .unwrap();
    h.store
        .chunk_done(&h.id, 2, done(10, 2, false), None)
        .await
        .unwrap();
    h.seeded.replace(&[]);
    let b = h.until_state(BackfillState::Completed).await;
    let read_ranges = h.fake.world().read_ranges.clone();
    let reads: Vec<(u32, Option<i64>)> = read_ranges
        .iter()
        .zip(h.fake.reads())
        .map(|(r, (after, _))| (r.as_ref().unwrap().no, after))
        .collect();
    assert_eq!(reads, [(1, None), (2, Some(10))]);
    let keys: Vec<i64> = h
        .emits
        .chunks()
        .into_iter()
        .flat_map(|(_, _, k)| k)
        .collect();
    assert_eq!(keys, [5, 6, 7, 8, 11, 12]);
    assert_eq!(b.rows, 12);
    h.stop().await;
}

/// An abandoned follow-up chunk is redone like any chunk: its keys stay in the follow-up set,
/// with no attempt added.
#[tokio::test(start_paused = true)]
async fn abandoned_followup_is_redone_with_its_keys_kept_and_no_attempt_added() {
    let h = start(
        BackfillConfig {
            max_pending_chunks: 1,
            ..config()
        },
        10,
        |w| {
            w.script.extend([
                Script::StreamPartial { key: 1, xid: 25 },
                // The follow-up chunk: xmin 5 is below the history floor 10.
                Script::Snapshot("5:20:"),
            ]);
        },
        |_| {},
        None,
    )
    .await;
    let b = h.until_state(BackfillState::Completed).await;
    assert_eq!(
        h.fake.scopes(),
        vec![
            Scope::After(None),
            Scope::Keys(vec![1]),
            Scope::Keys(vec![1]),
            Scope::After(Some(5)),
            Scope::After(Some(10)),
        ]
    );
    let done = h.store.done();
    assert_eq!(
        done[0].requeue,
        vec![FollowUp {
            key: cursor(1),
            attempts: 1
        }]
    );
    // The redone follow-up settles the key; nothing requeued (no attempt added) or given up.
    assert_eq!(done[1].cursor, None);
    assert_eq!(done[1].settled, vec![cursor(1)]);
    assert!(done[1].requeue.is_empty());
    assert_eq!(done[1].gave_up, 0);
    assert_eq!((b.rows, b.gave_up), (10, 0));
    h.stop().await;
}

/// Several key ranges of one table read at once, within the source's connection budget.
mod parallel {
    use super::*;

    /// Four ranges of keys `1..=40`, ten keys each.
    fn four_ranges() -> Vec<RangeSpec> {
        vec![
            range(0, None, Some(11)),
            range(1, Some(11), Some(21)),
            range(2, Some(21), Some(31)),
            range(3, Some(31), None),
        ]
    }

    fn two_ranges() -> Vec<RangeSpec> {
        vec![range(0, None, Some(11)), range(1, Some(11), None)]
    }

    fn parallel(parallelism: u32, max_connections: u32) -> BackfillConfig {
        BackfillConfig {
            parallelism,
            max_connections,
            ..config()
        }
    }

    /// Every chunk key of range `no`, in dispatch order.
    fn keys_of(h: &Harness, lo: i64, hi: i64) -> Vec<i64> {
        h.emits
            .chunks()
            .into_iter()
            .flat_map(|(_, _, k)| k)
            .filter(|k| (lo..hi).contains(k))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn ranges_read_concurrently_up_to_max_connections() {
        let h = start(
            parallel(4, 2),
            40,
            |w| {
                w.plan = four_ranges();
                w.read_delay = Duration::from_millis(100);
            },
            |_| {},
            None,
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.rows, 40);
        let (most_reading, most_connections) = {
            let world = h.fake.world();
            (world.most_reading, world.most_connections)
        };
        assert_eq!(most_reading, 2, "two permits: two reads at once");
        // The chunk reads (two at most) and the manager's own connection.
        assert!(most_connections <= 3, "{most_connections}");
        // Every range read, each from its own beginning, each key once and in order.
        let reads = h.fake.range_reads();
        for no in 0..4 {
            assert!(reads.contains(&(no, None)), "range {no}: {reads:?}");
        }
        for (lo, hi) in [(1, 11), (11, 21), (21, 31), (31, 41)] {
            assert_eq!(keys_of(&h, lo, hi), (lo..hi).collect::<Vec<_>>());
        }
        h.stop().await;
    }

    /// Range 0's chunk is abandoned and redone while range 1 has a chunk dispatched and held:
    /// range 1's pending chunks are neither dropped nor read again, and its cursor keeps moving.
    #[tokio::test(start_paused = true)]
    async fn range_redo_leaves_other_ranges_alone() {
        let mut held = None;
        let h = start(
            parallel(2, 2),
            20,
            |w| {
                w.plan = two_ranges();
                w.range_script
                    .insert(0, VecDeque::from([Script::Snapshot("5:20:")]));
            },
            |e| held = Some(e.hold(11)),
            None,
        )
        .await;
        until("range 0 redone, range 1's first chunk held", || {
            h.fake
                .range_reads()
                .iter()
                .filter(|r| **r == (0, None))
                .count()
                == 2
                && h.emits.chunks().iter().any(|(_, _, k)| k.contains(&11))
        })
        .await;
        let reads = h.fake.range_reads();
        let redo = reads.iter().rposition(|r| *r == (0, None)).unwrap();
        let range1 = reads.iter().position(|r| *r == (1, None)).unwrap();
        assert!(range1 < redo, "range 1 read while range 0 redid: {reads:?}");
        until("range 0 settled while range 1 is held", || {
            h.store.done_of(0).last().is_some_and(|d| d.last)
        })
        .await;
        assert!(h.store.done_of(1).is_empty());
        held.take().unwrap().send(()).unwrap();
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.rows, 20);
        let reads = h.fake.range_reads();
        let range1: Vec<Option<i64>> = reads
            .iter()
            .filter(|(no, _)| *no == 1)
            .map(|(_, a)| *a)
            .collect();
        assert_eq!(range1, [None, Some(15), Some(20)], "{reads:?}");
        assert_eq!(keys_of(&h, 11, 21), (11..21).collect::<Vec<_>>());
        assert_eq!(keys_of(&h, 1, 11), (1..11).collect::<Vec<_>>());
        let cursors: Vec<_> = h.store.done_of(1).into_iter().map(|d| d.cursor).collect();
        assert_eq!(
            cursors,
            [Some(cursor(15)), Some(cursor(20)), Some(cursor(20))]
        );
        h.stop().await;
    }

    /// A chunk waiting for the stream frontier holds no source connection: with one permit,
    /// both ranges read their pending chunks though none is ever dispatched.
    #[tokio::test(start_paused = true)]
    async fn waiting_chunk_releases_its_permit() {
        let h = start(
            BackfillConfig {
                max_pending_chunks: 2,
                ..parallel(2, 1)
            },
            20,
            |w| {
                w.plan = two_ranges();
                w.slot = Some(0);
            },
            |_| {},
            None,
        )
        .await;
        until("four reads", || h.fake.range_reads().len() == 4).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        let mut reads = h.fake.range_reads();
        reads.sort();
        assert_eq!(reads, [(0, None), (0, Some(5)), (1, None), (1, Some(15))]);
        assert!(h.emits.dispatches().is_empty());
        assert_eq!(h.fake.world().most_reading, 1);
        h.stop().await;
    }

    /// Each range's cursor moves over its own durable prefix: range 0's held first chunk keeps
    /// its cursor back while range 1's moves on.
    #[tokio::test(start_paused = true)]
    async fn cursor_per_range_moves_over_its_own_durable_prefix() {
        let mut held = None;
        let h = start(
            parallel(2, 2),
            20,
            |w| w.plan = two_ranges(),
            |e| held = Some(e.hold(1)),
            None,
        )
        .await;
        until("range 1 settled", || {
            h.store.done_of(1).last().is_some_and(|d| d.last)
        })
        .await;
        assert!(h.store.done_of(0).is_empty(), "{:?}", h.store.done_of(0));
        assert_eq!(h.backfill().await.state, BackfillState::Running);
        held.take().unwrap().send(()).unwrap();
        let b = h.until_state(BackfillState::Completed).await;
        let cursors: Vec<_> = h.store.done_of(0).into_iter().map(|d| d.cursor).collect();
        assert_eq!(
            cursors,
            [Some(cursor(5)), Some(cursor(10)), Some(cursor(10))]
        );
        assert_eq!(b.rows, 20);
        h.stop().await;
    }

    /// Once the lease is gone, no range records a cursor or a failure, and every range stops:
    /// the table task ends (here the scheduler, which a lost lease does not stop in this
    /// harness, picks the backfill up again: a second probe).
    #[tokio::test(start_paused = true)]
    async fn lease_loss_stops_every_range_without_writes() {
        let (mut held0, mut held1) = (None, None);
        let h = start(
            parallel(2, 2),
            20,
            |w| w.plan = two_ranges(),
            |e| {
                held0 = Some(e.hold(1));
                held1 = Some(e.hold(11));
            },
            None,
        )
        .await;
        until("both ranges dispatched", || {
            let chunks = h.emits.chunks();
            [1, 11]
                .iter()
                .all(|k| chunks.iter().any(|(_, _, keys)| keys.contains(k)))
        })
        .await;
        h.emits
            .lost
            .store(true, std::sync::atomic::Ordering::SeqCst);
        held0.take().unwrap().send(()).unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        held1.take().unwrap().send(()).unwrap();
        until("the table task ended", || h.fake.world().probed.len() >= 2).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(h.store.done().is_empty(), "{:?}", h.store.done());
        assert!(h.store.fences.lock().unwrap().is_empty());
        let b = h.backfill().await;
        assert_eq!((b.state, b.error), (BackfillState::Running, None));
        assert!(b.ranges.iter().all(|r| r.cursor.is_none()));
        h.stop().await;
    }

    /// A cancel closes the windows of every range's pending chunks: none is dispatched.
    #[tokio::test(start_paused = true)]
    async fn cancel_closes_every_range_window() {
        let h = start(
            parallel(2, 2),
            20,
            |w| {
                w.plan = two_ranges();
                w.slot = Some(0);
            },
            |_| {},
            None,
        )
        .await;
        until("both ranges pending", || h.fake.range_reads().len() == 4).await;
        assert_eq!(h.reconciler.open_windows(), 4);
        h.store.cancel(&h.id).await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        h.fake.world().slot = Some(u64::MAX);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(h.reconciler.open_windows(), 0);
        assert!(h.emits.dispatches().is_empty());
        assert_eq!(h.backfill().await.state, BackfillState::Cancelled);
        h.stop().await;
    }

    /// `fail` from one range fails the backfill and stops the others.
    #[tokio::test(start_paused = true)]
    async fn failing_range_fails_the_backfill_and_stops_the_others() {
        let h = start(
            parallel(2, 2),
            20,
            |w| {
                w.plan = two_ranges();
                w.range_script
                    .insert(0, std::iter::repeat_n(Script::Decode, 6).collect());
                // Range 1 never gets past the frontier.
                w.slot = Some(0);
            },
            |_| {},
            None,
        )
        .await;
        let b = h.until_state(BackfillState::Failed).await;
        assert!(
            b.error.as_deref().unwrap().contains("after 5 retries"),
            "{b:?}"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(h.reconciler.open_windows(), 0);
        assert!(h.emits.dispatches().is_empty());
        h.stop().await;
    }

    /// The chunk instruments carry `range` when the backfill has more than one range; the
    /// active-range gauge counts the ranges being read.
    #[tokio::test(start_paused = true)]
    async fn multi_range_metrics_carry_the_range() {
        let capture = MetricsCapture::new();
        let h = start(
            parallel(2, 2),
            20,
            |w| w.plan = two_ranges(),
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        h.stop().await;
        let m = capture.collect().await;
        for no in ["0", "1"] {
            assert_eq!(
                m.counter(
                    "walle.backfill.rows",
                    &[("source", SOURCE), ("table", "t"), ("range", no)]
                ),
                Some(10.0),
                "{no}"
            );
        }
        assert_eq!(
            m.gauge("walle.backfill.ranges.active", &[("source", SOURCE)]),
            Some(0.0)
        );
    }

    /// One range: the instruments carry no `range`.
    #[tokio::test(start_paused = true)]
    async fn single_range_metrics_carry_no_range() {
        let capture = MetricsCapture::new();
        let h = start(
            config(),
            10,
            |_| {},
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(
            m.counter("walle.backfill.rows", &[("source", SOURCE), ("table", "t")]),
            Some(10.0)
        );
        assert_eq!(
            m.counter(
                "walle.backfill.rows",
                &[("source", SOURCE), ("table", "t"), ("range", "0")]
            ),
            None
        );
    }
}

/// The read permits: a lowered limit takes effect as held permits come back, a raised one at
/// once, and idle connections never outnumber the limit.
#[tokio::test(start_paused = true)]
async fn read_permits_follow_their_limit() {
    let fake = Fake::default();
    let permits = ReadPermits::new(Arc::new(fake.clone()), 2);
    let mut a = permits.acquire().await;
    let mut b = permits.acquire().await;
    assert_eq!(permits.semaphore.available_permits(), 0);
    let (ca, cb) = (a.conn().await.unwrap(), b.conn().await.unwrap());
    assert_eq!(fake.world().connections, 2);
    permits.set_limit(1);
    a.put_back(ca);
    drop(a);
    assert_eq!(permits.semaphore.available_permits(), 0, "forgotten");
    b.put_back(cb);
    drop(b);
    assert_eq!(permits.semaphore.available_permits(), 1);
    assert_eq!(
        fake.world().connections,
        1,
        "one idle connection at limit 1"
    );
    permits.set_limit(3);
    assert_eq!(permits.semaphore.available_permits(), 3);
    // An idle connection is reused, not reopened.
    let mut c = permits.acquire().await;
    let conn = c.conn().await.unwrap();
    assert_eq!(fake.world().most_connections, 2);
    drop(conn);
    drop(c);
    assert_eq!(
        fake.world().connections,
        0,
        "a taken connection not put back is closed"
    );
    permits.clear_idle();
    // Lowered while nothing is held: at once.
    permits.set_limit(1);
    assert_eq!(permits.semaphore.available_permits(), 1);
}

/// Ruling R7: a permit coming back while the limit is lowered is released or forgotten under the
/// limit's lock, so a `set_limit` between deciding and releasing cannot record a debt for a
/// permit that is then released anyway (one read too many until the next one comes back).
#[tokio::test]
async fn a_lowered_limit_never_over_admits_while_a_permit_comes_back() {
    let permits = Arc::new(ReadPermits::new(Arc::new(Fake::default()), 2));
    let a = permits.acquire().await;
    let b = permits.acquire().await;
    let lowering: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
    {
        let permits = Arc::clone(&permits);
        let lowering = Arc::clone(&lowering);
        BEFORE_RELEASE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                // Another thread lowers the limit right as `a` comes back, and gets as far as it
                // can before `a` is released.
                let thread = std::thread::spawn(move || permits.set_limit(1));
                std::thread::sleep(Duration::from_millis(50));
                *lowering.lock().unwrap() = Some(thread);
            }));
        });
    }
    drop(a);
    lowering.lock().unwrap().take().unwrap().join().unwrap();
    assert_eq!(
        permits.semaphore.available_permits(),
        0,
        "limit 1 with `b` held: no permit to hand out"
    );
    drop(b);
    assert_eq!(permits.semaphore.available_permits(), 1);
}

/// The throttle in the manager: it sets the read limit from the signals every interval, records
/// each change of state, and cancels the chunk reads a waiting session is blocked by.
mod throttle {
    use super::*;
    use walle_core::backfill::ThrottleMode;
    use walle_core::emit::{BlockMap, Blocked};

    fn throttled(max_connections: u32) -> BackfillConfig {
        BackfillConfig {
            parallelism: 4,
            max_connections,
            throttle: ThrottleConfig {
                interval: Duration::from_secs(1),
                max_slot_lag: Some(1000),
                ..ThrottleConfig::default()
            },
            ..config()
        }
    }

    /// Four ranges of keys `1..=40`, ten keys each.
    fn four_ranges() -> Vec<RangeSpec> {
        vec![
            range(0, None, Some(11)),
            range(1, Some(11), Some(21)),
            range(2, Some(21), Some(31)),
            range(3, Some(31), None),
        ]
    }

    fn views(h: &Harness) -> Vec<(ThrottleMode, Vec<String>, u32)> {
        h.store
            .throttles
            .lock()
            .unwrap()
            .iter()
            .map(|v| (v.state, v.reasons.clone(), v.limit))
            .collect()
    }

    fn reads_started(h: &Harness) -> usize {
        h.fake.world().limits.len()
    }

    /// With the default throttle, an idle healthy source runs its backfill at the full limit
    /// and records that once.
    #[tokio::test(start_paused = true)]
    async fn idle_healthy_source_is_not_throttled() {
        let capture = MetricsCapture::new();
        let h = start(
            config(),
            20,
            |_| {},
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        assert!(config().throttle.enabled, "on by default");
        h.until_state(BackfillState::Completed).await;
        // Past a few intervals.
        tokio::time::sleep(Duration::from_secs(12)).await;
        assert!(
            !h.fake.world().signal_requests.is_empty(),
            "the signals were read"
        );
        assert_eq!(views(&h), [(ThrottleMode::Running, Vec::new(), 4)]);
        h.stop().await;
        let m = capture.collect().await;
        let source = [("source", SOURCE)];
        assert_eq!(m.gauge("walle.backfill.throttle.limit", &source), Some(4.0));
        assert_eq!(m.gauge("walle.backfill.throttle.state", &source), Some(0.0));
        assert_eq!(m.counter("walle.backfill.throttle.events", &source), None);
        assert_eq!(
            m.counter("walle.backfill.throttle.signal_unavailable", &source),
            None
        );
    }

    /// A slot lag over its limit halves the reads every interval down to a pause, during which no
    /// read starts; once it is gone they come back one at a time.
    #[tokio::test(start_paused = true)]
    async fn slot_lag_halves_the_reads_then_pauses_and_recovers() {
        let capture = MetricsCapture::new();
        let h = start(
            throttled(4),
            400,
            |w| {
                w.plan = four_ranges();
                w.read_delay = Duration::from_millis(300);
                w.signals.slot_lag = Some(5000);
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        until("paused", || {
            views(&h)
                .iter()
                .any(|(state, _, _)| *state == ThrottleMode::Paused)
        })
        .await;
        // The first record is the manager's start.
        assert_eq!(views(&h)[0], (ThrottleMode::Running, Vec::new(), 4));
        let lowered: Vec<_> = views(&h).into_iter().skip(1).take(3).collect();
        let lag = vec!["slot_lag".to_owned()];
        assert_eq!(
            lowered,
            [
                (ThrottleMode::Throttled, lag.clone(), 2),
                (ThrottleMode::Throttled, lag.clone(), 1),
                (ThrottleMode::Paused, lag.clone(), 0),
            ]
        );
        // Reads in flight end; no new one starts while paused.
        until("no read running", || h.fake.world().reading == 0).await;
        let started = reads_started(&h);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(reads_started(&h), started, "paused");
        assert_ne!(h.backfill().await.state, BackfillState::Completed);

        h.fake.world().signals.slot_lag = Some(0);
        until("running again", || {
            views(&h).last().map(|v| v.0) == Some(ThrottleMode::Running)
        })
        .await;
        assert_ne!(
            h.backfill().await.state,
            BackfillState::Completed,
            "recovered while reading"
        );
        let recovered: Vec<u32> = views(&h).iter().skip(4).map(|v| v.2).collect();
        assert_eq!(recovered, [1, 2, 3, 4], "one more read per interval");
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.rows, 400);
        h.stop().await;
        let m = capture.collect().await;
        assert!(
            m.counter(
                "walle.backfill.throttle.events",
                &[("source", SOURCE), ("signal", "slot_lag")]
            )
            .is_some_and(|n| n >= 3.0)
        );
        assert_eq!(
            m.gauge("walle.backfill.throttle.limit", &[("source", SOURCE)]),
            Some(4.0)
        );
    }

    /// The source blocked by `discard: block` pauses the reads until the block lifts.
    #[tokio::test(start_paused = true)]
    async fn blocked_source_pauses_reads_until_unblocked() {
        let h = start(
            throttled(2),
            40,
            |w| {
                w.plan = four_ranges();
                w.read_delay = Duration::from_millis(300);
            },
            |_| {},
            None,
        )
        .await;
        let blocked: BlockMap = [(
            SourceId::from(SOURCE),
            Blocked {
                pipelines: vec!["p".into()],
                reasons: Vec::new(),
            },
        )]
        .into();
        h.block.send_replace(blocked);
        until("paused", || {
            views(&h).get(1).cloned()
                == Some((ThrottleMode::Paused, vec!["log_blocked".to_owned()], 0))
        })
        .await;
        until("no read running", || h.fake.world().reading == 0).await;
        let started = reads_started(&h);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(reads_started(&h), started, "paused while blocked");

        h.block.send_replace(BlockMap::new());
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.rows, 40);
        assert_eq!(
            views(&h).last().cloned(),
            Some((ThrottleMode::Running, Vec::new(), 2)),
            "back to where it was"
        );
        h.stop().await;
    }

    /// A session waiting on a lock a chunk read holds cancels that read (its connection is
    /// closed, not kept) and pauses the reads for one interval; the chunk is read again after
    /// its backoff, with no row lost or doubled.
    #[tokio::test(start_paused = true)]
    async fn waiting_ddl_cancels_the_blocking_chunk_read() {
        let capture = MetricsCapture::new();
        let h = start(
            throttled(4),
            10,
            |w| {
                w.read_delay = Duration::from_secs(20);
                w.ddl_waits = 1;
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.rows, 10);
        let starts = h.fake.world().read_starts.clone();
        // Three chunks (5, 5 and the empty last one) and the cancelled first one.
        assert_eq!(starts.len(), 4, "{starts:?}");
        assert!(
            starts[1] - starts[0] < Duration::from_secs(5),
            "cancelled within an interval and redone after its backoff, not after its 20 s: {:?}",
            starts[1] - starts[0]
        );
        let firsts = h
            .fake
            .reads()
            .into_iter()
            .filter(|(after, _)| after.is_none())
            .count();
        assert_eq!(firsts, 1, "the cancelled read returned nothing");
        let keys: Vec<i64> = h
            .emits
            .chunks()
            .into_iter()
            .flat_map(|(_, _, k)| k)
            .collect();
        assert_eq!(keys, (1..=10).collect::<Vec<_>>());
        assert!(
            views(&h).contains(&(ThrottleMode::Paused, vec!["ddl_waiting".to_owned()], 0)),
            "{:?}",
            views(&h)
        );
        assert_eq!(views(&h).last().map(|v| v.0), Some(ThrottleMode::Running));
        assert_eq!(
            h.fake.world().connections,
            1,
            "only the manager's own once done"
        );
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(
            m.counter(
                "walle.backfill.chunks",
                &[
                    ("source", SOURCE),
                    ("table", "t"),
                    ("outcome", "abandoned"),
                    ("reason", "yield_to_ddl")
                ]
            ),
            Some(1.0)
        );
        assert_eq!(
            m.counter(
                "walle.backfill.throttle.events",
                &[("source", SOURCE), ("signal", "ddl_waiting")]
            ),
            Some(1.0)
        );
    }

    /// Off, a waiting session cancels nothing.
    #[tokio::test(start_paused = true)]
    async fn yield_to_ddl_off_cancels_nothing() {
        let mut config = throttled(4);
        config.throttle.yield_to_ddl = false;
        let h = start(
            config,
            10,
            |w| {
                w.read_delay = Duration::from_secs(3);
                w.ddl_waits = 100;
            },
            |_| {},
            None,
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        assert_eq!(h.fake.world().read_starts.len(), 3, "nothing cancelled");
        h.stop().await;
    }

    /// The throttle at its full limit leaves `max_rows_per_second` a hard cap.
    #[tokio::test(start_paused = true)]
    async fn max_rows_per_second_still_caps() {
        let h = start(
            BackfillConfig {
                max_rows_per_second: Some(10),
                ..throttled(4)
            },
            100,
            |_| {},
            |_| {},
            None,
        )
        .await;
        until("eight reads", || h.fake.reads().len() >= 8).await;
        let mut at: Vec<Instant> = h.fake.reads().iter().map(|(_, at)| *at).collect();
        at.sort();
        for pair in at.windows(2) {
            assert!(pair[1] - pair[0] >= Duration::from_millis(500), "{at:?}");
        }
        assert!(
            views(&h)
                .iter()
                .all(|(state, _, _)| *state == ThrottleMode::Running)
        );
        h.stop().await;
    }

    /// A configured signal the role cannot read is counted every interval, logged once, and
    /// never throttles; one that is not configured is not counted.
    #[tokio::test(start_paused = true)]
    async fn hidden_signals_are_counted_not_throttled() {
        let capture = MetricsCapture::new();
        let mut config = throttled(4);
        config.throttle.max_active_backends = Some(1);
        let h = start(
            config,
            40,
            |w| {
                w.plan = four_ranges();
                w.read_delay = Duration::from_secs(1);
                w.signals.active_backends = None;
                w.signals.longest_query = None;
                w.signals.hidden = vec!["active_backends", "query_age"];
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        assert_eq!(views(&h), [(ThrottleMode::Running, Vec::new(), 4)]);
        let polls = h.fake.world().signal_requests.len() as f64;
        h.stop().await;
        let m = capture.collect().await;
        let hidden = |signal| {
            m.counter(
                "walle.backfill.throttle.signal_unavailable",
                &[("source", SOURCE), ("signal", signal)],
            )
        };
        assert_eq!(hidden("active_backends"), Some(polls));
        assert_eq!(hidden("query_age"), None, "not configured");
    }

    /// Disabled (and not yielding), nothing is read and the reads run at `max_connections`;
    /// the start still records `Running`.
    #[tokio::test(start_paused = true)]
    async fn disabled_throttle_reads_no_signal() {
        let mut config = throttled(4);
        config.throttle.enabled = false;
        config.throttle.yield_to_ddl = false;
        let h = start(
            config,
            10,
            |w| w.signals.slot_lag = Some(1 << 40),
            |_| {},
            None,
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        assert!(h.fake.world().signal_requests.is_empty());
        assert_eq!(views(&h), [(ThrottleMode::Running, Vec::new(), 4)]);
        h.stop().await;
    }

    /// Disabled, the throttle adapts nothing (a huge slot lag never lowers the reads) and reads
    /// no load signal, but a waiting session still cancels the read it is blocked by.
    #[tokio::test(start_paused = true)]
    async fn disabled_throttle_still_yields_to_ddl() {
        let capture = MetricsCapture::new();
        let mut config = throttled(4);
        config.throttle.enabled = false;
        assert!(config.throttle.yield_to_ddl, "on by default");
        let h = start(
            config,
            10,
            |w| {
                w.read_delay = Duration::from_secs(20);
                w.ddl_waits = 1;
                w.signals.slot_lag = Some(1 << 40);
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        let b = h.until_state(BackfillState::Completed).await;
        assert_eq!(b.rows, 10);
        let (starts, loads) = {
            let world = h.fake.world();
            (world.read_starts.clone(), world.signal_loads.clone())
        };
        assert_eq!(
            starts.len(),
            4,
            "the first chunk was cancelled and read again"
        );
        assert!(starts[1] - starts[0] < Duration::from_secs(5));
        assert!(
            !loads.is_empty() && loads.iter().all(|load| !load),
            "{loads:?}"
        );
        let limits: Vec<u32> = views(&h).iter().map(|v| v.2).collect();
        assert!(
            limits.iter().all(|&l| l == 0 || l == 4),
            "only the yield's pause, never a throttle: {:?}",
            views(&h)
        );
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(
            m.counter(
                "walle.backfill.chunks",
                &[
                    ("source", SOURCE),
                    ("table", "t"),
                    ("outcome", "abandoned"),
                    ("reason", "yield_to_ddl")
                ]
            ),
            Some(1.0)
        );
        assert_eq!(
            m.counter(
                "walle.backfill.throttle.events",
                &[("source", SOURCE), ("signal", "slot_lag")]
            ),
            None
        );
    }

    /// A read seen blocking that has ended by the time the signals come back is not confused
    /// with the next read on its (pooled) connection, which holds no lock anyone waits on.
    #[tokio::test(start_paused = true)]
    async fn only_the_read_seen_blocking_is_cancelled() {
        let capture = MetricsCapture::new();
        let h = start(
            throttled(4),
            2000,
            |w| {
                w.read_delay = Duration::from_millis(33);
                w.signal_delay = Duration::from_millis(901);
                w.ddl_waits = 1;
            },
            |_| {},
            Some(BackfillMetrics::new(&capture.meter())),
        )
        .await;
        h.until_state(BackfillState::Completed).await;
        let world_ddl_waits = h.fake.world().ddl_waits;
        assert_eq!(world_ddl_waits, 0, "a waiting session was reported");
        assert_eq!(
            h.fake.world().read_starts.len(),
            401,
            "no read was cancelled (400 chunks and the empty last one)"
        );
        h.stop().await;
        let m = capture.collect().await;
        assert_eq!(
            m.counter(
                "walle.backfill.chunks",
                &[
                    ("source", SOURCE),
                    ("table", "t"),
                    ("outcome", "abandoned"),
                    ("reason", "yield_to_ddl")
                ]
            ),
            None
        );
    }

    /// A record left by an earlier leader (stopped while paused) is replaced when the manager
    /// starts, even with no backfill running.
    #[tokio::test(start_paused = true)]
    async fn a_stale_throttle_record_is_replaced_at_start() {
        let h = start(throttled(4), 10, |w| w.seeded = false, |_| {}, None).await;
        h.store
            .inner
            .record_throttle(
                &SourceId::from(SOURCE),
                &ThrottleState::Paused {
                    reasons: vec!["slot_lag"],
                }
                .view(0, 4),
                None,
            )
            .await
            .unwrap();
        until("replaced", || !views(&h).is_empty()).await;
        let recorded = h
            .store
            .throttle(&SourceId::from(SOURCE))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (recorded.state, recorded.limit, recorded.max),
            (ThrottleMode::Running, 4, 4)
        );
        assert_eq!(
            h.backfill().await.state,
            BackfillState::Pending,
            "no backfill ran"
        );
        h.stop().await;
    }
}
