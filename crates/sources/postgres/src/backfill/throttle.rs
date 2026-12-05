//! Adaptive throttling of a source's backfill reads (D11–D13).
//!
//! Every [`ThrottleConfig::interval`] while backfills run, the manager reads the signals
//! ([`Signals`]): one read-only query on its own source connection ([`SIGNALS_SQL`]), one
//! `usage()` of walle's log ([`LogBacklog`]) and the source's block state. The [`Controller`]
//! turns them into how many chunk reads may hold a source connection at once (the
//! [`ReadPermits`](super::manager::ReadPermits) limit), AIMD style:
//!
//! - the source blocked by `discard: block` pauses the reads (limit 0): an append cannot land, so
//!   a snapshot taken now is wasted load;
//! - with `yield_to_ddl`, a session waiting on a lock a chunk read holds pauses the reads for one
//!   interval, and the manager cancels those reads (its own connections only);
//! - any signal over its limit halves the limit (0 pauses);
//! - every signal under 80 % of its limit adds one, up to `max_connections`.
//!
//! Once a block or a yield is over, the limit goes back to where it was before it. A signal the
//! source role cannot see is unavailable ([`None`]), never zero: it neither throttles nor holds
//! back a recovery. `max_rows_per_second` stays a hard ceiling on top of all this.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::PgConnection;
use walle_core::SourceId;
use walle_core::backfill::{ThrottleMode, ThrottleView};
use walle_core::log::LogError;
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, BacklogState, LogRetention, LogUsage, evaluate_backlogs,
    evaluate_unconsumed,
};

/// How a source's backfill reads are throttled (`sources[].backfill.throttle`).
#[derive(Debug, Clone, PartialEq)]
pub struct ThrottleConfig {
    /// Off: reads run at `max_connections` and no load signal is read. Yielding to DDL is a
    /// setting of its own ([`Self::yield_to_ddl`]) and works either way.
    pub enabled: bool,
    /// How often the signals are read while backfills run.
    pub interval: Duration,
    /// The most bytes of WAL walle's slot may be behind (`pg_current_wal_lsn() -
    /// confirmed_flush_lsn`).
    pub max_slot_lag: Option<u64>,
    /// The most active client backends of the source database, walle's own excluded.
    pub max_active_backends: Option<u32>,
    /// The most sessions of the source database waiting on a lock.
    pub max_lock_waiters: Option<u32>,
    /// The longest an active client query (not walle's) may have run.
    pub max_query_age: Option<Duration>,
    /// The fullest backlog of the source's `discard: block` pipelines, as a fraction of its
    /// limit (1.0 blocks the source).
    pub max_log_backlog: Option<f64>,
    /// The most replay lag of a physical standby (`pg_stat_replication.replay_lag`).
    pub max_replay_lag: Option<Duration>,
    /// Cancel walle's own chunk read when another session waits on a lock it holds (e.g. an
    /// `ALTER TABLE`), and pause the reads for one interval. Independent of [`Self::enabled`]:
    /// with the throttle off, the signal query then looks only for the waiting sessions.
    pub yield_to_ddl: bool,
}

impl Default for ThrottleConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval: Duration::from_secs(5),
            max_slot_lag: Some(1024 * 1024 * 1024),
            max_active_backends: None,
            max_lock_waiters: Some(5),
            max_query_age: None,
            max_log_backlog: Some(0.5),
            max_replay_lag: None,
            yield_to_ddl: true,
        }
    }
}

/// What one interval measured; `None` is unavailable (not configured to be read, hidden by the
/// role's privileges, or no reading at all), never zero.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Signals {
    pub slot_lag: Option<u64>,
    pub active_backends: Option<u32>,
    pub lock_waiters: Option<u32>,
    pub longest_query: Option<Duration>,
    pub replay_lag: Option<Duration>,
    pub log_backlog: Option<f64>,
    pub log_blocked: bool,
    /// The backend pids of walle's chunk reads that another session waits on.
    pub ddl_waiting_on: Vec<i32>,
}

/// The names signals go by in reasons, metrics and logs.
pub(crate) mod signal {
    pub const SLOT_LAG: &str = "slot_lag";
    pub const ACTIVE_BACKENDS: &str = "active_backends";
    pub const LOCK_WAITERS: &str = "lock_waiters";
    pub const QUERY_AGE: &str = "query_age";
    pub const REPLAY_LAG: &str = "replay_lag";
    pub const LOG_BACKLOG: &str = "log_backlog";
    pub const LOG_BLOCKED: &str = "log_blocked";
    pub const DDL_WAITING: &str = "ddl_waiting";
}

/// How the reads run after a step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThrottleState {
    Running,
    Throttled { reasons: Vec<&'static str> },
    Paused { reasons: Vec<&'static str> },
}

impl ThrottleState {
    pub fn mode(&self) -> ThrottleMode {
        match self {
            Self::Running => ThrottleMode::Running,
            Self::Throttled { .. } => ThrottleMode::Throttled,
            Self::Paused { .. } => ThrottleMode::Paused,
        }
    }

    /// `walle.backfill.throttle.state`: 0 running, 1 throttled, 2 paused.
    pub fn code(&self) -> i64 {
        match self {
            Self::Running => 0,
            Self::Throttled { .. } => 1,
            Self::Paused { .. } => 2,
        }
    }

    pub fn reasons(&self) -> &[&'static str] {
        match self {
            Self::Running => &[],
            Self::Throttled { reasons } | Self::Paused { reasons } => reasons,
        }
    }

    /// The record of this state at `limit` of `max` (`updated_at` is the store's).
    pub fn view(&self, limit: u32, max: u32) -> ThrottleView {
        ThrottleView {
            state: self.mode(),
            reasons: self.reasons().iter().map(|r| (*r).to_owned()).collect(),
            limit,
            max,
            updated_at: 0,
        }
    }
}

/// What the throttle asks of the source in one interval.
#[derive(Debug, Clone, Copy)]
pub struct SignalRequest<'a> {
    /// walle's apply slot.
    pub slot: &'a str,
    /// The backend pids of the chunk reads running now, to find the ones another session waits
    /// on; empty without `yield_to_ddl` (then `pg_blocking_pids` is not called).
    pub chunk_pids: &'a [i32],
    /// Read the load signals (the throttle is enabled); without it only the waiting sessions
    /// are looked for, and every other signal is `None`.
    pub load: bool,
    /// Read the standbys' replay lag (`max_replay_lag` is set); needs `load`.
    pub replay_lag: bool,
}

/// The source's part of [`Signals`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SourceSignals {
    pub slot_lag: Option<u64>,
    pub active_backends: Option<u32>,
    pub lock_waiters: Option<u32>,
    pub longest_query: Option<Duration>,
    pub replay_lag: Option<Duration>,
    pub ddl_waiting_on: Vec<i32>,
    /// The signals the role's privileges hide (rows of `pg_stat_activity` or
    /// `pg_stat_replication` it may not read): `None` above, and counted as unavailable.
    pub hidden: Vec<&'static str>,
}

/// The throttle's one source query: catalog and statistics reads only.
///
/// - `$1`: walle's slot; `$2`: the chunk reads' backend pids (`pg_blocking_pids` runs only when
///   it is not empty); `$3`: read the replay lag; `$4`: read the load signals (all but the
///   waiting sessions).
/// - Sessions are those of the source database, but this one. `pg_stat_activity` rows another
///   role owns read `<insufficient privilege>` without `pg_read_all_stats` (`pg_monitor`): then
///   the active backends and the longest query are hidden. Lock waiters come from `pg_locks`,
///   which every role reads.
/// - Without those privileges every `pg_stat_replication` row but its pid is NULL: the replay
///   lag is hidden then. Walsenders of logical slots (walle's own stream among them) are not
///   standbys and are left out.
pub const SIGNALS_SQL: &str = "\
with act as (
    select pid, state, backend_type, application_name, query_start, query
    from pg_catalog.pg_stat_activity
    where $4 and datname = pg_catalog.current_database() and pid <> pg_catalog.pg_backend_pid()
), client as (
    select query_start from act
    where backend_type = 'client backend' and state = 'active'
      and application_name is distinct from 'walle_backfill'
), waiting as (
    select distinct l.pid from pg_catalog.pg_locks l
    where not l.granted and l.pid is not null and l.pid <> all($2::int4[])
), standby as (
    select replay_lag, state from pg_catalog.pg_stat_replication
    where $3 and $4 and pid not in (select active_pid from pg_catalog.pg_replication_slots
                             where slot_type = 'logical' and active_pid is not null)
)
select
    (select greatest(0::numeric, (case when pg_catalog.pg_is_in_recovery()
                                       then pg_catalog.pg_last_wal_replay_lsn()
                                       else pg_catalog.pg_current_wal_lsn() end
                                  - s.confirmed_flush_lsn))::int8
     from pg_catalog.pg_replication_slots s
     where $4 and s.slot_name = $1 and s.database = pg_catalog.current_database()),
    (select count(*) from act where query = '<insufficient privilege>')::int8,
    (select count(*) from client)::int8,
    (select extract(epoch from pg_catalog.now() - min(query_start)) from client)::float8,
    (select count(*) from waiting w join act a on a.pid = w.pid where $4)::int8,
    (select count(*) from standby where state is null)::int8,
    (select extract(epoch from max(replay_lag)) from standby)::float8,
    (select coalesce(array_agg(distinct b), '{}') from waiting w,
            lateral pg_catalog.unnest(pg_catalog.pg_blocking_pids(w.pid)) b
     where pg_catalog.cardinality($2::int4[]) > 0 and b = any($2::int4[]))::int4[]";

/// Reads [`SourceSignals`] with [`SIGNALS_SQL`].
pub async fn read_signals(
    conn: &mut PgConnection,
    req: SignalRequest<'_>,
) -> Result<SourceSignals, sqlx::Error> {
    type Row = (
        Option<i64>,
        i64,
        i64,
        Option<f64>,
        i64,
        i64,
        Option<f64>,
        Vec<i32>,
    );
    let (slot_lag, hidden_sessions, active, longest, waiters, hidden_standbys, replay, ddl): Row =
        sqlx::query_as(SIGNALS_SQL)
            .bind(req.slot)
            .bind(req.chunk_pids)
            .bind(req.replay_lag && req.load)
            .bind(req.load)
            .fetch_one(conn)
            .await?;
    let seconds = |s: f64| Duration::try_from_secs_f64(s.max(0.0)).ok();
    let count = |n: i64| u32::try_from(n.max(0)).unwrap_or(u32::MAX);
    if !req.load {
        return Ok(SourceSignals {
            ddl_waiting_on: ddl,
            ..SourceSignals::default()
        });
    }
    let mut signals = SourceSignals {
        slot_lag: slot_lag.map(|lag| lag.max(0) as u64),
        active_backends: Some(count(active)),
        lock_waiters: Some(count(waiters)),
        // No active client query is none running for long.
        longest_query: Some(longest.and_then(seconds).unwrap_or_default()),
        replay_lag: None,
        ddl_waiting_on: ddl,
        hidden: Vec::new(),
    };
    if hidden_sessions > 0 {
        signals.active_backends = None;
        signals.longest_query = None;
        signals.hidden.push(signal::ACTIVE_BACKENDS);
        signals.hidden.push(signal::QUERY_AGE);
    }
    if req.replay_lag {
        if hidden_standbys > 0 {
            signals.hidden.push(signal::REPLAY_LAG);
        } else {
            // No standby, or one caught up (`replay_lag` NULL once it is idle): no lag.
            signals.replay_lag = Some(replay.and_then(seconds).unwrap_or_default());
        }
    }
    Ok(signals)
}

/// walle's own backlog of one source: how full its namespace is against the `discard: block`
/// limits that would stop its reader.
#[async_trait]
pub trait LogBacklog: Send + Sync {
    /// The fullest `discard: block` backlog of `source` as a fraction of its limit (1.0 blocks
    /// the source), over its pipelines' groups and, if no pipeline reads the namespace, the
    /// namespace itself; `None` when none of them has a `block` limit.
    async fn fraction(&self, source: &SourceId) -> Result<Option<f64>, LogError>;
}

/// The limits of a consumer group's backlog by group id; the empty id is `log.backlog`.
pub type GroupLimits = Arc<dyn Fn(&str) -> BacklogLimits + Send + Sync>;

/// [`LogBacklog`] from [`LogRetention::usage`] (one system-DB query) and the config's limits.
pub struct RetentionBacklog {
    log: Arc<dyn LogRetention>,
    limits: GroupLimits,
    /// The source of each configured pipeline (its group id); other groups are not judged.
    pipeline_sources: BTreeMap<String, SourceId>,
}

impl RetentionBacklog {
    pub fn new(
        log: Arc<dyn LogRetention>,
        limits: GroupLimits,
        pipeline_sources: BTreeMap<String, SourceId>,
    ) -> Self {
        Self {
            log,
            limits,
            pipeline_sources,
        }
    }
}

/// How full `state`'s namespace part is against `limits`: the largest of its parts over their
/// limits; `None` with no limit, or one that never blocks.
fn block_fraction(state: &BacklogState, limits: &BacklogLimits) -> Option<f64> {
    if limits.discard != BacklogDiscard::Block {
        return None;
    }
    let parts = [
        limits
            .max_bytes
            .map(|max| state.block_bytes as f64 / max.max(1) as f64),
        limits
            .max_messages
            .map(|max| state.block_entries as f64 / max.max(1) as f64),
        limits.max_age.map(|max| {
            state.block_age.unwrap_or_default().as_secs_f64() / max.as_secs_f64().max(1e-9)
        }),
    ];
    parts.into_iter().flatten().reduce(f64::max)
}

/// [`LogBacklog::fraction`] of `source` from one `usage` reading.
fn backlog_fraction(
    usage: &LogUsage,
    limits: &GroupLimits,
    pipeline_sources: &BTreeMap<String, SourceId>,
    source: &SourceId,
) -> Option<f64> {
    let groups = evaluate_backlogs(usage, &**limits, &|group| {
        pipeline_sources.get(group).cloned()
    })
    .into_iter()
    .filter(|s| pipeline_sources.contains_key(&s.group))
    .map(|s| {
        let group_limits = limits(&s.group);
        (s, group_limits)
    });
    let default = limits("");
    let unconsumed = evaluate_unconsumed(usage, &default)
        .into_iter()
        .map(|s| (s, default));
    groups
        .chain(unconsumed)
        .filter(|(s, _)| s.source.as_ref() == Some(source))
        .filter_map(|(s, limits)| block_fraction(&s, &limits))
        .reduce(f64::max)
}

#[async_trait]
impl LogBacklog for RetentionBacklog {
    async fn fraction(&self, source: &SourceId) -> Result<Option<f64>, LogError> {
        let usage = self.log.usage().await?;
        Ok(backlog_fraction(
            &usage,
            &self.limits,
            &self.pipeline_sources,
            source,
        ))
    }
}

/// The AIMD controller of one source's concurrent chunk reads.
pub(crate) struct Controller {
    max: u32,
    limit: u32,
    /// The limit before a block or a yield paused the reads, restored once it is over.
    resume: Option<u32>,
    /// The signals that last throttled the reads; kept while the limit recovers.
    reasons: Vec<&'static str>,
    /// The signals that lowered or paused the reads in the last step.
    acted: Vec<&'static str>,
}

/// One signal's reading against its limit, as fractions of it: `None` when it is not configured
/// or not read.
fn ratios(s: &Signals, cfg: &ThrottleConfig) -> [(&'static str, Option<f64>); 6] {
    fn ratio(value: Option<f64>, limit: Option<f64>) -> Option<f64> {
        let limit = limit?;
        let value = value?;
        Some(if limit > 0.0 {
            value / limit
        } else {
            f64::INFINITY
        })
    }
    let secs = |d: Option<Duration>| d.map(|d| d.as_secs_f64());
    [
        (
            signal::SLOT_LAG,
            ratio(
                s.slot_lag.map(|v| v as f64),
                cfg.max_slot_lag.map(|v| v as f64),
            ),
        ),
        (
            signal::ACTIVE_BACKENDS,
            ratio(
                s.active_backends.map(f64::from),
                cfg.max_active_backends.map(f64::from),
            ),
        ),
        (
            signal::LOCK_WAITERS,
            ratio(
                s.lock_waiters.map(f64::from),
                cfg.max_lock_waiters.map(f64::from),
            ),
        ),
        (
            signal::QUERY_AGE,
            ratio(secs(s.longest_query), secs(cfg.max_query_age)),
        ),
        (
            signal::REPLAY_LAG,
            ratio(secs(s.replay_lag), secs(cfg.max_replay_lag)),
        ),
        (
            signal::LOG_BACKLOG,
            ratio(s.log_backlog, cfg.max_log_backlog),
        ),
    ]
}

/// Under this fraction of its limit a signal lets the limit grow.
const RECOVER_BELOW: f64 = 0.8;

impl Controller {
    pub fn new(max: u32) -> Self {
        Self {
            max,
            limit: max,
            resume: None,
            reasons: Vec::new(),
            acted: Vec::new(),
        }
    }

    /// One interval: the limit of concurrent chunk reads from now on, and why.
    pub fn step(&mut self, s: &Signals, cfg: &ThrottleConfig) -> (u32, ThrottleState) {
        let mut gates = Vec::new();
        if s.log_blocked {
            gates.push(signal::LOG_BLOCKED);
        }
        if cfg.yield_to_ddl && !s.ddl_waiting_on.is_empty() {
            gates.push(signal::DDL_WAITING);
        }
        if !gates.is_empty() {
            self.resume.get_or_insert(self.limit);
            self.limit = 0;
            self.acted.clone_from(&gates);
            return (0, ThrottleState::Paused { reasons: gates });
        }
        if let Some(resume) = self.resume.take() {
            self.limit = resume;
        }
        let ratios = ratios(s, cfg);
        let over: Vec<&'static str> = ratios
            .iter()
            .filter(|(_, r)| r.is_some_and(|r| r > 1.0))
            .map(|(name, _)| *name)
            .collect();
        self.acted.clone_from(&over);
        if !over.is_empty() {
            self.limit /= 2;
            self.reasons = over;
        } else if ratios
            .iter()
            .all(|(_, r)| r.is_none_or(|r| r < RECOVER_BELOW))
        {
            self.limit = (self.limit + 1).min(self.max);
        }
        (self.limit, self.state())
    }

    fn state(&mut self) -> ThrottleState {
        if self.limit >= self.max {
            self.reasons.clear();
            return ThrottleState::Running;
        }
        let reasons = self.reasons.clone();
        if self.limit == 0 {
            ThrottleState::Paused { reasons }
        } else {
            ThrottleState::Throttled { reasons }
        }
    }

    /// Back to `max`, as when no backfill runs.
    pub fn reset(&mut self) {
        *self = Self::new(self.max);
    }

    pub fn max(&self) -> u32 {
        self.max
    }

    /// The signals that lowered or paused the reads in the last step (a block, a yield, or
    /// signals over their limits).
    pub fn acted(&self) -> &[&'static str] {
        &self.acted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: u32 = 4;

    fn cfg() -> ThrottleConfig {
        ThrottleConfig {
            max_slot_lag: Some(1000),
            max_lock_waiters: Some(10),
            max_log_backlog: Some(0.5),
            ..ThrottleConfig::default()
        }
    }

    /// Every configured signal read and well under its limit.
    fn healthy() -> Signals {
        Signals {
            slot_lag: Some(10),
            active_backends: Some(1),
            lock_waiters: Some(0),
            longest_query: Some(Duration::from_millis(5)),
            replay_lag: None,
            log_backlog: Some(0.0),
            log_blocked: false,
            ddl_waiting_on: Vec::new(),
        }
    }

    fn lagging() -> Signals {
        Signals {
            slot_lag: Some(5000),
            ..healthy()
        }
    }

    /// Steps `s` `n` times and returns the limits.
    fn steps(c: &mut Controller, s: &Signals, n: usize) -> Vec<u32> {
        (0..n).map(|_| c.step(s, &cfg()).0).collect()
    }

    #[test]
    fn healthy_signals_keep_running_at_max() {
        let mut c = Controller::new(MAX);
        for _ in 0..3 {
            assert_eq!(c.step(&healthy(), &cfg()), (MAX, ThrottleState::Running));
        }
        // An idle source with the defaults: nothing over, nothing read but the slot.
        let idle = Signals {
            slot_lag: Some(0),
            lock_waiters: Some(0),
            log_backlog: Some(0.0),
            ..Signals::default()
        };
        assert_eq!(
            c.step(&idle, &ThrottleConfig::default()),
            (MAX, ThrottleState::Running)
        );
    }

    #[test]
    fn blocked_log_pauses() {
        let mut c = Controller::new(MAX);
        let blocked = Signals {
            log_blocked: true,
            ..healthy()
        };
        assert_eq!(
            c.step(&blocked, &cfg()),
            (
                0,
                ThrottleState::Paused {
                    reasons: vec![signal::LOG_BLOCKED]
                }
            )
        );
        assert_eq!(c.step(&blocked, &cfg()).0, 0, "paused while blocked");
        // The block lifted: back where it was.
        assert_eq!(c.step(&healthy(), &cfg()), (MAX, ThrottleState::Running));

        // A block during a throttle comes back to the throttled limit, which then recovers.
        let mut c = Controller::new(MAX);
        assert_eq!(c.step(&lagging(), &cfg()).0, 2);
        assert_eq!(c.step(&blocked, &cfg()).0, 0);
        assert_eq!(steps(&mut c, &healthy(), 3), [3, 4, 4]);
    }

    #[test]
    fn over_limit_halves_then_recovers_additively() {
        let mut c = Controller::new(MAX);
        assert_eq!(steps(&mut c, &lagging(), 4), [2, 1, 0, 0]);
        assert_eq!(steps(&mut c, &healthy(), 5), [1, 2, 3, 4, 4]);

        // Between 80 % and the limit: held, neither halved nor raised.
        let mut c = Controller::new(MAX);
        assert_eq!(c.step(&lagging(), &cfg()).0, 2);
        let near = Signals {
            slot_lag: Some(900),
            ..healthy()
        };
        assert_eq!(steps(&mut c, &near, 3), [2, 2, 2]);
        // At the limit is not over it.
        let at = Signals {
            slot_lag: Some(1000),
            ..healthy()
        };
        assert_eq!(c.step(&at, &cfg()).0, 2);
        // Just under 80 %: recovers.
        let under = Signals {
            slot_lag: Some(799),
            ..healthy()
        };
        assert_eq!(steps(&mut c, &under, 2), [3, 4]);
    }

    #[test]
    fn unavailable_signal_is_ignored_not_zero() {
        let mut c = Controller::new(MAX);
        // Lock waiters configured but hidden: neither throttles nor blocks the recovery.
        let hidden = Signals {
            lock_waiters: None,
            ..healthy()
        };
        assert_eq!(c.step(&hidden, &cfg()), (MAX, ThrottleState::Running));
        let lagging_hidden = Signals {
            lock_waiters: None,
            ..lagging()
        };
        assert_eq!(
            c.step(&lagging_hidden, &cfg()),
            (
                2,
                ThrottleState::Throttled {
                    reasons: vec![signal::SLOT_LAG]
                }
            )
        );
        assert_eq!(steps(&mut c, &hidden, 2), [3, 4]);

        // A hidden signal is not read as zero: one under its limit holds a recovery back, an
        // unavailable one does not count either way.
        let mut c = Controller::new(MAX);
        c.step(&lagging(), &cfg());
        let near_and_hidden = Signals {
            slot_lag: Some(900),
            lock_waiters: None,
            ..healthy()
        };
        assert_eq!(steps(&mut c, &near_and_hidden, 2), [2, 2]);

        // Nothing readable at all: no signal says to slow down, so the reads run.
        let mut c = Controller::new(MAX);
        assert_eq!(
            c.step(&Signals::default(), &cfg()),
            (MAX, ThrottleState::Running)
        );
    }

    #[test]
    fn state_reasons_name_the_signals() {
        let cfg = ThrottleConfig {
            max_slot_lag: Some(1000),
            max_active_backends: Some(10),
            max_lock_waiters: Some(5),
            max_query_age: Some(Duration::from_secs(60)),
            max_log_backlog: Some(0.5),
            max_replay_lag: Some(Duration::from_secs(10)),
            ..ThrottleConfig::default()
        };
        let all_over = Signals {
            slot_lag: Some(2000),
            active_backends: Some(11),
            lock_waiters: Some(6),
            longest_query: Some(Duration::from_secs(61)),
            replay_lag: Some(Duration::from_secs(11)),
            log_backlog: Some(0.6),
            log_blocked: false,
            ddl_waiting_on: Vec::new(),
        };
        let mut c = Controller::new(MAX);
        let (limit, state) = c.step(&all_over, &cfg);
        assert_eq!(limit, 2);
        assert_eq!(
            state,
            ThrottleState::Throttled {
                reasons: vec![
                    signal::SLOT_LAG,
                    signal::ACTIVE_BACKENDS,
                    signal::LOCK_WAITERS,
                    signal::QUERY_AGE,
                    signal::REPLAY_LAG,
                    signal::LOG_BACKLOG,
                ]
            }
        );
        let one = Signals {
            lock_waiters: Some(6),
            ..healthy()
        };
        assert_eq!(
            c.step(&one, &cfg).1,
            ThrottleState::Throttled {
                reasons: vec![signal::LOCK_WAITERS]
            }
        );
        let (limit, state) = c.step(&one, &cfg);
        assert_eq!(
            (limit, state),
            (
                0,
                ThrottleState::Paused {
                    reasons: vec![signal::LOCK_WAITERS]
                }
            )
        );
        // While it recovers, the state keeps the reasons that throttled it.
        assert_eq!(
            c.step(&healthy(), &cfg),
            (
                1,
                ThrottleState::Throttled {
                    reasons: vec![signal::LOCK_WAITERS]
                }
            )
        );
        let view = c.step(&healthy(), &cfg).1.view(2, MAX);
        assert_eq!(view.state, ThrottleMode::Throttled);
        assert_eq!(view.reasons, ["lock_waiters"]);
        assert_eq!(
            c.step(&healthy(), &cfg).1,
            ThrottleState::Throttled {
                reasons: vec![signal::LOCK_WAITERS]
            }
        );
        assert_eq!(c.step(&healthy(), &cfg), (MAX, ThrottleState::Running));
        // A signal that is not configured never throttles, whatever it reads.
        let unconfigured = Signals {
            active_backends: Some(10_000),
            ..healthy()
        };
        assert_eq!(
            Controller::new(MAX).step(&unconfigured, &ThrottleConfig::default()),
            (MAX, ThrottleState::Running)
        );
    }

    #[test]
    fn waiting_ddl_pauses_for_one_interval() {
        let mut c = Controller::new(MAX);
        c.step(&lagging(), &cfg());
        let ddl = Signals {
            ddl_waiting_on: vec![42],
            ..healthy()
        };
        assert_eq!(
            c.step(&ddl, &cfg()),
            (
                0,
                ThrottleState::Paused {
                    reasons: vec![signal::DDL_WAITING]
                }
            )
        );
        // Back to the limit before the yield, then the recovery goes on.
        assert_eq!(c.step(&healthy(), &cfg()).0, 3);
        // Off: a waiting session changes nothing.
        let off = ThrottleConfig {
            yield_to_ddl: false,
            ..cfg()
        };
        assert_eq!(
            Controller::new(MAX).step(&ddl, &off),
            (MAX, ThrottleState::Running)
        );
    }

    mod backlog {
        use walle_core::log::{Offset, SHARED_NAMESPACE};
        use walle_core::retention::{GroupUsage, PartitionUsage};

        use super::super::*;

        fn partition(namespace: &str, end: u64, bytes: u64) -> PartitionUsage {
            PartitionUsage {
                namespace: namespace.into(),
                partition: 0,
                physical: 0,
                start: Offset(0),
                end: Offset(end),
                bytes,
                oldest: Some(0),
            }
        }

        fn group(name: &str, namespace: &str, entries: u64, bytes: u64) -> GroupUsage {
            GroupUsage {
                group: name.into(),
                namespace: Some(namespace.into()),
                partition: 0,
                committed: Offset(0),
                floor: None,
                entries,
                shared_entries: 0,
                bytes,
                oldest: Some(0),
            }
        }

        fn limits(block_bytes: u64) -> GroupLimits {
            Arc::new(move |group: &str| BacklogLimits {
                max_messages: None,
                max_bytes: Some(block_bytes),
                max_age: None,
                discard: if group == "keeps_old" {
                    BacklogDiscard::Old
                } else {
                    BacklogDiscard::Block
                },
            })
        }

        /// The fullest `block` pipeline of the source, against its own limit; `discard: old`
        /// pipelines, other sources' and unknown groups do not count.
        #[test]
        fn fraction_is_the_fullest_block_pipeline_of_the_source() {
            let usage = LogUsage {
                now: 0,
                partitions: vec![
                    partition(SHARED_NAMESPACE, 0, 0),
                    partition("src", 100, 1000),
                    partition("other", 100, 1000),
                ],
                groups: vec![
                    group("slow", "src", 50, 300),
                    group("fast", "src", 10, 100),
                    group("keeps_old", "src", 100, 900),
                    group("elsewhere", "other", 100, 990),
                    group("gone", "src", 100, 999),
                ],
            };
            let sources: BTreeMap<String, SourceId> = [
                ("slow", "src"),
                ("fast", "src"),
                ("keeps_old", "src"),
                ("elsewhere", "other"),
            ]
            .into_iter()
            .map(|(g, s)| (g.to_owned(), SourceId::from(s)))
            .collect();
            let src = SourceId::from("src");
            let fraction = backlog_fraction(&usage, &limits(1000), &sources, &src);
            assert_eq!(fraction, Some(0.3));
            assert_eq!(
                backlog_fraction(&usage, &limits(1000), &sources, &SourceId::from("other")),
                Some(0.99)
            );
            // No block limit: no signal.
            let unlimited: GroupLimits = Arc::new(|_: &str| BacklogLimits::default());
            assert_eq!(backlog_fraction(&usage, &unlimited, &sources, &src), None);
        }

        /// A namespace no pipeline reads is held to `log.backlog` (the empty group's limits).
        #[test]
        fn unconsumed_namespace_counts_against_the_default_limits() {
            let usage = LogUsage {
                now: 0,
                partitions: vec![partition(SHARED_NAMESPACE, 0, 0), partition("src", 10, 250)],
                groups: Vec::new(),
            };
            assert_eq!(
                backlog_fraction(
                    &usage,
                    &limits(1000),
                    &BTreeMap::new(),
                    &SourceId::from("src")
                ),
                Some(0.25)
            );
        }
    }
}
