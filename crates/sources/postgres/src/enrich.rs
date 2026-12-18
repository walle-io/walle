//! The Postgres [`Enricher`]: one read-only query per batch and enrichment (plan 16b, E2/E3).
//!
//! Each enrichment's query is wrapped as
//! `SELECT (q.<key>)::text, to_jsonb(q) FROM (<query>) AS q` and run with `$1` bound as `text[]`
//! (the batch's distinct join values in canonical text), inside `BEGIN READ ONLY` with
//! `SET LOCAL statement_timeout`, on a pool of its own (one per distinct DSN) whose sessions are
//! named `walle_enrich`. A query that tries to write fails and never commits.
//!
//! Pools are lazy: [`PgEnricher::new`] never touches the network. [`PgEnricher::prepare`] checks
//! every query (an invalid one is fatal, an unreachable database is not), and a lookup whose query
//! is not prepared yet prepares it first. Nothing a query returns is kept past its lookup (E1).

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use etl::config::{IntoConnectOptions, PgConnectionOptions};
use futures::TryStreamExt;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{
    AssertSqlSafe, Column, ConnectOptions, Connection, Either, Executor, PgConnection, PgPool,
    Postgres, Row, SqlSafeStr, SqlStr, Statement, Transaction, Type,
};
use walle_core::enrich::{EnrichError, EnrichErrorKind, Enricher};

use crate::backfill::chunk::quote_ident;

/// The `application_name` of every enrichment session.
const APPLICATION_NAME: &str = "walle_enrich";
/// The shortest a pool waits for a connection; a pool's wait is the largest `timeout` of the
/// enrichments sharing it, but no less than this (connecting can take a TLS handshake).
const MIN_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
/// At most one duplicate-key WARN per enrichment in this long.
const DUPLICATE_WARN_EVERY: Duration = Duration::from_secs(60);
/// SQLSTATE `query_canceled`: the statement timeout fired.
const QUERY_CANCELED: &str = "57014";
/// Added to a pool's acquire timeout and an enrichment's `timeout` to bound a whole lookup (or
/// prepare) client-side, so a database that stops answering mid-query cannot hold it forever.
const BOUND_SLACK: Duration = Duration::from_secs(1);

/// One enrichment, as the pipeline configures it.
#[derive(Clone)]
pub struct EnrichSpec {
    /// The enrichment's name, unique in its pipeline.
    pub name: String,
    /// The user's query, taking exactly one parameter, `$1` (a `text[]`).
    pub query: String,
    /// The result column whose text matches the join values.
    pub key: String,
    /// A `postgres://` URL, read like a source `connection`. Never shown.
    pub dsn: String,
    /// The `statement_timeout` of each lookup.
    pub timeout: Duration,
    /// The pool size; enrichments sharing a DSN share a pool sized by the largest.
    pub max_connections: u32,
}

// `query` can hold an interpolated secret and `dsn` is one: neither is printed.
impl fmt::Debug for EnrichSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnrichSpec")
            .field("name", &self.name)
            .field("key", &self.key)
            .field("timeout", &self.timeout)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

/// Why an enrichment's query could not be prepared.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnrichStartError {
    /// The query is invalid (syntax, unknown table or column, a type error, a parameter count
    /// other than 1, or no `key` column in its result): fatal.
    #[error("enrichment {enrichment}: {message}")]
    Invalid { enrichment: String, message: String },
    /// The database could not be reached (connect, TLS, auth, IO or pool timeout): retry.
    #[error("enrichment {enrichment}: cannot reach the database: {message}")]
    Unreachable { enrichment: String, message: String },
}

/// The read-only batched Postgres enricher of one process.
pub struct PgEnricher {
    entries: HashMap<String, Entry>,
}

struct Entry {
    name: String,
    query: String,
    key: String,
    /// The wrapped query, or why the enrichment cannot run at all (fatal at prepare).
    setup: Result<(PgPool, SqlStr), String>,
    /// `BEGIN READ ONLY; SET LOCAL statement_timeout = <ms>`, one round trip.
    begin: String,
    /// The client-side bound of one lookup, and of one prepare inside a lookup: the pool's
    /// acquire timeout + `timeout` + [`BOUND_SLACK`]. Past it the lookup fails with `Timeout`.
    bound: Duration,
    prepared: AtomicBool,
    last_duplicate_warn: Mutex<Option<Instant>>,
}

impl fmt::Debug for PgEnricher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.entries.keys().collect();
        names.sort();
        f.debug_struct("PgEnricher")
            .field("enrichments", &names)
            .finish()
    }
}

impl PgEnricher {
    /// One lazy pool per distinct DSN; connects on first use. Must run inside a Tokio runtime.
    pub fn new(specs: Vec<EnrichSpec>) -> PgEnricher {
        let mut sizing: HashMap<&str, (u32, Duration)> = HashMap::new();
        for spec in &specs {
            let size = sizing.entry(&spec.dsn).or_insert((1, MIN_ACQUIRE_TIMEOUT));
            size.0 = size.0.max(spec.max_connections);
            size.1 = size.1.max(spec.timeout);
        }
        let pools: HashMap<&str, Result<PgPool, String>> = sizing
            .iter()
            .map(|(dsn, &(max, acquire))| (*dsn, pool(dsn, max, acquire)))
            .collect();
        let entries = specs
            .iter()
            .map(|spec| {
                let setup = pools[spec.dsn.as_str()].clone().and_then(|pool| {
                    let key = quote_ident(&spec.key)
                        .ok_or_else(|| "key holds a NUL character".to_owned())?;
                    Ok((pool, wrap(&spec.query, &key)))
                });
                let ms = spec.timeout.as_millis().clamp(1, u128::from(u32::MAX));
                let entry = Entry {
                    name: spec.name.clone(),
                    query: spec.query.clone(),
                    key: spec.key.clone(),
                    setup,
                    begin: format!("BEGIN READ ONLY; SET LOCAL statement_timeout = {ms}"),
                    bound: sizing[spec.dsn.as_str()].1 + spec.timeout + BOUND_SLACK,
                    prepared: AtomicBool::new(false),
                    last_duplicate_warn: Mutex::new(None),
                };
                (spec.name.clone(), entry)
            })
            .collect();
        PgEnricher { entries }
    }

    /// [`Self::new`] with every pool at most `max_connections` (at least 1) whatever the specs
    /// ask, the queries, DSNs and timeouts unchanged: a second enricher whose lookups never
    /// take the connections of another on the same databases (the API's dry runs).
    pub fn capped(specs: Vec<EnrichSpec>, max_connections: u32) -> PgEnricher {
        PgEnricher::new(
            specs
                .into_iter()
                .map(|spec| EnrichSpec {
                    max_connections: spec.max_connections.min(max_connections.max(1)),
                    ..spec
                })
                .collect(),
        )
    }

    /// Prepares every query not prepared yet; idempotent. When several fail, an
    /// [`EnrichStartError::Invalid`] is returned before any `Unreachable`.
    pub async fn prepare(&self) -> Result<(), EnrichStartError> {
        let mut names: Vec<_> = self.entries.keys().collect();
        names.sort();
        let mut unreachable = None;
        for name in names {
            match self.entries[name].prepare().await {
                Ok(()) => {}
                Err(e @ EnrichStartError::Invalid { .. }) => return Err(e),
                Err(e) => {
                    unreachable.get_or_insert(e);
                }
            }
        }
        unreachable.map_or(Ok(()), Err)
    }

    /// Prepares every query not prepared yet, all at once, and reports each by enrichment name,
    /// sorted; idempotent. Unlike [`Self::prepare`] it never stops at the first failure, so a
    /// caller can report every enrichment. Each entry gets at most `limit`: one that takes longer
    /// (its database does not answer) is [`EnrichStartError::Unreachable`], so a slow DSN never
    /// hides another entry's result, and the whole call takes at most about `limit`.
    pub async fn prepare_each(
        &self,
        limit: Duration,
    ) -> Vec<(String, Result<(), EnrichStartError>)> {
        let mut names: Vec<&String> = self.entries.keys().collect();
        names.sort();
        let results = futures::future::join_all(names.iter().map(|name| async move {
            match tokio::time::timeout(limit, self.entries[*name].prepare()).await {
                Ok(result) => result,
                Err(_) => Err(EnrichStartError::Unreachable {
                    enrichment: (*name).clone(),
                    message: format!("no answer within {limit:?}"),
                }),
            }
        }))
        .await;
        names.into_iter().cloned().zip(results).collect()
    }

    /// Whether every query is prepared.
    pub fn ready(&self) -> bool {
        self.entries
            .values()
            .all(|e| e.prepared.load(Ordering::Acquire))
    }
}

#[async_trait]
impl Enricher for PgEnricher {
    async fn lookup(
        &self,
        name: &str,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
        let entry = self
            .entries
            .get(name)
            .ok_or_else(|| error(EnrichErrorKind::Query, format!("unknown enrichment {name}")))?;
        tokio::time::timeout(entry.bound, entry.prepare())
            .await
            .map_err(|_| entry.elapsed())?
            .map_err(|e| match e {
                EnrichStartError::Invalid { message, .. } => error(EnrichErrorKind::Query, message),
                EnrichStartError::Unreachable { message, .. } => {
                    error(EnrichErrorKind::Connect, message)
                }
            })?;
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        entry.lookup(keys).await
    }
}

/// The lazy pool for `dsn`, with etl's session settings as the source uses them.
fn pool(dsn: &str, max_connections: u32, acquire: Duration) -> Result<PgPool, String> {
    let config = crate::source::pg_connection(dsn).map_err(|e| e.to_string())?;
    let options = PgConnectionOptions::builder(APPLICATION_NAME).build();
    // Read-only by construction: describes run read-only too, and lookups still say
    // `BEGIN READ ONLY` explicitly.
    let connect: PgConnectOptions = config.with_db(Some(&options));
    // No statement logging: a slow lookup would otherwise WARN with the query's text, which can
    // hold an interpolated value.
    let connect = connect
        .options([("default_transaction_read_only", "on")])
        .disable_statement_logging();
    Ok(PgPoolOptions::new()
        .max_connections(max_connections.max(1))
        .acquire_timeout(acquire)
        // No ping per lookup; a connection that died while idle fails its BEGIN and the lookup
        // retries once on another (see `Entry::lookup`). So after a database restart, up to
        // `max_connections - 1` lookups can still fail with `Connect`, which is retryable.
        .test_before_acquire(false)
        .connect_lazy_with(connect))
}

/// `query` wrapped so each row reaches walle as its key's text and its `to_jsonb` object. The
/// newlines keep a trailing `--` comment from swallowing the closing parenthesis.
fn wrap(query: &str, quoted_key: &str) -> SqlStr {
    let query = query.trim_end().trim_end_matches(';').trim_end();
    AssertSqlSafe(format!(
        "SELECT (q.{quoted_key})::text, to_jsonb(q) FROM (\n{query}\n) AS q"
    ))
    .into_sql_str()
}

fn error(kind: EnrichErrorKind, message: impl Into<String>) -> EnrichError {
    EnrichError {
        kind,
        message: message.into(),
    }
}

/// A pooled connection that is closed, never returned to the pool, unless [`Lease::release`]d.
/// A lookup or prepare abandoned mid-protocol (its bound elapsed and the future was dropped)
/// leaves its connection in an unknown state, so it must not serve another lookup.
struct Lease {
    conn: PoolConnection<Postgres>,
    armed: bool,
}

impl Lease {
    fn new(conn: PoolConnection<Postgres>) -> Lease {
        Lease { conn, armed: true }
    }

    /// The protocol exchange finished: the connection goes back to the pool when dropped.
    fn release(mut self) {
        self.armed = false;
    }
}

impl std::ops::Deref for Lease {
    type Target = PgConnection;
    fn deref(&self) -> &PgConnection {
        &self.conn
    }
}

impl std::ops::DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.conn
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.armed {
            self.conn.close_on_drop();
        }
    }
}

/// A lost or unusable connection, as opposed to a failed statement.
fn is_connection_failure(e: &sqlx::Error) -> bool {
    match e {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => true,
        // Class 08 (connection exception) and 57P0x (shutdown, cannot connect now).
        sqlx::Error::Database(db) => db
            .code()
            .is_some_and(|c| c.starts_with("08") || c.starts_with("57P")),
        _ => false,
    }
}

/// Whether a describe failure means the query itself is invalid, an allow-list: SQLSTATE class
/// 42 (syntax or access rule, except 42501 insufficient_privilege), 22 (data exception) and 0A
/// (feature not supported). Everything else is retried.
fn is_invalid_query(e: &sqlx::Error) -> bool {
    match e {
        sqlx::Error::Database(db) => db.code().as_deref().is_some_and(is_invalid_sqlstate),
        _ => false,
    }
}

fn is_invalid_sqlstate(code: &str) -> bool {
    (code.starts_with("42") && code != "42501") || code.starts_with("22") || code.starts_with("0A")
}

/// Postgres' own message for a database error, the error's text otherwise.
fn message(e: &sqlx::Error) -> String {
    match e {
        sqlx::Error::Database(db) => db.message().to_owned(),
        other => other.to_string(),
    }
}

fn lookup_error(e: &sqlx::Error) -> EnrichError {
    let kind = match e {
        sqlx::Error::Database(db) if db.code().as_deref() == Some(QUERY_CANCELED) => {
            EnrichErrorKind::Timeout
        }
        e if is_connection_failure(e) => EnrichErrorKind::Connect,
        _ => EnrichErrorKind::Query,
    };
    error(kind, message(e))
}

impl Entry {
    fn invalid(&self, message: impl Into<String>) -> EnrichStartError {
        EnrichStartError::Invalid {
            enrichment: self.name.clone(),
            message: message.into(),
        }
    }

    /// Only a query Postgres rejects as invalid is fatal (see [`is_invalid_query`]); anything
    /// else (a lock or statement timeout, a privilege, a lost connection) is retried.
    fn start_error(&self, e: &sqlx::Error) -> EnrichStartError {
        if is_invalid_query(e) {
            self.invalid(message(e))
        } else {
            EnrichStartError::Unreachable {
                enrichment: self.name.clone(),
                message: message(e),
            }
        }
    }

    /// A lookup (or the prepare inside it) that ran past [`Entry::bound`].
    fn elapsed(&self) -> EnrichError {
        error(
            EnrichErrorKind::Timeout,
            format!("no answer within {:?}", self.bound),
        )
    }

    /// Describes the user's query and the wrapped one. Describing never executes them.
    async fn prepare(&self) -> Result<(), EnrichStartError> {
        if self.prepared.load(Ordering::Acquire) {
            return Ok(());
        }
        let (pool, wrapped) = self.setup.as_ref().map_err(|m| self.invalid(m.clone()))?;
        let conn = pool
            .acquire()
            .await
            .map_err(|e| EnrichStartError::Unreachable {
                enrichment: self.name.clone(),
                message: message(&e),
            })?;
        let mut lease = Lease::new(conn);
        let described = self.describe(&mut lease, wrapped).await;
        lease.release();
        described?;
        self.prepared.store(true, Ordering::Release);
        Ok(())
    }

    /// The checks of [`Entry::prepare`] on one connection.
    async fn describe(
        &self,
        conn: &mut PgConnection,
        wrapped: &SqlStr,
    ) -> Result<(), EnrichStartError> {
        let text_array = <Vec<String> as Type<Postgres>>::type_info();
        let query = || AssertSqlSafe(self.query.clone()).into_sql_str();
        let described = (&mut *conn)
            .prepare_with(query(), std::slice::from_ref(&text_array))
            .await
            .map_err(|e| self.start_error(&e))?;
        // Declaring `$1` makes Postgres count it even when the query never uses it, so count the
        // parameters of the undeclared form too (when it describes at all). The connection caches
        // statements by text, so that form gets a text of its own.
        let declared = parameter_count(&described);
        let undeclared = AssertSqlSafe(format!("{}\n-- undeclared", self.query)).into_sql_str();
        let count = match (&mut *conn).prepare_with(undeclared, &[]).await {
            Ok(statement) if parameter_count(&statement) == 0 => 0,
            Ok(statement) => declared.max(parameter_count(&statement)),
            Err(e) if !is_invalid_query(&e) => return Err(self.start_error(&e)),
            Err(_) => declared,
        };
        if count != 1 {
            return Err(self.invalid(format!(
                "the query takes exactly one parameter, $1; it has {count}"
            )));
        }
        if !described.columns().iter().any(|c| c.name() == self.key) {
            return Err(self.invalid(format!("result has no column {}", self.key)));
        }
        (&mut *conn)
            .prepare_with(wrapped.clone(), std::slice::from_ref(&text_array))
            .await
            .map_err(|e| self.start_error(&e))?;
        Ok(())
    }

    /// [`Entry::run_lookup`], bounded by [`Entry::bound`]: past it the lookup is `Timeout`, and
    /// its connection is closed rather than returned to the pool (see [`Lease`]).
    async fn lookup(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
        tokio::time::timeout(self.bound, self.run_lookup(keys))
            .await
            .map_err(|_| self.elapsed())?
    }

    /// One read-only transaction running the wrapped query for `keys`.
    async fn run_lookup(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
        let (pool, wrapped) = self
            .setup
            .as_ref()
            .map_err(|m| error(EnrichErrorKind::Query, m.clone()))?;
        let mut retried = false;
        loop {
            let conn = pool
                .acquire()
                .await
                .map_err(|e| error(EnrichErrorKind::Connect, message(&e)))?;
            let mut lease = Lease::new(conn);
            match self.transact(&mut lease, wrapped, keys).await {
                // Nothing ran yet: a connection that died while idle (a restart, a failover)
                // gets one retry on another; the dead one is closed (the lease is not released).
                Err((true, e)) if !retried && is_connection_failure(&e) => {
                    retried = true;
                }
                result => {
                    lease.release();
                    return result.map_err(|(_, e)| lookup_error(&e));
                }
            }
        }
    }

    /// `BEGIN READ ONLY`, the wrapped query, then `COMMIT` (or `ROLLBACK`) on `conn`. An error
    /// says whether it came from the `BEGIN`, before anything ran.
    async fn transact(
        &self,
        conn: &mut PgConnection,
        wrapped: &SqlStr,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, (bool, sqlx::Error)> {
        let mut tx = conn
            .begin_with(AssertSqlSafe(self.begin.clone()))
            .await
            .map_err(|e| (true, e))?;
        match self.run(&mut tx, wrapped, keys).await {
            Ok(rows) => tx.commit().await.map(|()| rows).map_err(|e| (false, e)),
            Err(e) => {
                let _ = tx.rollback().await;
                Err((false, e))
            }
        }
    }

    async fn run(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        wrapped: &SqlStr,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, sqlx::Error> {
        let mut found = HashMap::with_capacity(keys.len());
        let mut duplicates = 0u64;
        let mut rows = sqlx::query(wrapped.clone()).bind(keys).fetch(&mut **tx);
        while let Some(row) = rows.try_next().await? {
            let Some(key) = row.try_get::<Option<String>, _>(0)? else {
                continue; // a null key matches no join value
            };
            let value: serde_json::Value = row.try_get(1)?;
            match found.entry(key) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(value);
                }
                std::collections::hash_map::Entry::Occupied(_) => duplicates += 1,
            }
        }
        if duplicates > 0 {
            self.warn_duplicates(duplicates);
        }
        Ok(found)
    }

    fn warn_duplicates(&self, duplicates: u64) {
        let now = Instant::now();
        let mut last = self
            .last_duplicate_warn
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if last.is_some_and(|at| now.duration_since(at) < DUPLICATE_WARN_EVERY) {
            return;
        }
        *last = Some(now);
        tracing::warn!(
            enrichment = %self.name,
            duplicates,
            "enrichment {}: several rows share a key; the first in result order wins",
            self.name
        );
    }
}

fn parameter_count(statement: &impl Statement<Database = Postgres>) -> usize {
    match statement.parameters() {
        Some(Either::Left(types)) => types.len(),
        Some(Either::Right(n)) => n,
        None => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrap_quotes_the_key_and_survives_comments_and_semicolons() {
        let sql = wrap("SELECT id FROM t WHERE id = ANY($1) -- note\n ; ", "\"id\"");
        assert_eq!(
            sql.as_str(),
            "SELECT (q.\"id\")::text, to_jsonb(q) FROM (\nSELECT id FROM t WHERE id = ANY($1) -- note\n) AS q"
        );
    }

    #[test]
    fn only_invalid_query_sqlstates_are_fatal() {
        for code in [
            "42703", "42P01", "42601", "42804", "42883", "22P02", "22012", "0A000",
        ] {
            assert!(is_invalid_sqlstate(code), "{code} should be Invalid");
        }
        for code in [
            "42501", "55P03", "57014", "57P01", "57P03", "08006", "08001", "53300", "58030",
            "40001", "40P01", "XX000",
        ] {
            assert!(!is_invalid_sqlstate(code), "{code} should be Unreachable");
        }
        assert!(!is_invalid_query(&sqlx::Error::PoolTimedOut));
        assert!(!is_invalid_query(&sqlx::Error::Io(std::io::Error::other(
            "reset"
        ))));
    }

    #[test]
    fn spec_debug_redacts_dsn() {
        let spec = EnrichSpec {
            name: "customer".into(),
            query: "SELECT 1 WHERE tenant = 'query-marker'".into(),
            key: "id".into(),
            dsn: "postgres://reader:hunter@db.internal/app".into(),
            timeout: Duration::from_secs(5),
            max_connections: 4,
        };
        let shown = format!("{spec:?}");
        assert!(
            !shown.contains("hunter") && !shown.contains("db.internal"),
            "{shown}"
        );
        assert!(!shown.contains("query-marker"), "{shown}");
        assert!(shown.contains("customer"), "{shown}");
    }

    /// A database that never answers is Unreachable after `limit`, and does not hold back
    /// another entry's result (here an Invalid one, found without the network).
    #[tokio::test]
    async fn prepare_each_bounds_each_entry() {
        // Accepts connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let held = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                open.push(socket);
            }
        });
        let spec = |name: &str, key: &str, dsn: &str| EnrichSpec {
            name: name.into(),
            query: "SELECT 1 AS id".into(),
            key: key.into(),
            dsn: dsn.into(),
            timeout: Duration::from_secs(5),
            max_connections: 1,
        };
        let silent = format!("postgres://u@{addr}/app");
        let enricher = PgEnricher::new(vec![
            spec("a_silent", "id", &silent),
            spec("b_invalid", "i\0d", "postgres://u@127.0.0.1:1/app"),
        ]);
        let started = Instant::now();
        let results = enricher.prepare_each(Duration::from_millis(300)).await;
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        assert!(
            matches!(&results[0], (n, Err(EnrichStartError::Unreachable { .. })) if n == "a_silent"),
            "{results:?}"
        );
        assert!(
            matches!(&results[1], (n, Err(EnrichStartError::Invalid { .. })) if n == "b_invalid"),
            "{results:?}"
        );
        held.abort();
    }
}
