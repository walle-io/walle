//! The read-only batched enricher against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-source-postgres --test enrich -- --ignored`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;
use sqlx::{Connection, PgConnection, Row};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use walle_core::enrich::{EnrichErrorKind, Enricher};
use walle_source_postgres::{EnrichSpec, EnrichStartError, PgEnricher};
use walle_testkit::pg::PgContainer;

const CUSTOMERS: &str = "SELECT id, name, plan FROM customers WHERE id = ANY($1::int8[])";

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// A container with database `enr` holding `customers` (rows 1, 2, 3); returns its URL.
async fn start_pg() -> (PgContainer, String) {
    let pg = PgContainer::start().await;
    pg.create_db("enr").await;
    let url = pg.url("enr");
    exec(
        &url,
        "create table customers(id int8 primary key, name text, plan text); \
         insert into customers values (1, 'Ada', 'pro'), (2, 'Brook', 'free'), (3, 'Cyd', 'team');",
    )
    .await;
    (pg, url)
}

fn spec(name: &str, query: &str, key: &str, dsn: &str) -> EnrichSpec {
    EnrichSpec {
        name: name.into(),
        query: query.into(),
        key: key.into(),
        dsn: dsn.into(),
        timeout: Duration::from_secs(5),
        max_connections: 2,
    }
}

fn keys(ks: &[&str]) -> Vec<String> {
    ks.iter().map(|k| (*k).to_owned()).collect()
}

async fn invalid(enricher: &PgEnricher) -> (String, String) {
    match enricher.prepare().await {
        Err(EnrichStartError::Invalid {
            enrichment,
            message,
        }) => (enrichment, message),
        other => panic!("expected Invalid, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn lookup_returns_rows_by_key_text() {
    let (_pg, url) = start_pg().await;
    let enricher = PgEnricher::new(vec![spec("customer", CUSTOMERS, "id", &url)]);
    enricher.prepare().await.expect("prepare");
    assert!(enricher.ready());
    let rows = enricher
        .lookup("customer", &keys(&["1", "3", "9"]))
        .await
        .expect("lookup");
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows["1"], json!({"id": 1, "name": "Ada", "plan": "pro"}));
    assert_eq!(rows["3"], json!({"id": 3, "name": "Cyd", "plan": "team"}));
    let unknown = enricher.lookup("nope", &keys(&["1"])).await.unwrap_err();
    assert_eq!(unknown.kind, EnrichErrorKind::Query);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn prepare_invalid_query_is_invalid() {
    let (_pg, url) = start_pg().await;

    let missing_column = PgEnricher::new(vec![spec(
        "customer",
        "SELECT id, nickname FROM customers WHERE id = ANY($1::int8[])",
        "id",
        &url,
    )]);
    let (enrichment, message) = invalid(&missing_column).await;
    assert_eq!(enrichment, "customer");
    assert!(
        message.contains(r#"column "nickname" does not exist"#),
        "{message}"
    );
    assert!(!missing_column.ready());
    let shown = missing_column.prepare().await.unwrap_err().to_string();
    assert!(
        shown.contains("customer") && shown.contains("nickname"),
        "{shown}"
    );

    let missing_key = PgEnricher::new(vec![spec("customer", CUSTOMERS, "customer_id", &url)]);
    let (enrichment, message) = invalid(&missing_key).await;
    assert_eq!(enrichment, "customer");
    assert_eq!(message, "result has no column customer_id");

    let two_params = PgEnricher::new(vec![spec(
        "customer",
        "SELECT id, name FROM customers WHERE id = ANY($1::int8[]) AND name <> $2",
        "id",
        &url,
    )]);
    let (_, message) = invalid(&two_params).await;
    assert!(
        message.contains("takes exactly one parameter, $1"),
        "{message}"
    );

    let no_param = PgEnricher::new(vec![spec(
        "customer",
        "SELECT id, name FROM customers",
        "id",
        &url,
    )]);
    let (_, message) = invalid(&no_param).await;
    assert!(
        message.contains("takes exactly one parameter, $1"),
        "{message}"
    );

    // A lookup of an invalid enrichment is a query error.
    let err = missing_key
        .lookup("customer", &keys(&["1"]))
        .await
        .unwrap_err();
    assert_eq!(err.kind, EnrichErrorKind::Query);
}

/// Review Focus 1: a query that tries to write never commits anything.
#[tokio::test]
#[ignore = "needs Docker"]
async fn writes_are_refused() {
    let (_pg, url) = start_pg().await;
    exec(
        &url,
        "create sequence s; \
         create function add_customer() returns int8 language sql volatile as \
         $$ insert into customers values (99, 'Zed', 'free') returning id $$;",
    )
    .await;

    // A data-modifying CTE cannot even be prepared once wrapped as a subquery, so it never runs.
    let cte = PgEnricher::new(vec![spec(
        "customer",
        "WITH d AS (DELETE FROM customers RETURNING id) SELECT * FROM customers WHERE id::text = ANY($1)",
        "id",
        &url,
    )]);
    let (_, message) = invalid(&cte).await;
    assert!(message.contains("data-modifying"), "{message}");
    let err = cte.lookup("customer", &keys(&["1"])).await.unwrap_err();
    assert_eq!(err.kind, EnrichErrorKind::Query, "{err}");

    let writes = PgEnricher::new(vec![
        spec(
            "inserts",
            "SELECT c.id, add_customer() AS added FROM customers c WHERE c.id::text = ANY($1)",
            "id",
            &url,
        ),
        spec(
            "sequence",
            "SELECT nextval('s') AS id, name FROM customers WHERE id::text = ANY($1)",
            "id",
            &url,
        ),
    ]);
    writes.prepare().await.expect("describe never executes");
    // Every walle_enrich session is read-only by default too, not only the lookup transaction.
    let session = PgEnricher::new(vec![spec(
        "session",
        "SELECT id, current_setting('default_transaction_read_only') AS ro \
         FROM customers WHERE id::text = ANY($1)",
        "id",
        &url,
    )]);
    let rows = session.lookup("session", &keys(&["1"])).await.unwrap();
    assert_eq!(rows["1"]["ro"], "on");
    for name in ["inserts", "sequence"] {
        let err = writes.lookup(name, &keys(&["1"])).await.unwrap_err();
        assert_eq!(err.kind, EnrichErrorKind::Query, "{name}: {err}");
        assert!(err.message.contains("read-only"), "{name}: {err}");
    }

    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let count: i64 = sqlx::query_scalar("select count(*) from customers")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 3);
    let seq = sqlx::query("select last_value, is_called from s")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(seq.get::<i64, _>(0), 1);
    assert!(!seq.get::<bool, _>(1), "nextval ran");
}

/// A lock held by a migration while the query is described is not fatal: it is retried.
#[tokio::test]
#[ignore = "needs Docker"]
async fn prepare_lock_timeout_is_unreachable() {
    let (_pg, url) = start_pg().await;
    let mut holder = PgConnection::connect(&url).await.expect("connect");
    sqlx::raw_sql("BEGIN; LOCK TABLE customers IN ACCESS EXCLUSIVE MODE")
        .execute(&mut holder)
        .await
        .unwrap();

    let enricher = Arc::new(PgEnricher::new(vec![spec(
        "customer", CUSTOMERS, "id", &url,
    )]));
    let preparing = tokio::spawn({
        let enricher = Arc::clone(&enricher);
        async move { enricher.prepare().await }
    });
    // Cancel the describe once it waits on the lock, as a lock or statement timeout would end it.
    let mut admin = PgConnection::connect(&url).await.expect("connect");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let cancelled: Vec<bool> = sqlx::query_scalar(
            "SELECT pg_cancel_backend(pid) FROM pg_stat_activity \
             WHERE application_name = 'walle_enrich' AND wait_event_type = 'Lock'",
        )
        .fetch_all(&mut admin)
        .await
        .unwrap();
        if cancelled.contains(&true) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "describe never waited on the lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    match preparing.await.unwrap() {
        Err(EnrichStartError::Unreachable { enrichment, .. }) => assert_eq!(enrichment, "customer"),
        other => panic!("expected Unreachable, got {other:?}"),
    }
    assert!(!enricher.ready());

    sqlx::raw_sql("COMMIT").execute(&mut holder).await.unwrap();
    enricher
        .prepare()
        .await
        .expect("prepare after the lock is released");
    assert!(enricher.ready());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn timeout_maps_to_timeout() {
    let (_pg, url) = start_pg().await;
    let mut slow = spec(
        "slow",
        "SELECT id, name FROM customers WHERE id = ANY($1::int8[]) AND (SELECT true FROM pg_sleep(1))",
        "id",
        &url,
    );
    slow.timeout = Duration::from_millis(50);
    slow.max_connections = 1;
    let mut fast = spec("fast", CUSTOMERS, "id", &url);
    fast.max_connections = 1;
    let enricher = PgEnricher::new(vec![slow, fast]);
    enricher.prepare().await.expect("prepare");

    let err = enricher.lookup("slow", &keys(&["1"])).await.unwrap_err();
    assert_eq!(err.kind, EnrichErrorKind::Timeout, "{err}");
    // The one pooled connection is clean again.
    let rows = enricher
        .lookup("fast", &keys(&["2"]))
        .await
        .expect("lookup");
    assert_eq!(rows["2"]["name"], "Brook");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn duplicate_keys_first_wins_and_warns() {
    let log = walle_testkit::logs::Capture::start();
    let (_pg, url) = start_pg().await;
    let enricher = PgEnricher::new(vec![spec(
        "label",
        "SELECT * FROM (VALUES (1, 'first'), (1, 'second'), (2, 'other')) AS v(id, label) \
         WHERE id::text = ANY($1)",
        "id",
        &url,
    )]);
    for _ in 0..2 {
        let rows = enricher
            .lookup("label", &keys(&["1", "2"]))
            .await
            .expect("lookup");
        assert_eq!(rows["1"], json!({"id": 1, "label": "first"}));
        assert_eq!(rows["2"], json!({"id": 2, "label": "other"}));
    }
    let text = log.text();
    let warns: Vec<_> = text
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("several rows share a key"))
        .collect();
    assert_eq!(warns.len(), 1, "{text}");
}

/// Review Focus 3: rows match on the key's text exactly.
#[tokio::test]
#[ignore = "needs Docker"]
async fn canonical_text_matching() {
    let (_pg, url) = start_pg().await;
    exec(
        &url,
        "create table accounts(id uuid primary key, label text); \
         insert into accounts values ('00000000-0000-4000-8000-000000000001', 'main');",
    )
    .await;
    let enricher = PgEnricher::new(vec![
        spec(
            "account",
            "SELECT id, label FROM accounts WHERE id = ANY($1::uuid[])",
            "id",
            &url,
        ),
        spec(
            "customer",
            "SELECT id, name FROM customers WHERE id::text = ANY($1)",
            "id",
            &url,
        ),
    ]);
    let id = "00000000-0000-4000-8000-000000000001";
    let rows = enricher.lookup("account", &keys(&[id])).await.unwrap();
    assert_eq!(rows[id], json!({"id": id, "label": "main"}));

    let rows = enricher
        .lookup("customer", &keys(&["1", "1.0"]))
        .await
        .unwrap();
    assert_eq!(rows.keys().collect::<Vec<_>>(), ["1"]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn prepare_unreachable_is_unreachable_then_recovers() {
    let (pg, _url) = start_pg().await;
    let proxy = Proxy::start(&pg).await;
    proxy.set_up(false);
    let dsn = proxy.url("enr");
    let enricher = PgEnricher::new(vec![spec("customer", CUSTOMERS, "id", &dsn)]);
    match enricher.prepare().await {
        Err(EnrichStartError::Unreachable {
            enrichment,
            message,
        }) => {
            assert_eq!(enrichment, "customer");
            assert!(!message.contains(&dsn), "{message}");
        }
        other => panic!("expected Unreachable, got {other:?}"),
    }
    assert!(!enricher.ready());

    proxy.set_up(true);
    enricher.prepare().await.expect("prepare once reachable");
    assert!(enricher.ready());
    enricher.prepare().await.expect("prepare is idempotent");
}

/// `prepare_each` reports every enrichment, by name and sorted, instead of stopping at the first
/// failure: valid, invalid and unreachable side by side; a later call prepares what became
/// reachable.
#[tokio::test]
#[ignore = "needs Docker"]
async fn prepare_each_reports_every_enrichment() {
    let (pg, url) = start_pg().await;
    let proxy = Proxy::start(&pg).await;
    proxy.set_up(false);
    let down = proxy.url("enr");
    let enricher = PgEnricher::new(vec![
        spec("c_valid", CUSTOMERS, "id", &url),
        spec(
            "a_invalid",
            "SELECT nope FROM customers WHERE id = ANY($1::int8[])",
            "id",
            &url,
        ),
        spec("b_down", CUSTOMERS, "id", &down),
    ]);
    let results = enricher.prepare_each(Duration::from_secs(10)).await;
    let names: Vec<&str> = results.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["a_invalid", "b_down", "c_valid"]);
    assert!(
        matches!(&results[0].1, Err(EnrichStartError::Invalid { .. })),
        "{results:?}"
    );
    assert!(
        matches!(&results[1].1, Err(EnrichStartError::Unreachable { .. })),
        "{results:?}"
    );
    assert_eq!(results[2].1, Ok(()));
    assert!(!enricher.ready());

    proxy.set_up(true);
    let results = enricher.prepare_each(Duration::from_secs(10)).await;
    assert_eq!(results[1], ("b_down".to_owned(), Ok(())));
    assert_eq!(results[2], ("c_valid".to_owned(), Ok(())));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn lookup_while_unreachable_is_connect() {
    let (pg, _url) = start_pg().await;
    let proxy = Proxy::start(&pg).await;
    let dsn = proxy.url("enr");
    let enricher = PgEnricher::new(vec![spec("customer", CUSTOMERS, "id", &dsn)]);
    enricher.prepare().await.expect("prepare");
    assert_eq!(
        enricher
            .lookup("customer", &keys(&["1"]))
            .await
            .unwrap()
            .len(),
        1
    );

    proxy.set_up(false);
    let err = enricher
        .lookup("customer", &keys(&["1"]))
        .await
        .unwrap_err();
    assert_eq!(err.kind, EnrichErrorKind::Connect, "{err}");

    proxy.set_up(true);
    assert_eq!(
        enricher
            .lookup("customer", &keys(&["1"]))
            .await
            .unwrap()
            .len(),
        1
    );

    // A lookup before its query was ever prepared prepares it, and is Connect while unreachable.
    proxy.set_up(false);
    let fresh = PgEnricher::new(vec![spec("customer", CUSTOMERS, "id", &dsn)]);
    let err = fresh.lookup("customer", &keys(&["2"])).await.unwrap_err();
    assert_eq!(err.kind, EnrichErrorKind::Connect, "{err}");
    assert!(!fresh.ready());
    proxy.set_up(true);
    let rows = fresh
        .lookup("customer", &keys(&["2"]))
        .await
        .expect("lookup");
    assert_eq!(rows["2"]["name"], "Brook");
    assert!(fresh.ready());
}

/// A database that stops answering mid-query (the network drops every byte, the connection stays
/// open) fails the lookup with `Timeout` within the client-side bound (the pool's acquire
/// timeout + `timeout` + 1 s), and the abandoned connection is never reused: with one pooled
/// connection, the next lookup on a healthy path works.
#[tokio::test]
#[ignore = "needs Docker"]
async fn silent_network_is_timeout_within_the_bound() {
    let (pg, _url) = start_pg().await;
    let proxy = Proxy::start(&pg).await;
    let mut customer = spec("customer", CUSTOMERS, "id", &proxy.url("enr"));
    customer.timeout = Duration::from_millis(200);
    customer.max_connections = 1;
    let enricher = PgEnricher::new(vec![customer]);
    enricher.prepare().await.expect("prepare");
    assert_eq!(
        enricher
            .lookup("customer", &keys(&["1"]))
            .await
            .unwrap()
            .len(),
        1
    );
    // The pool pings a released connection before it is idle again; let that finish, so the
    // silence starts with the connection idle in the pool.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The pool's acquire timeout is 5 s (its floor), so the bound is 5 s + 200 ms + 1 s.
    let bound = Duration::from_millis(6200);
    proxy.set_silent(true);
    let started = Instant::now();
    let err = tokio::time::timeout(bound * 2, enricher.lookup("customer", &keys(&["1"])))
        .await
        .expect("the lookup is bounded client-side")
        .unwrap_err();
    let took = started.elapsed();
    assert_eq!(err.kind, EnrichErrorKind::Timeout, "{err}");
    assert!(took >= bound - Duration::from_millis(100), "{took:?}");
    assert!(took < bound + Duration::from_secs(2), "{took:?}");

    proxy.set_silent(false);
    let rows = tokio::time::timeout(
        Duration::from_secs(10),
        enricher.lookup("customer", &keys(&["2"])),
    )
    .await
    .expect("a fresh connection answers")
    .expect("lookup");
    assert_eq!(rows["2"]["name"], "Brook");
}

/// A TCP proxy in front of the container that can be taken down: while down it closes every
/// open connection and every new one at once, like a database that went away. While silent it
/// keeps every connection open and drops every byte, in both directions.
struct Proxy {
    port: u16,
    up: Arc<AtomicBool>,
    silent: Arc<AtomicBool>,
    conns: Arc<Mutex<Vec<JoinHandle<()>>>>,
    accept: JoinHandle<()>,
}

impl Proxy {
    async fn start(pg: &PgContainer) -> Proxy {
        let target = url::Url::parse(&pg.url("enr")).unwrap();
        let target = format!("{}:{}", target.host_str().unwrap(), target.port().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let up = Arc::new(AtomicBool::new(true));
        let silent = Arc::new(AtomicBool::new(false));
        let conns: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::default();
        let accept = tokio::spawn({
            let up = Arc::clone(&up);
            let silent = Arc::clone(&silent);
            let conns = Arc::clone(&conns);
            async move {
                loop {
                    let Ok((client, _)) = listener.accept().await else {
                        return;
                    };
                    if !up.load(Ordering::SeqCst) {
                        continue; // dropped: closed at once
                    }
                    let target = target.clone();
                    let silent = Arc::clone(&silent);
                    conns.lock().unwrap().push(tokio::spawn(async move {
                        if let Ok(server) = TcpStream::connect(target).await {
                            let (client_read, client_write) = client.into_split();
                            let (server_read, server_write) = server.into_split();
                            tokio::join!(
                                pump(client_read, server_write, Arc::clone(&silent)),
                                pump(server_read, client_write, silent),
                            );
                        }
                    }));
                }
            }
        });
        Proxy {
            port,
            up,
            silent,
            conns,
            accept,
        }
    }

    fn url(&self, db: &str) -> String {
        format!("postgres://postgres:postgres@127.0.0.1:{}/{db}", self.port)
    }

    fn set_up(&self, up: bool) {
        self.up.store(up, Ordering::SeqCst);
        if !up {
            for conn in self.conns.lock().unwrap().drain(..) {
                conn.abort();
            }
        }
    }
}

impl Proxy {
    fn set_silent(&self, silent: bool) {
        self.silent.store(silent, Ordering::SeqCst);
    }
}

/// Copies `from` to `to`, dropping what it reads while `silent`.
async fn pump(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, silent: Arc<AtomicBool>) {
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = match from.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        if silent.load(Ordering::SeqCst) {
            continue;
        }
        if to.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accept.abort();
        self.set_up(false);
    }
}

/// The `walle_enrich` connections waiting in `pg_sleep`.
async fn sleeping(admin: &mut PgConnection) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE application_name = 'walle_enrich' AND wait_event = 'PgSleep'",
    )
    .fetch_one(admin)
    .await
    .unwrap()
}

/// Ruling P10: the API's dry-run enricher ([`PgEnricher::capped`] at 2, as `walle run` builds
/// it) and the workers' enricher on one database. While dry-run lookups hold both of the dry-run
/// pool's connections (each in `pg_sleep`), a live lookup still completes at once, though the
/// live pool is only 2 connections too: a shared pool would be saturated. A third dry-run lookup
/// waits for a dry-run slot.
#[tokio::test]
#[ignore = "needs Docker"]
async fn capped_enricher_never_takes_live_connections() {
    let (_pg, url) = start_pg().await;
    // Sleeps 3 s for a lookup of key 2 only.
    const SLOW_FOR_2: &str = "SELECT id, name FROM customers WHERE id = ANY($1::int8[]) AND \
         CASE WHEN 2 = ANY($1::int8[]) THEN (SELECT true FROM pg_sleep(3)) ELSE true END";
    let live = spec("customer", SLOW_FOR_2, "id", &url);
    let mut asked = live.clone();
    asked.max_connections = 8;
    let live = PgEnricher::new(vec![live]);
    live.prepare().await.expect("prepare");
    let dry = Arc::new(PgEnricher::capped(vec![asked], 2));

    let dry_runs: Vec<JoinHandle<Duration>> = (0..3)
        .map(|_| {
            let dry = Arc::clone(&dry);
            tokio::spawn(async move {
                let started = Instant::now();
                dry.lookup("customer", &keys(&["2"]))
                    .await
                    .expect("dry run");
                started.elapsed()
            })
        })
        .collect();
    let mut admin = PgConnection::connect(&url).await.expect("connect");
    let deadline = Instant::now() + Duration::from_secs(10);
    while sleeping(&mut admin).await < 2 {
        assert!(Instant::now() < deadline, "the dry runs never slept");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sleeping(&mut admin).await, 2, "two dry-run connections");

    let started = Instant::now();
    let rows = live.lookup("customer", &keys(&["1"])).await.expect("live");
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "live lookup took {took:?}");
    assert_eq!(rows["1"]["name"], "Ada");
    assert_eq!(
        sleeping(&mut admin).await,
        2,
        "the dry runs still hold both of theirs"
    );

    let mut took: Vec<Duration> = Vec::new();
    for run in dry_runs {
        took.push(run.await.unwrap());
    }
    took.sort();
    assert!(
        took[2] >= Duration::from_secs(5),
        "the third dry run waited for a dry-run slot: {took:?}"
    );
}
