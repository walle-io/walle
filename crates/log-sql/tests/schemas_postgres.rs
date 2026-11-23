//! `PgSchemaRegistry` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test schemas_postgres -- --ignored`.
//!
//! Every registry `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use walle_core::schema::{Column, NewSchema, SchemaRegistry};
use walle_core::{Position, SourceId};
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_testkit::pg::PgContainer;
use walle_testkit::schema_conformance as c;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("schemas_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

async fn fresh_registry(pg: &PgContainer) -> PgSchemaRegistry {
    PgSchemaRegistry::connect(&fresh_db(pg).await)
        .await
        .expect("connect PgSchemaRegistry")
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async || fresh_registry(&pg).await).await;
        }
    )+};
}

conformance!(
    first_registration_is_version_1,
    same_columns_same_version,
    new_columns_next_version,
    versions_are_per_table,
    versions_are_per_source,
    get_returns_registered,
    history_orders_by_table_then_version,
    column_order_matters,
    forget_removes_only_that_table,
    register_reports_created,
    reregistration_raises_last_position,
);

#[tokio::test]
#[ignore = "needs Docker"]
async fn run_all() {
    let pg = PgContainer::start().await;
    c::run_all(async || fresh_registry(&pg).await).await;
}

fn col(name: &str) -> Column {
    Column {
        name: name.into(),
        type_name: "int4".into(),
        nullable: false,
        key_ordinal: None,
        source: serde_json::json!({"attnum": 1}),
    }
}

fn schema(columns: Vec<Column>, lsn: u64) -> NewSchema {
    NewSchema {
        source_id: SourceId::from("src"),
        namespace: "public".into(),
        table: "t".into(),
        columns,
        first_position: Position::postgres(lsn, 0),
    }
}

/// Eight different column lists registered at once for one table get exactly versions 1..=8:
/// the per-table lock keeps two of them from computing the same `max + 1`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_registrations_get_distinct_versions() {
    let pg = PgContainer::start().await;
    let registry = Arc::new(fresh_registry(&pg).await);
    let tasks: Vec<_> = (0..8u64)
        .map(|i| {
            let registry = registry.clone();
            tokio::spawn(async move {
                let columns = (0..=i).map(|n| col(&format!("c{n}"))).collect();
                registry.register(schema(columns, i)).await
            })
        })
        .collect();
    let mut versions = Vec::new();
    for task in tasks {
        versions.push(task.await.unwrap().expect("register").version);
    }
    versions.sort_unstable();
    assert_eq!(versions, (1..=8).collect::<Vec<u32>>());
    let history = registry.history(&SourceId::from("src")).await.unwrap();
    assert_eq!(history.len(), 8);
}

/// Eight tasks registering the same column list at once all get version 1 and leave one row.
#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_same_columns_same_version() {
    let pg = PgContainer::start().await;
    let registry = Arc::new(fresh_registry(&pg).await);
    let tasks: Vec<_> = (0..8u64)
        .map(|i| {
            let registry = registry.clone();
            tokio::spawn(
                async move { registry.register(schema(vec![col("a"), col("b")], i)).await },
            )
        })
        .collect();
    let mut created = 0;
    for task in tasks {
        let registered = task.await.unwrap().expect("register");
        assert_eq!(registered.version, 1);
        created += usize::from(registered.created);
    }
    assert_eq!(created, 1, "exactly one registration creates the version");
    let history = registry.history(&SourceId::from("src")).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].version, 1);
}

/// `PgSchemaRegistry` and `PgLog` share one schema and migration history: whichever connects first
/// applies every migration, and the other finds them applied.
#[tokio::test]
#[ignore = "needs Docker"]
async fn shares_migrations_with_pg_log() {
    let pg = PgContainer::start().await;

    let url = fresh_db(&pg).await;
    let registry = PgSchemaRegistry::connect(&url)
        .await
        .expect("registry first");
    let log = PgLog::connect(&url, 2).await.expect("log second");
    assert_eq!(
        registry
            .register(schema(vec![col("a")], 1))
            .await
            .unwrap()
            .version,
        1
    );
    drop(log);

    let url = fresh_db(&pg).await;
    let log = PgLog::connect(&url, 2).await.expect("log first");
    let registry = PgSchemaRegistry::from_pool(log.read_pool().clone())
        .await
        .expect("registry from the log's pool");
    assert_eq!(
        registry
            .register(schema(vec![col("a")], 1))
            .await
            .unwrap()
            .version,
        1
    );
    // The pool's connections keep their default search_path.
    let path: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(log.read_pool())
        .await
        .unwrap();
    assert!(!path.split(',').any(|p| p.trim() == "walle"), "{path}");
}
