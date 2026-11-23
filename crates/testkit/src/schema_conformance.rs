//! Behaviour every `SchemaRegistry` must have. Call `run_all` from a backend's tests.
//!
//! Each check takes `make`, which must return an empty, fully isolated registry (for a database
//! backend: a fresh database or schema).

use walle_core::schema::{Column, NewSchema, SchemaRegistry, TableSchema};
use walle_core::{Position, SourceId};

fn col(name: &str, type_name: &str) -> Column {
    Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: false,
        key_ordinal: None,
        source: serde_json::json!({"attnum": 1, "type_oid": 23, "typmod": -1}),
    }
}

fn id_col() -> Column {
    Column {
        key_ordinal: Some(1),
        ..col("id", "int4")
    }
}

fn new_schema(source: &str, table: &str, columns: Vec<Column>, lsn: u64) -> NewSchema {
    NewSchema {
        source_id: SourceId::from(source),
        namespace: "public".into(),
        table: table.into(),
        columns,
        first_position: Position::postgres(lsn, 0),
    }
}

fn base() -> Vec<Column> {
    vec![id_col(), col("name", "text")]
}

pub async fn first_registration_is_version_1<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    assert_eq!(
        r.register(new_schema("s", "users", base(), 10))
            .await
            .unwrap()
            .version,
        1
    );
}

pub async fn same_columns_same_version<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    assert_eq!(
        r.register(new_schema("s", "users", base(), 10))
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        r.register(new_schema("s", "users", base(), 99))
            .await
            .unwrap()
            .version,
        1
    );
    let got = r
        .get(&SourceId::from("s"), "public", "users", 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.first_position, Position::postgres(10, 0));
}

pub async fn new_columns_next_version<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    assert_eq!(
        r.register(new_schema("s", "users", base(), 10))
            .await
            .unwrap()
            .version,
        1
    );
    let mut v2 = base();
    v2.push(col("email", "text"));
    assert_eq!(
        r.register(new_schema("s", "users", v2.clone(), 20))
            .await
            .unwrap()
            .version,
        2
    );
    let mut v3 = v2.clone();
    v3.push(col("age", "int4"));
    assert_eq!(
        r.register(new_schema("s", "users", v3, 30))
            .await
            .unwrap()
            .version,
        3
    );
    // An earlier column set keeps its version.
    assert_eq!(
        r.register(new_schema("s", "users", base(), 40))
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        r.register(new_schema("s", "users", v2, 50))
            .await
            .unwrap()
            .version,
        2
    );
}

pub async fn versions_are_per_table<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    assert_eq!(
        r.register(new_schema("s", "users", base(), 10))
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        r.register(new_schema("s", "orders", base(), 11))
            .await
            .unwrap()
            .version,
        1
    );
}

pub async fn versions_are_per_source<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    assert_eq!(
        r.register(new_schema("a", "users", base(), 10))
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        r.register(new_schema("b", "users", base(), 11))
            .await
            .unwrap()
            .version,
        1
    );
    assert!(r.history(&SourceId::from("a")).await.unwrap().len() == 1);
    assert!(r.history(&SourceId::from("c")).await.unwrap().is_empty());
}

pub async fn get_returns_registered<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    let source = SourceId::from("s");
    r.register(new_schema("s", "users", base(), 10))
        .await
        .unwrap();
    let got = r
        .get(&source, "public", "users", 1)
        .await
        .unwrap()
        .expect("version 1 registered");
    assert_eq!(
        *got,
        TableSchema {
            source_id: source.clone(),
            namespace: "public".into(),
            table: "users".into(),
            version: 1,
            columns: base(),
            first_position: Position::postgres(10, 0),
            last_position: Position::postgres(10, 0),
        }
    );
    assert!(
        r.get(&source, "public", "users", 2)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        r.get(&source, "public", "users", 0)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        r.get(&source, "public", "other", 1)
            .await
            .unwrap()
            .is_none()
    );
}

pub async fn history_orders_by_table_then_version<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    let mut v2 = base();
    v2.push(col("email", "text"));
    // Registered out of table order on purpose.
    r.register(new_schema("s", "users", base(), 10))
        .await
        .unwrap();
    r.register(new_schema("s", "orders", base(), 11))
        .await
        .unwrap();
    r.register(new_schema("s", "users", v2.clone(), 12))
        .await
        .unwrap();
    r.register(new_schema("s", "orders", v2, 13)).await.unwrap();
    let order: Vec<(String, u32)> = r
        .history(&SourceId::from("s"))
        .await
        .unwrap()
        .into_iter()
        .map(|t| (t.table, t.version))
        .collect();
    assert_eq!(
        order,
        vec![
            ("orders".to_owned(), 1),
            ("orders".to_owned(), 2),
            ("users".to_owned(), 1),
            ("users".to_owned(), 2),
        ]
    );
}

pub async fn column_order_matters<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    assert_eq!(
        r.register(new_schema("s", "users", base(), 10))
            .await
            .unwrap()
            .version,
        1
    );
    let mut reordered = base();
    reordered.reverse();
    assert_eq!(
        r.register(new_schema("s", "users", reordered, 20))
            .await
            .unwrap()
            .version,
        2
    );
}

/// `forget` drops one table's versions from the history only: other tables and sources keep
/// theirs, forgotten versions still resolve by number, and their numbers are not reused.
pub async fn forget_removes_only_that_table<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    let mut v2 = base();
    v2.push(col("email", "text"));
    r.register(new_schema("s", "users", base(), 10))
        .await
        .unwrap();
    r.register(new_schema("s", "users", v2.clone(), 20))
        .await
        .unwrap();
    r.register(new_schema("s", "orders", base(), 11))
        .await
        .unwrap();
    r.register(new_schema("t", "users", base(), 12))
        .await
        .unwrap();

    let s = SourceId::from("s");
    assert_eq!(r.forget(&s, "public", "users").await.unwrap(), 2);
    assert_eq!(r.forget(&s, "public", "users").await.unwrap(), 0);
    let tables = |history: Vec<TableSchema>| -> Vec<(String, u32)> {
        history.into_iter().map(|t| (t.table, t.version)).collect()
    };
    assert_eq!(
        tables(r.history(&s).await.unwrap()),
        vec![("orders".to_owned(), 1)]
    );
    assert_eq!(
        tables(r.history(&SourceId::from("t")).await.unwrap()),
        vec![("users".to_owned(), 1)]
    );
    let old = r.get(&s, "public", "users", 2).await.unwrap().unwrap();
    assert_eq!(old.columns, v2);

    // A new column list after forgetting gets a fresh number.
    let mut v3 = base();
    v3.push(col("phone", "text"));
    assert_eq!(
        r.register(new_schema("s", "users", v3, 30))
            .await
            .unwrap()
            .version,
        3
    );
    // A forgotten list registered again returns, with the new first position.
    assert_eq!(
        r.register(new_schema("s", "users", base(), 40))
            .await
            .unwrap()
            .version,
        1
    );
    let history: Vec<(u32, Position, Position)> = r
        .history(&s)
        .await
        .unwrap()
        .into_iter()
        .filter(|t| t.table == "users")
        .map(|t| (t.version, t.first_position, t.last_position))
        .collect();
    assert_eq!(
        history,
        vec![
            (1, Position::postgres(40, 0), Position::postgres(40, 0)),
            (3, Position::postgres(30, 0), Position::postgres(30, 0))
        ]
    );
}

/// Registering a known column list again raises its `last_position` to the registration's
/// position when that is greater, and never lowers it; `first_position` stays.
pub async fn reregistration_raises_last_position<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    let s = SourceId::from("s");
    let mut v2 = base();
    v2.push(col("email", "text"));
    let positions = async |version: u32| {
        let got = r
            .get(&s, "public", "users", version)
            .await
            .unwrap()
            .unwrap();
        (got.first_position.clone(), got.last_position.clone())
    };
    let at = |lsn| Position::postgres(lsn, 0);
    r.register(new_schema("s", "users", base(), 10))
        .await
        .unwrap();
    assert_eq!(positions(1).await, (at(10), at(10)));
    r.register(new_schema("s", "users", v2, 20)).await.unwrap();
    // Sighted again after v2 (a schema change reverted).
    let again = r
        .register(new_schema("s", "users", base(), 30))
        .await
        .unwrap();
    assert_eq!((again.version, again.created), (1, false));
    assert_eq!(positions(1).await, (at(10), at(30)));
    // A replayed, older sighting does not lower it.
    r.register(new_schema("s", "users", base(), 15))
        .await
        .unwrap();
    assert_eq!(positions(1).await, (at(10), at(30)));
    // Same LSN, later ordinal: greater.
    let mut later = new_schema("s", "users", base(), 0);
    later.first_position = Position::postgres(30, 4);
    r.register(later).await.unwrap();
    assert_eq!(positions(1).await, (at(10), Position::postgres(30, 4)));
    // Other versions are untouched, and the history carries the same positions.
    assert_eq!(positions(2).await, (at(20), at(20)));
    let history: Vec<(u32, Position)> = r
        .history(&s)
        .await
        .unwrap()
        .into_iter()
        .map(|t| (t.version, t.last_position))
        .collect();
    assert_eq!(history, vec![(1, Position::postgres(30, 4)), (2, at(20))]);
}

/// `created` is true for a new version or a revived forgotten one, false for a repeat.
pub async fn register_reports_created<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    let r = make().await;
    let mut v2 = base();
    v2.push(col("email", "text"));
    let created = async |columns: Vec<Column>, lsn: u64| {
        r.register(new_schema("s", "users", columns, lsn))
            .await
            .unwrap()
    };
    assert!(created(base(), 10).await.created);
    assert!(!created(base(), 11).await.created);
    assert!(created(v2.clone(), 12).await.created);
    assert!(!created(v2.clone(), 13).await.created);
    r.forget(&SourceId::from("s"), "public", "users")
        .await
        .unwrap();
    let revived = created(base(), 20).await;
    assert_eq!((revived.version, revived.created), (1, true));
    assert!(!created(base(), 21).await.created);
}

pub async fn run_all<R: SchemaRegistry>(make: impl AsyncFn() -> R) {
    first_registration_is_version_1(&make).await;
    same_columns_same_version(&make).await;
    new_columns_next_version(&make).await;
    versions_are_per_table(&make).await;
    versions_are_per_source(&make).await;
    get_returns_registered(&make).await;
    history_orders_by_table_then_version(&make).await;
    column_order_matters(&make).await;
    forget_removes_only_that_table(&make).await;
    register_reports_created(&make).await;
    reregistration_raises_last_position(&make).await;
}
