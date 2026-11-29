//! `GET /api/v1/sources/{source}/schemas` through the shipped router, on memory stores.

mod common;

use axum::http::StatusCode;
use common::{VIEWER, app};
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::{Position, SourceId};

fn column(name: &str, type_name: &str, key: Option<u16>) -> Column {
    Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::json!({ "attnum": 1 }),
    }
}

async fn register(app: &common::App, source: &str, table: &str, columns: Vec<Column>, lsn: u64) {
    app.schemas
        .register(NewSchema {
            source_id: SourceId::from(source),
            namespace: "public".into(),
            table: table.into(),
            columns,
            first_position: Position::postgres(lsn, 0),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn schemas_history_for_table() {
    let app = app().await;
    let id = || column("id", "int4", Some(1));
    register(&app, "main", "orders", vec![id()], 0x100).await;
    register(
        &app,
        "main",
        "orders",
        vec![id(), column("note", "text", None)],
        0x200,
    )
    .await;
    register(&app, "main", "items", vec![id()], 0x150).await;
    register(&app, "other", "orders", vec![id()], 0x300).await;

    let all = app.get(VIEWER, "/api/v1/sources/main/schemas").await;
    assert_eq!(all.status, StatusCode::OK, "{}", all.body);
    let tables: Vec<(String, u64)> = all
        .body
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            (
                v["table"].as_str().unwrap().to_owned(),
                v["version"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        tables,
        [
            ("items".to_owned(), 1),
            ("orders".to_owned(), 1),
            ("orders".to_owned(), 2)
        ]
    );

    let orders = app
        .get(VIEWER, "/api/v1/sources/main/schemas?table=public.orders")
        .await;
    let versions = orders.body.as_array().unwrap();
    assert_eq!(versions.len(), 2, "{}", orders.body);
    assert_eq!(versions[1]["namespace"], "public");
    assert_eq!(
        versions[1]["columns"],
        serde_json::json!([
            { "name": "id", "type_name": "int4", "nullable": false, "primary_key": true },
            { "name": "note", "type_name": "text", "nullable": true, "primary_key": false },
        ])
    );
    assert_eq!(versions[1]["first_position"], "0/200:0");
    assert_eq!(versions[1]["last_position"], "0/200:0");

    let none = app
        .get(VIEWER, "/api/v1/sources/main/schemas?table=public.ghost")
        .await;
    assert_eq!(none.status, StatusCode::OK);
    assert_eq!(none.body, serde_json::json!([]));

    let bad = app
        .get(VIEWER, "/api/v1/sources/main/schemas?table=orders")
        .await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST, "{}", bad.body);
}

#[tokio::test]
async fn schemas_unknown_source_404() {
    let app = app().await;
    let reply = app.get(VIEWER, "/api/v1/sources/nope/schemas").await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{}", reply.body);
    assert_eq!(reply.body["kind"], "source");
}
