use walle_testkit::{MemorySchemaRegistry, schema_conformance as c};

#[tokio::test]
async fn first_registration_is_version_1() {
    c::first_registration_is_version_1(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn same_columns_same_version() {
    c::same_columns_same_version(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn new_columns_next_version() {
    c::new_columns_next_version(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn versions_are_per_table() {
    c::versions_are_per_table(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn versions_are_per_source() {
    c::versions_are_per_source(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn get_returns_registered() {
    c::get_returns_registered(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn history_orders_by_table_then_version() {
    c::history_orders_by_table_then_version(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn column_order_matters() {
    c::column_order_matters(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn forget_removes_only_that_table() {
    c::forget_removes_only_that_table(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn register_reports_created() {
    c::register_reports_created(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn reregistration_raises_last_position() {
    c::reregistration_raises_last_position(async || MemorySchemaRegistry::new()).await;
}

#[tokio::test]
async fn run_all() {
    c::run_all(async || MemorySchemaRegistry::new()).await;
}
