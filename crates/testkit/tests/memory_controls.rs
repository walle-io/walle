use walle_testkit::{MemoryControls, controls_conformance as c};

#[tokio::test]
async fn set_and_get() {
    c::set_and_get(async || MemoryControls::new()).await;
}

#[tokio::test]
async fn set_is_idempotent_and_updates_changed_at() {
    c::set_is_idempotent_and_updates_changed_at(async || MemoryControls::new()).await;
}

#[tokio::test]
async fn all_lists_every_pipeline() {
    c::all_lists_every_pipeline(async || MemoryControls::new()).await;
}
