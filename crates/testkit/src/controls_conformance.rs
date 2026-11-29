//! Behaviour every `ControlStore` must have.
//!
//! Each check takes `make`, which must return an empty, fully isolated store (for a database
//! backend: a fresh database).

use std::time::Duration;

use walle_core::control::ControlStore;

pub async fn set_and_get<S: ControlStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    assert_eq!(store.get("orders").await.unwrap(), None, "never set");
    let set = store
        .set_paused("orders", true, Some("sink maintenance"), "alice")
        .await
        .unwrap();
    assert_eq!(set.pipeline, "orders");
    assert!(set.paused);
    assert_eq!(set.reason.as_deref(), Some("sink maintenance"));
    assert_eq!(set.changed_by, "alice");
    assert!(set.changed_at > 0, "{set:?}");
    assert_eq!(store.get("orders").await.unwrap(), Some(set.clone()));
    assert_eq!(store.get("other").await.unwrap(), None);

    let resumed = store
        .set_paused("orders", false, None, "bob")
        .await
        .unwrap();
    assert!(!resumed.paused);
    assert_eq!(resumed.reason, None, "a resume clears the reason");
    assert_eq!(resumed.changed_by, "bob");
    assert_eq!(store.get("orders").await.unwrap(), Some(resumed));
}

pub async fn set_is_idempotent_and_updates_changed_at<S: ControlStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let first = store
        .set_paused("orders", true, Some("a"), "alice")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let second = store
        .set_paused("orders", true, Some("b"), "bob")
        .await
        .unwrap();
    assert!(second.paused);
    assert_eq!(second.reason.as_deref(), Some("b"));
    assert_eq!(second.changed_by, "bob");
    assert!(
        second.changed_at > first.changed_at,
        "{first:?} then {second:?}"
    );
    let all = store.all().await.unwrap();
    assert_eq!(all, [second], "one row per pipeline");
}

pub async fn all_lists_every_pipeline<S: ControlStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    assert!(store.all().await.unwrap().is_empty());
    let b = store.set_paused("b", true, None, "alice").await.unwrap();
    let a = store.set_paused("a", false, None, "alice").await.unwrap();
    let c = store
        .set_paused("c", true, Some("why"), "bob")
        .await
        .unwrap();
    assert_eq!(store.all().await.unwrap(), [a, b, c], "ordered by pipeline");
}

pub async fn run_all<S: ControlStore>(make: impl AsyncFn() -> S) {
    set_and_get(&make).await;
    set_is_idempotent_and_updates_changed_at(&make).await;
    all_lists_every_pipeline(&make).await;
}
