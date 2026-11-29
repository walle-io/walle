//! Behaviour every `AuditStore` must have. Call `run_all` from a backend's tests.
//!
//! Each check takes `make`, which must return an empty, fully isolated store (for a database
//! backend: a fresh database), because checks assert on counts.

use std::net::IpAddr;
use std::time::Duration;

use walle_core::audit::{
    AuditError, AuditEvent, AuditFilter, AuditResult, AuditStore, NewAuditEvent,
};

fn new(actor: &str, action: &str) -> NewAuditEvent {
    NewAuditEvent {
        actor: actor.into(),
        actor_kind: "token".into(),
        action: action.into(),
        resource: "pipeline:orders".into(),
        request_id: format!("req-{actor}-{action}"),
        source_addr: "10.1.2.3".parse().unwrap(),
        params: serde_json::json!({ "ids": [1, 2] }),
    }
}

fn all() -> AuditFilter {
    AuditFilter {
        after: None,
        limit: 1000,
        actor: None,
        action: None,
    }
}

async fn only<S: AuditStore>(store: &S) -> AuditEvent {
    let mut events = store.list(all()).await.unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    events.remove(0)
}

fn ids(events: &[AuditEvent]) -> Vec<i64> {
    events.iter().map(|e| e.id).collect()
}

pub async fn begin_then_finish_ok<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let spec = new("token:ci-bot", "pause_pipeline");
    let id = store.begin(spec.clone()).await.unwrap();

    let started = only(&store).await;
    assert_eq!(started.id, id);
    assert_eq!(started.result, AuditResult::Started);
    assert_eq!(started.status, None);
    assert_eq!(started.detail, None);
    assert_eq!(started.finished_at, None);
    assert!(started.at > 0);
    assert_eq!(started.actor, spec.actor);
    assert_eq!(started.actor_kind, spec.actor_kind);
    assert_eq!(started.action, spec.action);
    assert_eq!(started.resource, spec.resource);
    assert_eq!(started.request_id, spec.request_id);
    assert_eq!(started.source_addr, spec.source_addr);
    assert_eq!(started.params, spec.params);

    store.finish(id, AuditResult::Ok, 200, None).await.unwrap();
    let ok = only(&store).await;
    assert_eq!(ok.result, AuditResult::Ok);
    assert_eq!(ok.status, Some(200));
    assert_eq!(ok.detail, None);
    assert!(ok.finished_at.is_some_and(|f| f >= ok.at), "{ok:?}");
    assert_eq!(ok.at, started.at);

    let id = store
        .begin(new("token:ci-bot", "resume_pipeline"))
        .await
        .unwrap();
    store
        .finish(
            id,
            AuditResult::Error,
            409,
            Some("pipeline orders is not paused"),
        )
        .await
        .unwrap();
    let error = &store.list(all()).await.unwrap()[0];
    assert_eq!(error.id, id);
    assert_eq!(error.result, AuditResult::Error);
    assert_eq!(error.status, Some(409));
    assert_eq!(
        error.detail.as_deref(),
        Some("pipeline orders is not paused")
    );
}

pub async fn finish_unknown_id_errors<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    assert!(matches!(
        store.finish(12345, AuditResult::Ok, 200, None).await,
        Err(AuditError::NotFound(12345))
    ));
    // A finished event is not finished again.
    let id = store.begin(new("a", "skip_dlq")).await.unwrap();
    store.finish(id, AuditResult::Ok, 200, None).await.unwrap();
    assert!(matches!(
        store.finish(id, AuditResult::Error, 500, Some("late")).await,
        Err(AuditError::NotFound(n)) if n == id
    ));
    let event = only(&store).await;
    assert_eq!(event.result, AuditResult::Ok);
    assert_eq!(event.status, Some(200));
}

pub async fn record_denied_is_one_row<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let id = store
        .record_denied(
            new("proxy:alice", "discard_dlq"),
            "discard_dlq is not allowed: it needs the operator role, and the caller is viewer",
        )
        .await
        .unwrap();
    let denied = only(&store).await;
    assert_eq!(denied.id, id);
    assert_eq!(denied.result, AuditResult::Denied);
    assert_eq!(denied.status, Some(403));
    assert_eq!(
        denied.detail.as_deref(),
        Some("discard_dlq is not allowed: it needs the operator role, and the caller is viewer")
    );
    assert_eq!(denied.actor, "proxy:alice");
    assert_eq!(denied.action, "discard_dlq");
    // A denied event is not a started one.
    assert!(matches!(
        store.finish(id, AuditResult::Ok, 200, None).await,
        Err(AuditError::NotFound(_))
    ));
}

pub async fn list_newest_first_with_cursor<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let mut stored = Vec::new();
    // Twelve, so a text-ordered id would misplace 10 and 11.
    for _ in 0..12 {
        stored.push(store.begin(new("a", "skip_dlq")).await.unwrap());
    }
    assert!(stored.windows(2).all(|w| w[0] < w[1]), "{stored:?}");
    let newest_first: Vec<i64> = stored.iter().rev().copied().collect();
    assert_eq!(ids(&store.list(all()).await.unwrap()), newest_first);

    let page = |after: Option<i64>| AuditFilter {
        after,
        limit: 5,
        ..all()
    };
    let first = store.list(page(None)).await.unwrap();
    assert_eq!(ids(&first), newest_first[..5]);
    let second = store.list(page(first.last().map(|e| e.id))).await.unwrap();
    assert_eq!(ids(&second), newest_first[5..10]);
    let third = store.list(page(second.last().map(|e| e.id))).await.unwrap();
    assert_eq!(ids(&third), newest_first[10..]);
    let past = store.list(page(third.last().map(|e| e.id))).await.unwrap();
    assert!(past.is_empty(), "{past:?}");
    // `after` is exclusive.
    let below = store.list(page(Some(stored[3]))).await.unwrap();
    assert_eq!(ids(&below), [stored[2], stored[1], stored[0]]);
}

pub async fn list_filters_actor_and_action<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let a_skip = store.begin(new("a", "skip_dlq")).await.unwrap();
    let b_skip = store.begin(new("b", "skip_dlq")).await.unwrap();
    let a_pause = store.begin(new("a", "pause_pipeline")).await.unwrap();
    let a_denied = store
        .record_denied(new("a", "skip_dlq"), "denied")
        .await
        .unwrap();

    let with = |actor: Option<&str>, action: Option<&str>| AuditFilter {
        actor: actor.map(Into::into),
        action: action.map(Into::into),
        ..all()
    };
    let listed = async |f| ids(&store.list(f).await.unwrap());
    assert_eq!(
        listed(with(Some("a"), None)).await,
        [a_denied, a_pause, a_skip]
    );
    assert_eq!(
        listed(with(None, Some("skip_dlq"))).await,
        [a_denied, b_skip, a_skip]
    );
    assert_eq!(
        listed(with(Some("a"), Some("skip_dlq"))).await,
        [a_denied, a_skip]
    );
    assert!(listed(with(Some("c"), None)).await.is_empty());
    let limited = AuditFilter {
        limit: 1,
        ..with(Some("a"), None)
    };
    assert_eq!(listed(limited).await, [a_denied]);
}

pub async fn prune_deletes_only_older<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let old = store.begin(new("a", "skip_dlq")).await.unwrap();
    store.finish(old, AuditResult::Ok, 200, None).await.unwrap();
    store
        .record_denied(new("a", "skip_dlq"), "denied")
        .await
        .unwrap();
    // Timestamps have microsecond resolution; this keeps the next one strictly later.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let kept = store.begin(new("b", "skip_dlq")).await.unwrap();
    let cutoff = store
        .list(all())
        .await
        .unwrap()
        .into_iter()
        .find(|e| e.id == kept)
        .unwrap()
        .at;

    assert_eq!(store.prune(0).await.unwrap(), 0);
    assert_eq!(store.prune(cutoff).await.unwrap(), 2);
    assert_eq!(ids(&store.list(all()).await.unwrap()), [kept]);
    // Idempotent.
    assert_eq!(store.prune(cutoff).await.unwrap(), 0);
    assert_eq!(store.prune(cutoff + 1).await.unwrap(), 1);
    assert!(store.list(all()).await.unwrap().is_empty());
}

pub async fn params_round_trip_json<S: AuditStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let params = serde_json::json!({
        "ids": [1, 9_007_199_254_740_993_i64],
        "filter": "status = 'paid' AND note <> \"x\"",
        "nested": { "flag": true, "none": null, "ratio": 0.5, "text": "ünïcødé" },
        "empty": [],
    });
    let mut spec = new("a", "start_backfill");
    spec.params = params.clone();
    spec.source_addr = "2001:db8::7".parse::<IpAddr>().unwrap();
    store.begin(spec).await.unwrap();
    let event = only(&store).await;
    assert_eq!(event.params, params);
    assert_eq!(event.source_addr, "2001:db8::7".parse::<IpAddr>().unwrap());

    for params in [serde_json::json!({}), serde_json::json!(null)] {
        let mut spec = new("b", "start_backfill");
        spec.params = params.clone();
        store.begin(spec).await.unwrap();
        assert_eq!(store.list(all()).await.unwrap()[0].params, params);
    }
}

pub async fn run_all<S: AuditStore>(make: impl AsyncFn() -> S) {
    begin_then_finish_ok(&make).await;
    finish_unknown_id_errors(&make).await;
    record_denied_is_one_row(&make).await;
    list_newest_first_with_cursor(&make).await;
    list_filters_actor_and_action(&make).await;
    prune_deletes_only_older(&make).await;
    params_round_trip_json(&make).await;
}
