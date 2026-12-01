//! Behaviour every `BackfillStore` must have. Call `run_all` from a backend's tests.
//!
//! Each check takes `make`, which must return an empty, fully isolated store (for a database
//! backend: a fresh database), because checks assert on ids and counts.

use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, NewBackfill,
};
use walle_core::log::WriterLease;

fn new(source: &str, table: &str) -> NewBackfill {
    NewBackfill {
        source_id: SourceId::from(source),
        namespace: "public".into(),
        table: table.into(),
        filter: None,
        pipelines: None,
        initial: None,
    }
}

fn chunk(key: &str, rows: u64, evicted: u64, last: bool) -> ChunkDone {
    ChunkDone {
        cursor: vec![Some(key.into())],
        rows,
        evicted,
        last,
    }
}

fn is_invalid(r: Result<impl std::fmt::Debug, BackfillError>, from: BackfillState) -> bool {
    matches!(r, Err(BackfillError::InvalidTransition { from: f, .. }) if f == from)
}

fn id_number(id: &str) -> u64 {
    id.strip_prefix("bf-")
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("id {id:?} is not bf-<n>"))
}

pub async fn create_assigns_increasing_ids_and_pending<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let mut spec = new("s", "a");
    spec.filter = Some("id > 5".into());
    spec.pipelines = Some(vec!["p1".into(), "p2".into()]);
    let a = store.create(spec).await.unwrap();
    let b = store.create(new("s", "b")).await.unwrap();
    // Ten more, so a string-ordered id would sort bf-10 before bf-2.
    let mut last = b.clone();
    for _ in 0..10 {
        last = store.create(new("s", "c")).await.unwrap();
    }
    assert!(id_number(&a.id) < id_number(&b.id));
    assert!(id_number(&b.id) < id_number(&last.id));

    assert_eq!(a.state, BackfillState::Pending);
    assert_eq!(a.filter.as_deref(), Some("id > 5"));
    assert_eq!(a.pipelines, Some(vec!["p1".to_string(), "p2".to_string()]));
    assert_eq!(a.initial, None);
    assert_eq!(a.cursor, None);
    assert_eq!((a.rows, a.chunks, a.evicted), (0, 0, 0));
    assert_eq!(a.estimated_rows, None);
    assert_eq!(a.error, None);
    assert_eq!(a.finished_at, None);
    assert!(a.created_at > 0 && a.updated_at >= a.created_at);

    assert_eq!(store.get(&a.id).await.unwrap(), Some(a.clone()));
    assert_eq!(store.get("bf-0").await.unwrap(), None);
    let ids: Vec<u64> = store
        .list(None, &[])
        .await
        .unwrap()
        .iter()
        .map(|b| id_number(&b.id))
        .collect();
    assert_eq!(ids.len(), 12);
    assert!(
        ids.windows(2).all(|w| w[0] < w[1]),
        "list is in id order: {ids:?}"
    );
}

pub async fn create_initial_is_idempotent_per_key<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let src = SourceId::from("s");
    let tables = || {
        vec![
            ("public".to_string(), "a".to_string()),
            ("public".to_string(), "b".to_string()),
        ]
    };
    let created = store
        .create_initial(&src, "source", None, tables())
        .await
        .unwrap();
    assert_eq!(created.len(), 2);
    assert_eq!(created[0].table, "a");
    assert_eq!(created[1].table, "b");
    for b in &created {
        assert_eq!(b.initial.as_deref(), Some("source"));
        assert_eq!(b.state, BackfillState::Pending);
        assert_eq!(b.pipelines, None);
    }
    assert_eq!(store.list(Some(&src), &[]).await.unwrap().len(), 2);

    // The same key again creates nothing, even with other tables.
    let again = store
        .create_initial(&src, "source", None, tables())
        .await
        .unwrap();
    assert!(again.is_empty());
    assert_eq!(store.list(Some(&src), &[]).await.unwrap().len(), 2);

    // Another key of the same source, and the same key of another source, are independent.
    let per_pipeline = store
        .create_initial(&src, "pipeline:p1", Some(vec!["p1".into()]), tables())
        .await
        .unwrap();
    assert_eq!(per_pipeline.len(), 2);
    assert_eq!(per_pipeline[0].pipelines, Some(vec!["p1".to_string()]));
    let other = SourceId::from("t");
    assert_eq!(
        store
            .create_initial(&other, "source", None, tables())
            .await
            .unwrap()
            .len(),
        2
    );

    // No tables still records the marker.
    assert!(
        store
            .create_initial(&src, "pipeline:p2", None, vec![])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .create_initial(&src, "pipeline:p2", None, tables())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.list(None, &[]).await.unwrap().len(), 6);
}

pub async fn transitions_follow_the_state_machine<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;

    // Unknown id.
    assert!(matches!(
        store.start("bf-0", None).await,
        Err(BackfillError::NotFound(id)) if id == "bf-0"
    ));
    assert!(matches!(
        store.cancel("bf-0").await,
        Err(BackfillError::NotFound(_))
    ));
    assert!(matches!(
        store.fail("bf-0", "x", None).await,
        Err(BackfillError::NotFound(_))
    ));
    assert!(matches!(
        store.chunk_done("bf-0", chunk("1", 1, 0, false)).await,
        Err(BackfillError::NotFound(_))
    ));

    // Pending: chunk_done is illegal; start, fail and cancel are legal.
    let b = store.create(new("s", "a")).await.unwrap();
    assert!(is_invalid(
        store.chunk_done(&b.id, chunk("1", 1, 0, false)).await,
        BackfillState::Pending
    ));
    assert_eq!(
        store.get(&b.id).await.unwrap().unwrap().state,
        BackfillState::Pending
    );

    // Pending → Running, with the estimate.
    let r = store.start(&b.id, Some(500)).await.unwrap();
    assert_eq!(r.state, BackfillState::Running);
    assert_eq!(r.estimated_rows, Some(500));
    // Running stays Running; an absent estimate keeps the stored one.
    let r = store.start(&b.id, None).await.unwrap();
    assert_eq!(r.state, BackfillState::Running);
    assert_eq!(r.estimated_rows, Some(500));
    store
        .chunk_done(&b.id, chunk("1", 1, 0, false))
        .await
        .unwrap();
    // Restarting keeps progress.
    let r = store.start(&b.id, None).await.unwrap();
    assert_eq!((r.rows, r.chunks), (1, 1));

    // Running → Completed by the last chunk; then nothing moves.
    let done = store
        .chunk_done(&b.id, chunk("2", 1, 0, true))
        .await
        .unwrap();
    assert_eq!(done.state, BackfillState::Completed);
    assert!(done.finished_at.is_some());
    assert_terminal(&store, &b.id, BackfillState::Completed).await;

    // Pending → Cancelled.
    let c = store.create(new("s", "b")).await.unwrap();
    let c = store.cancel(&c.id).await.unwrap();
    assert_eq!(c.state, BackfillState::Cancelled);
    assert!(c.finished_at.is_some());
    assert_terminal(&store, &c.id, BackfillState::Cancelled).await;

    // Running → Cancelled.
    let d = store.create(new("s", "c")).await.unwrap();
    store.start(&d.id, None).await.unwrap();
    assert_eq!(
        store.cancel(&d.id).await.unwrap().state,
        BackfillState::Cancelled
    );
    assert_terminal(&store, &d.id, BackfillState::Cancelled).await;

    // Pending → Failed and Running → Failed, recording the error.
    let e = store.create(new("s", "d")).await.unwrap();
    let e = store.fail(&e.id, "no such table", None).await.unwrap();
    assert_eq!(e.state, BackfillState::Failed);
    assert_eq!(e.error.as_deref(), Some("no such table"));
    assert!(e.finished_at.is_some());
    assert_terminal(&store, &e.id, BackfillState::Failed).await;

    let f = store.create(new("s", "e")).await.unwrap();
    store.start(&f.id, None).await.unwrap();
    let f = store.fail(&f.id, "boom", None).await.unwrap();
    assert_eq!(f.state, BackfillState::Failed);
    assert_eq!(f.error.as_deref(), Some("boom"));
    assert_terminal(&store, &f.id, BackfillState::Failed).await;

    // A refused transition changes nothing, error text included.
    let after = store.fail(&f.id, "other", None).await;
    assert!(is_invalid(after, BackfillState::Failed));
    assert_eq!(
        store.get(&f.id).await.unwrap().unwrap().error.as_deref(),
        Some("boom")
    );
}

/// Every call but `get` and `list` is refused from a terminal state, which stays as it was.
async fn assert_terminal<S: BackfillStore>(store: &S, id: &str, state: BackfillState) {
    let before = store.get(id).await.unwrap().unwrap();
    assert_eq!(before.state, state);
    assert!(is_invalid(store.start(id, Some(1)).await, state), "start");
    assert!(is_invalid(store.cancel(id).await, state), "cancel");
    assert!(is_invalid(store.fail(id, "x", None).await, state), "fail");
    assert!(
        is_invalid(store.note_error(id, "x").await, state),
        "note_error"
    );
    assert!(
        is_invalid(store.chunk_done(id, chunk("9", 1, 0, false)).await, state),
        "chunk_done"
    );
    assert!(
        is_invalid(store.chunk_done(id, chunk("9", 1, 0, true)).await, state),
        "last chunk_done"
    );
    assert_eq!(store.get(id).await.unwrap().unwrap(), before, "unchanged");
}

pub async fn chunk_done_accumulates_and_last_completes<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, Some(10)).await.unwrap();

    let one = store
        .chunk_done(&b.id, chunk("5", 5, 1, false))
        .await
        .unwrap();
    assert_eq!(one.state, BackfillState::Running);
    assert_eq!(one.cursor, Some(vec![Some("5".to_string())]));
    assert_eq!((one.rows, one.chunks, one.evicted), (5, 1, 1));
    assert_eq!(one.finished_at, None);

    // A composite key with a NULL column round-trips.
    let two = store
        .chunk_done(
            &b.id,
            ChunkDone {
                cursor: vec![Some("a b".into()), None, Some("{\"x\":1}".into())],
                rows: 3,
                evicted: 2,
                last: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        two.cursor,
        Some(vec![
            Some("a b".to_string()),
            None,
            Some("{\"x\":1}".to_string())
        ])
    );
    assert_eq!((two.rows, two.chunks, two.evicted), (8, 2, 3));
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), two);

    let last = store
        .chunk_done(&b.id, chunk("9", 2, 0, true))
        .await
        .unwrap();
    assert_eq!(last.state, BackfillState::Completed);
    assert_eq!((last.rows, last.chunks, last.evicted), (10, 3, 3));
    assert_eq!(last.cursor, Some(vec![Some("9".to_string())]));
    assert!(last.finished_at.is_some());
    assert!(last.updated_at >= two.updated_at);
    assert_eq!(last.estimated_rows, Some(10));
}

pub async fn list_filters_by_source_and_state<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (s, t) = (SourceId::from("s"), SourceId::from("t"));
    let a = store.create(new("s", "a")).await.unwrap(); // pending
    let b = store.create(new("s", "b")).await.unwrap(); // running
    store.start(&b.id, None).await.unwrap();
    let c = store.create(new("s", "c")).await.unwrap(); // cancelled
    store.cancel(&c.id).await.unwrap();
    let d = store.create(new("t", "d")).await.unwrap(); // pending, other source

    let ids = |v: Vec<Backfill>| v.into_iter().map(|b| b.id).collect::<Vec<_>>();
    let want = |xs: &[&Backfill]| xs.iter().map(|b| b.id.clone()).collect::<Vec<_>>();
    assert_eq!(
        ids(store.list(None, &[]).await.unwrap()),
        want(&[&a, &b, &c, &d])
    );
    assert_eq!(
        ids(store.list(Some(&s), &[]).await.unwrap()),
        want(&[&a, &b, &c])
    );
    assert_eq!(ids(store.list(Some(&t), &[]).await.unwrap()), want(&[&d]));
    assert_eq!(
        ids(store
            .list(Some(&s), &[BackfillState::Pending, BackfillState::Running])
            .await
            .unwrap()),
        want(&[&a, &b])
    );
    assert_eq!(
        ids(store.list(None, &[BackfillState::Pending]).await.unwrap()),
        want(&[&a, &d])
    );
    assert!(
        store
            .list(Some(&t), &[BackfillState::Running])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list(Some(&SourceId::from("none")), &[])
            .await
            .unwrap()
            .is_empty()
    );
}

pub async fn cancel_wins_over_a_later_chunk_done<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, None).await.unwrap();
    store
        .chunk_done(&b.id, chunk("1", 4, 1, false))
        .await
        .unwrap();
    let cancelled = store.cancel(&b.id).await.unwrap();

    assert!(is_invalid(
        store.chunk_done(&b.id, chunk("2", 4, 0, false)).await,
        BackfillState::Cancelled
    ));
    assert!(is_invalid(
        store.chunk_done(&b.id, chunk("3", 4, 0, true)).await,
        BackfillState::Cancelled
    ));
    let now = store.get(&b.id).await.unwrap().unwrap();
    assert_eq!(now, cancelled);
    assert_eq!(now.state, BackfillState::Cancelled);
    assert_eq!((now.rows, now.chunks, now.evicted), (4, 1, 1));
    assert_eq!(now.cursor, Some(vec![Some("1".to_string())]));
}

/// `note_error` records the last retried failure without a transition; the next durable chunk
/// clears it, and `fail` replaces it with the reason.
pub async fn note_error_records_until_the_next_chunk<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    let noted = store.note_error(&b.id, "connecting failed").await.unwrap();
    assert_eq!(noted.state, BackfillState::Pending);
    assert_eq!(noted.error.as_deref(), Some("connecting failed"));
    store.start(&b.id, None).await.unwrap();
    let noted = store
        .note_error(&b.id, "canceling statement due to statement timeout")
        .await
        .unwrap();
    assert_eq!(noted.state, BackfillState::Running);
    assert_eq!(
        noted.error.as_deref(),
        Some("canceling statement due to statement timeout")
    );
    assert!(noted.updated_at >= b.updated_at);
    assert_eq!(noted.finished_at, None);
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), noted);

    let done = store
        .chunk_done(&b.id, chunk("1", 1, 0, false))
        .await
        .unwrap();
    assert_eq!(done.error, None, "a durable chunk clears it");

    store.note_error(&b.id, "again").await.unwrap();
    let failed = store.fail(&b.id, "gave up", None).await.unwrap();
    assert_eq!(failed.error.as_deref(), Some("gave up"));
    assert_terminal(&store, &b.id, BackfillState::Failed).await;

    assert!(matches!(
        store.note_error("bf-0", "x").await,
        Err(BackfillError::NotFound(_))
    ));
}

/// A fenced `fail` (distributed mode) applies while the writer's recorded epoch is at most the
/// fence's (absent counts as 0), and is refused with `Fenced`, changing nothing, once a newer
/// epoch was recorded. `record(store, writer, epoch)` records an epoch as a reader's fence does.
/// An unfenced `fail` stays unconditional.
pub async fn fenced_fail_is_refused_once_a_newer_epoch_is_recorded<S: BackfillStore>(
    make: impl AsyncFn() -> S,
    record: impl AsyncFn(&S, &str, u64),
) {
    let fence = |epoch| WriterLease {
        writer: "backfill:s".into(),
        epoch,
    };
    let store = make().await;
    // No epoch recorded yet: the fence passes.
    let a = store.create(new("s", "a")).await.unwrap();
    let failed = store.fail(&a.id, "boom", Some(&fence(5))).await.unwrap();
    assert_eq!(failed.state, BackfillState::Failed);

    record(&store, "backfill:s", 5).await;
    let b = store.create(new("s", "b")).await.unwrap();
    store.start(&b.id, None).await.unwrap();
    // Equal epoch: the current leader.
    let c = store.create(new("s", "c")).await.unwrap();
    assert_eq!(
        store.fail(&c.id, "x", Some(&fence(5))).await.unwrap().state,
        BackfillState::Failed
    );
    // A stale leader's fence: refused, nothing changed.
    let r = store.fail(&b.id, "stale", Some(&fence(4))).await;
    assert!(
        matches!(&r, Err(BackfillError::Fenced { id, writer, epoch: 4 }) if *id == b.id && writer == "backfill:s"),
        "{r:?}"
    );
    let after = store.get(&b.id).await.unwrap().unwrap();
    assert_eq!((after.state, after.error), (BackfillState::Running, None));
    // Another writer's epoch does not fence this one.
    record(&store, "backfill:other", 99).await;
    let d = store.create(new("s", "d")).await.unwrap();
    assert_eq!(
        store.fail(&d.id, "y", Some(&fence(5))).await.unwrap().state,
        BackfillState::Failed
    );
    // Unfenced: unconditional.
    assert_eq!(
        store.fail(&b.id, "operator", None).await.unwrap().state,
        BackfillState::Failed
    );
    // A terminal backfill stays an invalid transition, fenced or not.
    assert!(is_invalid(
        store.fail(&b.id, "again", Some(&fence(4))).await,
        BackfillState::Failed
    ));
}

pub async fn run_all<S: BackfillStore>(make: impl AsyncFn() -> S) {
    create_assigns_increasing_ids_and_pending(&make).await;
    create_initial_is_idempotent_per_key(&make).await;
    transitions_follow_the_state_machine(&make).await;
    chunk_done_accumulates_and_last_completes(&make).await;
    list_filters_by_source_and_state(&make).await;
    cancel_wins_over_a_later_chunk_done(&make).await;
    note_error_records_until_the_next_chunk(&make).await;
}
