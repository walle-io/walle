//! Behaviour every `BackfillStore` must have. Call `run_all` from a backend's tests.
//!
//! Each check takes `make`, which must return an empty, fully isolated store (for a database
//! backend: a fresh database), because checks assert on ids and counts.

use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, FollowUp, KeySource,
    MAX_FOLLOWUPS, MAX_GAVE_UP_KEYS, NewBackfill, RangeSpec, StartPlan, ThrottleMode, ThrottleView,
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
        key: None,
        parallelism: None,
    }
}

fn chunk(key: &str, rows: u64, evicted: u64, last: bool) -> ChunkDone {
    ChunkDone {
        cursor: Some(vec![Some(key.into())]),
        rows,
        evicted,
        last,
        requeue: Vec::new(),
        settled: Vec::new(),
        gave_up: 0,
        gave_up_keys: Vec::new(),
    }
}

/// One range over the whole table, the plan the manager records.
fn plan() -> StartPlan {
    StartPlan {
        key_source: KeySource::PrimaryKey,
        key_columns: Vec::new(),
        ranges: vec![RangeSpec {
            no: 0,
            lo: None,
            hi: None,
        }],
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
        store.start("bf-0", None, plan(), None).await,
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
        store
            .chunk_done("bf-0", 0, chunk("1", 1, 0, false), None)
            .await,
        Err(BackfillError::NotFound(_))
    ));

    // Pending: chunk_done is illegal; start, fail and cancel are legal.
    let b = store.create(new("s", "a")).await.unwrap();
    assert!(is_invalid(
        store
            .chunk_done(&b.id, 0, chunk("1", 1, 0, false), None)
            .await,
        BackfillState::Pending
    ));
    assert_eq!(
        store.get(&b.id).await.unwrap().unwrap().state,
        BackfillState::Pending
    );

    // Pending → Running, with the estimate.
    let r = store.start(&b.id, Some(500), plan(), None).await.unwrap();
    assert_eq!(r.state, BackfillState::Running);
    assert_eq!(r.estimated_rows, Some(500));
    // Running stays Running; an absent estimate keeps the stored one.
    let r = store.start(&b.id, None, plan(), None).await.unwrap();
    assert_eq!(r.state, BackfillState::Running);
    assert_eq!(r.estimated_rows, Some(500));
    store
        .chunk_done(&b.id, 0, chunk("1", 1, 0, false), None)
        .await
        .unwrap();
    // Restarting keeps progress.
    let r = store.start(&b.id, None, plan(), None).await.unwrap();
    assert_eq!((r.rows, r.chunks), (1, 1));

    // Running → Completed by the last chunk; then nothing moves.
    let done = store
        .chunk_done(&b.id, 0, chunk("2", 1, 0, true), None)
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
    store.start(&d.id, None, plan(), None).await.unwrap();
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
    store.start(&f.id, None, plan(), None).await.unwrap();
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
    assert!(
        is_invalid(store.start(id, Some(1), plan(), None).await, state),
        "start"
    );
    assert!(is_invalid(store.cancel(id).await, state), "cancel");
    assert!(is_invalid(store.fail(id, "x", None).await, state), "fail");
    assert!(
        is_invalid(store.note_error(id, "x", None).await, state),
        "note_error"
    );
    assert!(
        is_invalid(
            store.chunk_done(id, 0, chunk("9", 1, 0, false), None).await,
            state
        ),
        "chunk_done"
    );
    assert!(
        is_invalid(
            store.chunk_done(id, 0, chunk("9", 1, 0, true), None).await,
            state
        ),
        "last chunk_done"
    );
    assert_eq!(store.get(id).await.unwrap().unwrap(), before, "unchanged");
}

pub async fn chunk_done_accumulates_and_last_completes<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, Some(10), plan(), None).await.unwrap();

    let one = store
        .chunk_done(&b.id, 0, chunk("5", 5, 1, false), None)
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
            0,
            ChunkDone {
                cursor: Some(vec![Some("a b".into()), None, Some("{\"x\":1}".into())]),
                rows: 3,
                evicted: 2,
                last: false,
                ..chunk("", 0, 0, false)
            },
            None,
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
        .chunk_done(&b.id, 0, chunk("9", 2, 0, true), None)
        .await
        .unwrap();
    assert_eq!(last.state, BackfillState::Completed);
    assert_eq!((last.rows, last.chunks, last.evicted), (10, 3, 3));
    assert_eq!(last.cursor, Some(vec![Some("9".to_string())]));
    assert!(last.finished_at.is_some());
    assert!(last.updated_at >= two.updated_at);
    assert_eq!(last.estimated_rows, Some(10));
}

/// Two ranges split at `"m"`, key columns set, as a parallel backfill plans them.
fn two_ranges() -> StartPlan {
    StartPlan {
        key_source: KeySource::Declared,
        key_columns: vec!["id".into()],
        ranges: vec![
            RangeSpec {
                no: 0,
                lo: None,
                hi: Some("m".into()),
            },
            RangeSpec {
                no: 1,
                lo: Some("m".into()),
                hi: None,
            },
        ],
    }
}

fn key(text: &str) -> Vec<Option<String>> {
    vec![Some(text.into())]
}

fn followup(text: &str, attempts: u32) -> FollowUp {
    FollowUp {
        key: key(text),
        attempts,
    }
}

/// A chunk of the range's follow-ups: no cursor, only what it requeues and settles.
fn followup_chunk(requeue: Vec<FollowUp>, settled: Vec<Vec<Option<String>>>) -> ChunkDone {
    ChunkDone {
        cursor: None,
        rows: 0,
        evicted: 0,
        last: false,
        requeue,
        settled,
        gave_up: 0,
        gave_up_keys: Vec::new(),
    }
}

/// `start` records the plan once: a second call, with another plan, gets the first one back.
pub async fn start_records_the_plan_once<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    assert!(b.ranges.is_empty() && b.key_source.is_none() && b.key_columns.is_none());

    let first = store.start(&b.id, None, two_ranges(), None).await.unwrap();
    assert_eq!(first.state, BackfillState::Running);
    assert_eq!(first.key_source, Some(KeySource::Declared));
    assert_eq!(first.key_columns, Some(vec!["id".to_string()]));
    let specs: Vec<_> = first.ranges.iter().map(|r| r.spec.clone()).collect();
    assert_eq!(specs, two_ranges().ranges);
    assert!(
        first
            .ranges
            .iter()
            .all(|r| r.cursor.is_none() && !r.exhausted)
    );
    assert_eq!(first.cursor, None, "two ranges have no single cursor");

    let second = store.start(&b.id, Some(9), plan(), None).await.unwrap();
    assert_eq!(second.ranges, first.ranges, "the first plan wins");
    assert_eq!(second.key_source, Some(KeySource::Declared));
    assert_eq!(second.key_columns, Some(vec!["id".to_string()]));
    assert_eq!(second.estimated_rows, Some(9));
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), second);

    // A later plan with more ranges and other key columns adds nothing and changes nothing.
    let d = store.create(new("s", "d")).await.unwrap();
    let one = store.start(&d.id, None, plan(), None).await.unwrap();
    let later = store.start(&d.id, None, two_ranges(), None).await.unwrap();
    assert_eq!(
        later.ranges, one.ranges,
        "no range of a later plan is added"
    );
    assert_eq!(later.ranges.len(), 1);
    assert_eq!(later.key_source, Some(KeySource::PrimaryKey));
    assert_eq!(later.key_columns, None);

    // Empty key columns are unset; one range exposes its cursor on the backfill.
    let c = store.create(new("s", "b")).await.unwrap();
    let c = store.start(&c.id, None, plan(), None).await.unwrap();
    assert_eq!(c.key_source, Some(KeySource::PrimaryKey));
    assert_eq!(c.key_columns, None);
    let c = store
        .chunk_done(&c.id, 0, chunk("4", 1, 0, false), None)
        .await
        .unwrap();
    assert_eq!(c.cursor, Some(key("4")));
    assert_eq!(c.ranges[0].cursor, Some(key("4")));
}

/// The backfill completes only when every range is exhausted with no follow-ups.
pub async fn chunk_done_per_range_completes_only_when_all_ranges_are_settled<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, None, two_ranges(), None).await.unwrap();

    let r = store
        .chunk_done(&b.id, 0, chunk("c", 2, 1, true), None)
        .await
        .unwrap();
    assert_eq!(r.state, BackfillState::Running, "range 1 is not done");
    assert!(r.ranges[0].exhausted && !r.ranges[1].exhausted);
    assert_eq!((r.rows, r.chunks, r.evicted), (2, 1, 1));
    assert_eq!(
        (r.ranges[0].rows, r.ranges[0].chunks, r.ranges[0].evicted),
        (2, 1, 1)
    );
    assert_eq!((r.ranges[1].rows, r.ranges[1].chunks), (0, 0));

    let mut last = chunk("z", 3, 0, true);
    last.requeue = vec![followup("q", 1)];
    let r = store.chunk_done(&b.id, 1, last, None).await.unwrap();
    assert_eq!(r.state, BackfillState::Running, "range 1 has a follow-up");
    assert_eq!(r.ranges[1].followups, vec![followup("q", 1)]);
    assert!(r.ranges[1].exhausted);
    assert_eq!((r.rows, r.chunks), (5, 2));
    assert_eq!(r.finished_at, None);

    // A follow-up chunk has no cursor: it leaves the range's cursor and exhaustion alone.
    let r = store
        .chunk_done(&b.id, 1, followup_chunk(vec![], vec![key("q")]), None)
        .await
        .unwrap();
    assert_eq!(r.state, BackfillState::Completed);
    assert!(r.finished_at.is_some());
    assert_eq!(r.ranges[1].cursor, Some(key("z")));
    assert!(r.ranges[1].followups.is_empty() && r.ranges[1].exhausted);
    assert_eq!((r.rows, r.chunks), (5, 3));
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), r);

    // A range the plan does not have.
    let c = store.create(new("s", "b")).await.unwrap();
    store.start(&c.id, None, plan(), None).await.unwrap();
    assert!(matches!(
        store
            .chunk_done(&c.id, 3, chunk("1", 1, 0, false), None)
            .await,
        Err(BackfillError::NotFound(_))
    ));
    let c = store.get(&c.id).await.unwrap().unwrap();
    assert_eq!(
        (c.rows, c.chunks),
        (0, 0),
        "a refused chunk changes nothing"
    );
}

/// Requeueing keeps the higher `attempts` in place; keys over the cap are given up at once.
pub async fn requeue_keeps_the_higher_attempts_and_cap_gives_up<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, None, plan(), None).await.unwrap();

    let mut c = chunk("1", 1, 0, false);
    c.requeue = vec![followup("k", 1), followup("j", 1)];
    store.chunk_done(&b.id, 0, c, None).await.unwrap();
    let r = store
        .chunk_done(
            &b.id,
            0,
            followup_chunk(vec![followup("k", 2), followup("j", 0)], vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        r.ranges[0].followups,
        vec![followup("k", 2), followup("j", 1)],
        "one entry per key, in place, with the higher attempts"
    );
    assert_eq!(r.gave_up, 0);

    // The reader's own gave_up is added; keys settled in the same chunk are removed first.
    let mut c = followup_chunk(vec![], vec![key("k"), key("j")]);
    c.gave_up = 4;
    let r = store.chunk_done(&b.id, 0, c, None).await.unwrap();
    assert!(r.ranges[0].followups.is_empty());
    assert_eq!((r.gave_up, r.ranges[0].gave_up), (4, 4));

    // Fill to the cap, then three more keys: given up at once.
    let many: Vec<FollowUp> = (0..MAX_FOLLOWUPS + 3)
        .map(|i| followup(&format!("key-{i:06}"), 1))
        .collect();
    let r = store
        .chunk_done(&b.id, 0, followup_chunk(many, vec![]), None)
        .await
        .unwrap();
    assert_eq!(r.ranges[0].followups.len(), MAX_FOLLOWUPS);
    assert_eq!((r.gave_up, r.ranges[0].gave_up), (7, 7));
    assert_eq!(r.ranges[0].followups[0], followup("key-000000", 1));
    // A key already present when the set is full is not a new key: nothing is given up.
    let r = store
        .chunk_done(
            &b.id,
            0,
            followup_chunk(vec![followup("key-000007", 3)], vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(r.gave_up, 7);
    assert_eq!(r.ranges[0].followups[7], followup("key-000007", 3));
}

/// Given-up keys are kept (the most recent `MAX_GAVE_UP_KEYS`, oldest first) and counted in full,
/// including the keys dropped by the follow-up cap.
pub async fn gave_up_keys_are_kept_bounded_and_counted<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    let mut r = store.start(&b.id, None, plan(), None).await.unwrap();
    assert!(r.gave_up_keys.is_empty());

    for batch in 0..3 {
        let keys: Vec<_> = (0..60).map(|i| key(&format!("g-{batch}-{i:02}"))).collect();
        let mut c = followup_chunk(vec![], vec![]);
        c.gave_up = 60;
        c.gave_up_keys = keys;
        r = store.chunk_done(&r.id, 0, c, None).await.unwrap();
    }
    assert_eq!(r.gave_up, 180);
    assert_eq!(r.gave_up_keys.len(), MAX_GAVE_UP_KEYS);
    let expected: Vec<_> = (0..3)
        .flat_map(|batch| (0..60).map(move |i| key(&format!("g-{batch}-{i:02}"))))
        .skip(80)
        .collect();
    assert_eq!(r.gave_up_keys, expected, "the last 100, oldest first");
    assert_eq!(
        store.get(&r.id).await.unwrap().unwrap().gave_up_keys,
        expected
    );

    // Keys over the follow-up cap are given up too: counted once, listed once.
    let many: Vec<FollowUp> = (0..MAX_FOLLOWUPS + 2)
        .map(|i| followup(&format!("key-{i:06}"), 1))
        .collect();
    let r = store
        .chunk_done(&r.id, 0, followup_chunk(many, vec![]), None)
        .await
        .unwrap();
    assert_eq!(r.gave_up, 182);
    assert_eq!(r.gave_up_keys.len(), MAX_GAVE_UP_KEYS);
    let tail = &r.gave_up_keys[MAX_GAVE_UP_KEYS - 2..];
    assert_eq!(
        tail,
        [
            key(&format!("key-{:06}", MAX_FOLLOWUPS)),
            key(&format!("key-{:06}", MAX_FOLLOWUPS + 1))
        ]
    );
    assert_eq!(
        r.gave_up_keys[MAX_GAVE_UP_KEYS - 3],
        expected[expected.len() - 1]
    );
}

/// Follow-ups are durable: `get` returns them, in the order they were inserted.
pub async fn followups_survive_a_reload<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, None, two_ranges(), None).await.unwrap();
    let mut c = chunk("a", 1, 0, false);
    c.requeue = vec![
        FollowUp {
            key: vec![Some("b".into()), None],
            attempts: 1,
        },
        followup("a", 2),
        followup("c", 1),
    ];
    let done = store.chunk_done(&b.id, 0, c, None).await.unwrap();
    let got = store.get(&b.id).await.unwrap().unwrap();
    assert_eq!(got, done);
    assert_eq!(
        got.ranges[0].followups,
        vec![
            FollowUp {
                key: vec![Some("b".into()), None],
                attempts: 1
            },
            followup("a", 2),
            followup("c", 1)
        ]
    );
    assert!(got.ranges[1].followups.is_empty());
    let listed = store.list(None, &[]).await.unwrap();
    assert_eq!(listed, vec![got]);
}

/// A terminal backfill refuses a chunk of any range, and stays as it was.
pub async fn chunk_done_on_a_terminal_backfill_is_invalid_transition<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    store.start(&b.id, None, two_ranges(), None).await.unwrap();
    store
        .chunk_done(&b.id, 1, chunk("p", 1, 0, false), None)
        .await
        .unwrap();
    let cancelled = store.cancel(&b.id).await.unwrap();
    for range in [0, 1] {
        assert!(is_invalid(
            store
                .chunk_done(&b.id, range, chunk("x", 1, 0, false), None)
                .await,
            BackfillState::Cancelled
        ));
        assert!(is_invalid(
            store
                .chunk_done(
                    &b.id,
                    range,
                    followup_chunk(vec![followup("q", 1)], vec![]),
                    None
                )
                .await,
            BackfillState::Cancelled
        ));
    }
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), cancelled);
}

pub async fn list_filters_by_source_and_state<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let (s, t) = (SourceId::from("s"), SourceId::from("t"));
    let a = store.create(new("s", "a")).await.unwrap(); // pending
    let b = store.create(new("s", "b")).await.unwrap(); // running
    store.start(&b.id, None, plan(), None).await.unwrap();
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
    store.start(&b.id, None, plan(), None).await.unwrap();
    store
        .chunk_done(&b.id, 0, chunk("1", 4, 1, false), None)
        .await
        .unwrap();
    let cancelled = store.cancel(&b.id).await.unwrap();

    assert!(is_invalid(
        store
            .chunk_done(&b.id, 0, chunk("2", 4, 0, false), None)
            .await,
        BackfillState::Cancelled
    ));
    assert!(is_invalid(
        store
            .chunk_done(&b.id, 0, chunk("3", 4, 0, true), None)
            .await,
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
    let noted = store
        .note_error(&b.id, "connecting failed", None)
        .await
        .unwrap();
    assert_eq!(noted.state, BackfillState::Pending);
    assert_eq!(noted.error.as_deref(), Some("connecting failed"));
    store.start(&b.id, None, plan(), None).await.unwrap();
    let noted = store
        .note_error(&b.id, "canceling statement due to statement timeout", None)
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
        .chunk_done(&b.id, 0, chunk("1", 1, 0, false), None)
        .await
        .unwrap();
    assert_eq!(done.error, None, "a durable chunk clears it");

    store.note_error(&b.id, "again", None).await.unwrap();
    let failed = store.fail(&b.id, "gave up", None).await.unwrap();
    assert_eq!(failed.error.as_deref(), Some("gave up"));
    assert_terminal(&store, &b.id, BackfillState::Failed).await;

    assert!(matches!(
        store.note_error("bf-0", "x", None).await,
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
    store.start(&b.id, None, plan(), None).await.unwrap();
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

/// `backfill:s` at `epoch`, the fence of a reader leader of source `s`.
fn leader(epoch: u64) -> WriterLease {
    WriterLease {
        writer: "backfill:s".into(),
        epoch,
    }
}

/// `r` was refused because the writer of [`leader`]`(4)` has a newer epoch.
fn is_fenced(r: &Result<impl std::fmt::Debug, BackfillError>, about: &str) -> bool {
    matches!(
        r,
        Err(BackfillError::Fenced { id, writer, epoch: 4 })
            if id == about && writer == "backfill:s"
    )
}

/// Once a newer leader took a backfill over, an older leader's `chunk_done` is refused with
/// `Fenced` and changes nothing: no cursor moves back, no settled range opens again, no follow-up
/// is settled or added, nothing is counted and the backfill does not complete. `record` is as in
/// [`fenced_fail_is_refused_once_a_newer_epoch_is_recorded`].
pub async fn stale_progress_is_refused_after_a_takeover<S: BackfillStore>(
    make: impl AsyncFn() -> S,
    record: impl AsyncFn(&S, &str, u64),
) {
    let (old, current) = (leader(4), leader(5));
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    // No epoch recorded yet, then its own: the fence passes.
    store
        .start(&b.id, None, two_ranges(), Some(&old))
        .await
        .unwrap();
    record(&store, "backfill:s", 4).await;
    store
        .chunk_done(&b.id, 0, chunk("c", 2, 0, false), Some(&old))
        .await
        .unwrap();

    // The takeover: the new leader starts from what the old one left, and moves on.
    record(&store, "backfill:s", 5).await;
    let taken = store
        .start(&b.id, None, plan(), Some(&current))
        .await
        .unwrap();
    assert_eq!(taken.ranges[0].cursor, Some(key("c")));
    let mut done = chunk("g", 3, 1, false);
    done.requeue = vec![followup("e", 1)];
    let moved = store
        .chunk_done(&b.id, 0, done, Some(&current))
        .await
        .unwrap();

    let plain = chunk("d", 2, 0, false);
    let last = chunk("l", 2, 0, true);
    let mut requeues = chunk("d", 2, 1, false);
    requeues.requeue = vec![followup("d", 1)];
    let mut gives_up = followup_chunk(vec![followup("f", 2)], vec![key("e")]);
    gives_up.gave_up = 1;
    gives_up.gave_up_keys = vec![key("e")];
    for late in [&plain, &last, &requeues, &gives_up] {
        let r = store.chunk_done(&b.id, 0, late.clone(), Some(&old)).await;
        assert!(is_fenced(&r, &b.id), "{late:?}: {r:?}");
        assert_eq!(
            store.get(&b.id).await.unwrap().unwrap(),
            moved,
            "{late:?} changed nothing"
        );
    }

    // Range 0 settles under the new leader, which then reads nothing more of it: a late chunk
    // that opened it again would keep the backfill from ever completing.
    store
        .chunk_done(&b.id, 0, chunk("l", 1, 0, true), Some(&current))
        .await
        .unwrap();
    let settled = store
        .chunk_done(
            &b.id,
            0,
            followup_chunk(vec![], vec![key("e")]),
            Some(&current),
        )
        .await
        .unwrap();
    assert!(settled.ranges[0].is_settled());
    // Nor does a late last chunk of the other range complete it.
    for (range, late) in [(0, &plain), (0, &requeues), (1, &last)] {
        let r = store
            .chunk_done(&b.id, range, late.clone(), Some(&old))
            .await;
        assert!(is_fenced(&r, &b.id), "range {range}, {late:?}: {r:?}");
        assert_eq!(store.get(&b.id).await.unwrap().unwrap(), settled);
    }

    let completed = store
        .chunk_done(&b.id, 1, chunk("z", 1, 0, true), Some(&current))
        .await
        .unwrap();
    assert_eq!(completed.state, BackfillState::Completed);
    // A terminal backfill stays an invalid transition, fenced or not.
    assert!(is_invalid(
        store.chunk_done(&b.id, 1, plain, Some(&old)).await,
        BackfillState::Completed
    ));
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), completed);
}

/// The other writes of a reader leader (`start`, `record_key`, `note_error`, `record_throttle`)
/// are fenced like its progress; without a fence they stay unconditional. `record` is as in
/// [`fenced_fail_is_refused_once_a_newer_epoch_is_recorded`].
pub async fn stale_writes_are_refused_after_a_takeover<S: BackfillStore>(
    make: impl AsyncFn() -> S,
    record: impl AsyncFn(&S, &str, u64),
) {
    let (old, current) = (leader(4), leader(5));
    let store = make().await;
    record(&store, "backfill:s", 5).await;
    // Another writer's epoch does not fence this one.
    record(&store, "backfill:other", 99).await;

    let b = store.create(new("s", "a")).await.unwrap();
    let r = store.start(&b.id, Some(7), two_ranges(), Some(&old)).await;
    assert!(is_fenced(&r, &b.id), "{r:?}");
    assert_eq!(
        store.get(&b.id).await.unwrap().unwrap(),
        b,
        "still pending, with no plan"
    );
    let started = store
        .start(&b.id, None, plan(), Some(&current))
        .await
        .unwrap();
    assert_eq!(started.ranges.len(), 1);

    let columns = || vec!["id".to_string()];
    let r = store
        .record_key(&b.id, KeySource::Declared, columns(), Some(&old))
        .await;
    assert!(is_fenced(&r, &b.id), "{r:?}");
    let r = store.note_error(&b.id, "stale", Some(&old)).await;
    assert!(is_fenced(&r, &b.id), "{r:?}");
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), started);
    let keyed = store
        .record_key(&b.id, KeySource::PrimaryKey, columns(), Some(&current))
        .await
        .unwrap();
    assert_eq!(keyed.key_columns, Some(columns()));
    let noted = store
        .note_error(&b.id, "current", Some(&current))
        .await
        .unwrap();
    assert_eq!(noted.error.as_deref(), Some("current"));
    let noted = store.note_error(&b.id, "unfenced", None).await.unwrap();
    assert_eq!(noted.error.as_deref(), Some("unfenced"));

    let source = SourceId::from("s");
    let paused = throttle_view(ThrottleMode::Paused, &["slot_lag"], 0);
    let running = throttle_view(ThrottleMode::Running, &[], 4);
    let r = store.record_throttle(&source, &paused, Some(&old)).await;
    assert!(is_fenced(&r, "s"), "{r:?}");
    assert_eq!(store.throttle(&source).await.unwrap(), None);
    store
        .record_throttle(&source, &running, Some(&current))
        .await
        .unwrap();
    let recorded = store.throttle(&source).await.unwrap();
    assert!(recorded.as_ref().is_some_and(|v| !v.differs(&running)));
    let r = store.record_throttle(&source, &paused, Some(&old)).await;
    assert!(is_fenced(&r, "s"), "{r:?}");
    assert_eq!(store.throttle(&source).await.unwrap(), recorded);
    store.record_throttle(&source, &paused, None).await.unwrap();
    let recorded = store.throttle(&source).await.unwrap();
    assert!(recorded.is_some_and(|v| !v.differs(&paused)));
}

pub async fn run_all<S: BackfillStore>(make: impl AsyncFn() -> S) {
    create_assigns_increasing_ids_and_pending(&make).await;
    create_initial_is_idempotent_per_key(&make).await;
    transitions_follow_the_state_machine(&make).await;
    chunk_done_accumulates_and_last_completes(&make).await;
    list_filters_by_source_and_state(&make).await;
    cancel_wins_over_a_later_chunk_done(&make).await;
    note_error_records_until_the_next_chunk(&make).await;
    start_records_the_plan_once(&make).await;
    chunk_done_per_range_completes_only_when_all_ranges_are_settled(&make).await;
    requeue_keeps_the_higher_attempts_and_cap_gives_up(&make).await;
    followups_survive_a_reload(&make).await;
    gave_up_keys_are_kept_bounded_and_counted(&make).await;
    chunk_done_on_a_terminal_backfill_is_invalid_transition(&make).await;
    record_key_fills_only_unset_key_columns(&make).await;
    start_refuses_an_empty_plan(&make).await;
    record_throttle_upserts_per_source_only_on_change(&make).await;
}

fn throttle_view(state: ThrottleMode, reasons: &[&str], limit: u32) -> ThrottleView {
    ThrottleView {
        state,
        reasons: reasons.iter().map(|r| (*r).to_owned()).collect(),
        limit,
        max: 4,
        updated_at: 0,
    }
}

/// `record_throttle` keeps one record per source; a view that changes nothing but `updated_at`
/// leaves the record (and its `updated_at`) as it was.
pub async fn record_throttle_upserts_per_source_only_on_change<S: BackfillStore>(
    make: impl AsyncFn() -> S,
) {
    let store = make().await;
    let (a, b) = (SourceId::from("a"), SourceId::from("b"));
    assert_eq!(
        store.throttle(&a).await.unwrap(),
        None,
        "nothing recorded yet"
    );

    let throttled = throttle_view(ThrottleMode::Throttled, &["slot_lag", "lock_waiters"], 2);
    store.record_throttle(&a, &throttled, None).await.unwrap();
    let first = store.throttle(&a).await.unwrap().expect("recorded");
    assert!(!first.differs(&throttled), "{first:?}");
    assert!(first.updated_at > 0, "stamped by the store");
    assert_eq!(store.throttle(&b).await.unwrap(), None, "per source");

    // The same view again, with another `updated_at`: nothing changes.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let again = ThrottleView {
        updated_at: first.updated_at + 1_000_000,
        ..throttled.clone()
    };
    store.record_throttle(&a, &again, None).await.unwrap();
    assert_eq!(store.throttle(&a).await.unwrap(), Some(first.clone()));

    // A change of the limit, the state or the reasons replaces it.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let paused = throttle_view(ThrottleMode::Paused, &["log_blocked"], 0);
    store.record_throttle(&a, &paused, None).await.unwrap();
    let second = store.throttle(&a).await.unwrap().expect("recorded");
    assert!(!second.differs(&paused), "{second:?}");
    assert!(second.updated_at > first.updated_at);

    let running = throttle_view(ThrottleMode::Running, &[], 4);
    store.record_throttle(&b, &running, None).await.unwrap();
    let b_view = store.throttle(&b).await.unwrap().expect("recorded");
    assert!(!b_view.differs(&running), "{b_view:?}");
    assert!(b_view.reasons.is_empty());
    assert!(
        !store.throttle(&a).await.unwrap().unwrap().differs(&paused),
        "another source's record leaves this one alone"
    );
}

/// `start` refuses a plan with no ranges and changes nothing: the backfill stays Pending with no
/// plan, so the next plan with ranges is still the first one recorded.
pub async fn start_refuses_an_empty_plan<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    let empty = StartPlan {
        ranges: Vec::new(),
        ..two_ranges()
    };
    assert!(matches!(
        store.start(&b.id, Some(5), empty.clone(), None).await,
        Err(BackfillError::EmptyPlan(id)) if id == b.id
    ));
    assert_eq!(
        store.get(&b.id).await.unwrap().unwrap(),
        b,
        "nothing changed"
    );

    let first = store.start(&b.id, None, plan(), None).await.unwrap();
    assert_eq!(first.ranges.len(), 1);
    assert_eq!(first.key_source, Some(KeySource::PrimaryKey));
    // Running with a plan: still refused, and the plan stays.
    assert!(matches!(
        store.start(&b.id, Some(9), empty, None).await,
        Err(BackfillError::EmptyPlan(_))
    ));
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), first);
}

/// `record_key` fills the key of a backfill planned without key columns (one planned before key
/// strategies existed) and changes nothing once they are set.
pub async fn record_key_fills_only_unset_key_columns<S: BackfillStore>(make: impl AsyncFn() -> S) {
    let store = make().await;
    let b = store.create(new("s", "a")).await.unwrap();
    let started = store.start(&b.id, None, plan(), None).await.unwrap();
    // `updated_at` is in microseconds: let the clock move.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let recorded = store
        .record_key(
            &b.id,
            KeySource::ReplicaIdentity,
            vec!["a".into(), "b".into()],
            None,
        )
        .await
        .unwrap();
    assert_eq!(recorded.key_source, Some(KeySource::ReplicaIdentity));
    assert_eq!(
        recorded.key_columns,
        Some(vec!["a".to_string(), "b".to_string()])
    );
    assert!(
        recorded.updated_at > started.updated_at,
        "recording the key bumps updated_at"
    );
    assert_eq!(store.get(&b.id).await.unwrap().unwrap(), recorded);

    // Set already: the first resolution wins, and nothing changes.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let again = store
        .record_key(&b.id, KeySource::PrimaryKey, vec!["id".into()], None)
        .await
        .unwrap();
    assert_eq!(again.key_source, Some(KeySource::ReplicaIdentity));
    assert_eq!(again.key_columns, recorded.key_columns);
    assert_eq!(again.updated_at, recorded.updated_at);

    // A plan with key columns is never overwritten either.
    let c = store.create(new("s", "c")).await.unwrap();
    store.start(&c.id, None, two_ranges(), None).await.unwrap();
    let kept = store
        .record_key(&c.id, KeySource::PrimaryKey, vec!["x".into()], None)
        .await
        .unwrap();
    assert_eq!(kept.key_source, Some(KeySource::Declared));
    assert_eq!(kept.key_columns, Some(vec!["id".to_string()]));

    // Empty columns record nothing.
    let d = store.create(new("s", "d")).await.unwrap();
    store.start(&d.id, None, plan(), None).await.unwrap();
    let unchanged = store
        .record_key(&d.id, KeySource::Declared, Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(unchanged.key_columns, None);
    assert_eq!(unchanged.key_source, Some(KeySource::PrimaryKey));

    // Terminal: refused; missing: not found.
    store.cancel(&d.id).await.unwrap();
    assert!(is_invalid(
        store
            .record_key(&d.id, KeySource::PrimaryKey, vec!["id".into()], None)
            .await,
        BackfillState::Cancelled
    ));
    assert!(matches!(
        store
            .record_key("bf-999", KeySource::PrimaryKey, vec!["id".into()], None)
            .await,
        Err(BackfillError::NotFound(_))
    ));
}
