//! Python functions in a replay, by the real program: one replay runs them in walle's own process,
//! one in a process pool. Needs the environment that `just ci-python` makes, and no Docker: the log
//! is written beforehand, and walle runs without the reader, which would need the source.

use walle_core::log::WriterLease;
use walle_core::schema::{Column, NewSchema};
use walle_core::{Position, Row, Value};

use super::*;

/// Two outputs of each change: the row with one more column, and a copy of it that says so.
const FUNCTION: &str = r#"
import walle
from walle_types.e2e import ItemsChange


@walle.transform
def twice(change: ItemsChange) -> list[walle.Out]:
    if isinstance(change, walle.Delete):
        return [walle.Out.of(change)]
    row: dict[str, object] = dict(change.after)
    return [
        walle.Out.of(change, after={**row, "which": "first"}),
        walle.Out.of(change, after={**row, "which": "second"}),
    ]
"#;

async fn replayed_through_python(runtime: &str) {
    const ROWS: u64 = 10;
    init_tracing();
    let dir = tempfile::tempdir().expect("tempdir");
    let function = dir.path().join("twice.py");
    std::fs::write(&function, FUNCTION).expect("the function");
    let (live_server, live) = Hook::start().await;
    let (side_server, side) = Hook::start().await;
    let yaml = format!(
        r#"
system_db: "sqlite://{db}"
log: {{ partitions: {PARTITIONS}, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "postgres://nobody@127.0.0.1:1/away", publication: p }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: webhook, config: {{ url: "{live}/hook" }} }}
    functions:
      - {{ path: "{function}", function: twice, timeout: 30s }}
    python: {{ runtime: {runtime} }}
    replay:
      targets:
        side: {{ kind: webhook, config: {{ url: "{side}/side" }} }}
"#,
        db = dir.path().join("walle.db").display(),
        function = function.display(),
        live = live_server.uri(),
        side = side_server.uri(),
    );
    let config = Config::parse_with_env(&yaml, |_| None).expect("a valid config");
    let mut out = Vec::new();
    run_migrate(&config, false, false, false, &mut out)
        .await
        .expect("walle migrate");
    let system = SystemDb::connect(&config, Purpose::Cli).await;
    let system = system.expect("the system DB");
    let column = |name: &str, key| Column {
        name: name.into(),
        type_name: "int4".into(),
        nullable: false,
        key_ordinal: key,
        source: serde_json::json!({}),
    };
    let schemas = system.schemas(PoolRole::Api).await.expect("the schemas");
    schemas
        .register(NewSchema {
            source_id: SourceId::from("e2e"),
            namespace: "public".into(),
            table: "items".into(),
            columns: vec![column("id", Some(1)), column("v", None)],
            first_position: Position::postgres(1, 0),
        })
        .await
        .expect("a schema");
    let namespaces = system.log_namespaces(PoolRole::Api).await.expect("the log");
    let log = namespaces.open(&SourceId::from("e2e")).await;
    let log = log.expect("a namespace");
    let changes = (1..=ROWS)
        .map(|n| {
            let id = i64::try_from(n).unwrap();
            let mut change = walle_testkit::change("e2e", 100 + n, id);
            change.namespace = "public".into();
            change.table = "items".into();
            change.after = Some(Row(vec![Value::Int(id), Value::Int(0)]));
            change
        })
        .collect();
    let writer = WriterLease {
        writer: "reader:e2e".into(),
        epoch: 1,
    };
    log.append(&writer, 0, changes).await.expect("append");

    let venv = std::env::var("WALLE_PYTHON_VENV").unwrap_or_else(|_| {
        let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let venv = repo.join("python/walle-sdk/.venv");
        venv.to_str().expect("a path").to_owned()
    });
    let bin = env!("CARGO_BIN_EXE_walle").as_ref();
    let env = [("WALLE_PYTHON_VENV", venv.as_str())];
    let mut walle = Proc::spawn_bin(bin, &yaml, "10s", &["--roles=worker"], &env);
    // The interpreter, the type checker and the functions are loaded first.
    let outputs = 2 * ROWS as usize;
    until_within(Duration::from_secs(120), "live delivers", || {
        assert!(walle.running(), "walle exited");
        live.got().len() == outputs
    })
    .await;

    let replays = system.replays(PoolRole::Api).await.expect("the replays");
    let spec = ReplaySpec {
        pipeline: PIPELINE.into(),
        target: Some("side".into()),
        selection: Selection::Offsets,
        ranges: vec![ReplayRange {
            partition: 0,
            from: Offset(0),
            to: Offset(ROWS),
            cursor: None,
        }],
        tables: vec![],
        keys: vec![],
        rate: None,
        from_log_start: false,
    };
    let created = replays.create(&SourceId::from("e2e"), spec, None).await;
    let id = created.expect("a replay").id;
    let deadline = Instant::now() + Duration::from_secs(120);
    let replay = loop {
        let replay = replays.get(&id).await.expect("the store").expect("it");
        if replay.state.is_terminal() {
            break replay;
        }
        assert!(walle.running(), "walle exited");
        assert!(Instant::now() < deadline, "it does not end: {replay:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(replay.state, ReplayState::Completed, "{replay:?}");
    assert_eq!(replay.counters.delivered, ROWS, "changes, not outputs");

    // By offset and output.
    let place = |g: &Got| {
        let index = g.change["output_index"].as_u64().unwrap_or(0);
        (g.at(), index)
    };
    let live: BTreeMap<_, _> = live.got().into_iter().map(|g| (place(&g), g)).collect();
    let side = side.got();
    assert_eq!(live.len(), outputs);
    assert_eq!(side.len(), outputs);
    let mut keys = BTreeSet::new();
    for got in &side {
        let live = &live[&place(got)];
        assert_eq!(live.replay_of(), None);
        let which = ["first", "second"][usize::try_from(place(got).1).unwrap()];
        for change in [&got.change, &live.change] {
            assert_eq!(change["after"]["which"]["v"], which, "{change}");
        }
        assert_eq!(got.change["after"], live.change["after"]);
        assert_eq!(got.header("walle-replay-id"), Some(id.0.as_str()));
        assert_eq!(got.header("walle-epoch"), None);
        assert_eq!(got.change["replay"]["id"], id.0.as_str());
        assert_eq!(got.replay_of(), Some(live.key()));
        keys.insert(got.key());
        assert_ne!(got.key(), live.key());
    }
    assert_eq!(keys.len(), outputs, "a key for each output");
    walle.terminate().await;
}

#[tokio::test]
async fn e2e_replay_runs_python_functions_in_process() {
    replayed_through_python("in_process").await;
}

#[tokio::test]
async fn e2e_replay_runs_python_functions_in_a_process_pool() {
    replayed_through_python("process_pool").await;
}
