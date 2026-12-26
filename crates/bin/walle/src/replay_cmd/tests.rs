use super::*;
use walle_api::catalog::Catalog;
use walle_core::Position;
use walle_core::audit::{AuditFilter, AuditResult};
use walle_core::control::ControlStore as _;
use walle_core::instances::{Instance, InstanceRegistry as _};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces as _, WriterLease};
use walle_core::replay::{
    LossReport, ReplayCounters, ReplayFailure, ReplayId, ReplayStore as _, Undelivered, WaitReason,
    Waiting,
};
use walle_core::retention::LogRetention as _;
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_testkit::{
    MemoryAudit, MemoryControls, MemoryInstances, MemoryLog, MemoryReplays, MemorySchemaRegistry,
};

const LONG_AGO: &str = "2000-01-01T00:00:00Z";
/// Key values no output may hold.
const SECRET: &str = "s3cretkey";

fn yaml(keep: &str) -> String {
    format!(
        "
system_db: postgres://u@h/db
log: {{ partitions: 2, retention: {{ keep: {keep} }} }}
sources:
  - {{ id: main, kind: postgres, connection: 'postgres://u@h/app', publication: pub }}
pipelines:
  - id: orders
    source: main
    sink: {{ kind: webhook, config: {{ url: 'http://x' }} }}
    replay: {{ targets: {{ side: {{ kind: stdout }} }} }}
"
    )
}

fn column(name: &str, type_name: &str, key_ordinal: Option<u16>, typmod: Option<i64>) -> Column {
    Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: false,
        key_ordinal,
        source: typmod.map_or_else(
            || serde_json::json!({}),
            |t| serde_json::json!({ "typmod": t }),
        ),
    }
}

/// `main` with `public.orders` (keyed by `id int8`) and `public.wide` (keyed by
/// `id numeric(38,0)`); partition 0 holds offsets 0..4 in two batches, partition 1 0..2.
struct Fixture {
    catalog: Catalog,
    log: Arc<MemoryLog>,
    logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
    replays: MemoryReplays,
    schemas: MemorySchemaRegistry,
    instances: MemoryInstances,
    controls: MemoryControls,
    audit: MemoryAudit,
    resolves: Semaphore,
}

/// What a command wrote, and how it ended.
struct Ran {
    out: String,
    err: String,
    result: Result<(), ReplayCliError>,
}

impl Ran {
    fn ok(self) -> (String, String) {
        self.result.expect("the command succeeds");
        (self.out, self.err)
    }

    fn error(&self) -> String {
        self.result
            .as_ref()
            .expect_err("the command fails")
            .to_string()
    }

    /// Everything the process would have shown of this command.
    fn everything(&self) -> String {
        let failed = self
            .result
            .as_ref()
            .err()
            .map(|e| format!("{e} {e:?}"))
            .unwrap_or_default();
        format!("{}{}{failed}", self.out, self.err)
    }
}

impl Fixture {
    async fn new() -> Self {
        Self::keeping("1h").await
    }

    async fn keeping(keep: &str) -> Self {
        let config = Config::parse_with_env(&yaml(keep), |_| None).unwrap();
        let log = Arc::new(MemoryLog::new(2));
        let view = log.open(&"main".into()).await.unwrap();
        let schemas = MemorySchemaRegistry::new();
        for (table, key) in [
            ("orders", column("id", "int8", Some(1), None)),
            // numeric(38,0): `((38 << 16) | 0) + 4`.
            (
                "wide",
                column("id", "numeric", Some(1), Some((38 << 16) + 4)),
            ),
        ] {
            schemas
                .register(NewSchema {
                    source_id: SourceId::from("main"),
                    namespace: "public".into(),
                    table: table.into(),
                    columns: vec![key, column("note", "text", None, None)],
                    first_position: Position::postgres(1, 0),
                })
                .await
                .unwrap();
        }
        let instances = MemoryInstances::new();
        let report = serde_json::json!({
            "readiness": walle_core::health::Readiness::new().report(),
            "totals": walle_core::instances::Totals::default(),
            "slots": [], "paused": {}, "pipelines": ["orders"],
        });
        // A walle that runs the replays, in single mode.
        let worker = Instance {
            id: uuid::Uuid::from_u128(1),
            hostname: "host".into(),
            version: "0".into(),
            roles: vec!["worker".into()],
            started_at: 1,
            last_seen: 0,
            config_digest: String::new(),
            report: serde_json::from_value(report).unwrap(),
        };
        instances.heartbeat(&worker).await.unwrap();
        let fixture = Self {
            catalog: crate::describe::catalog(&config).unwrap(),
            logs: BTreeMap::from([("main".into(), view)]),
            replays: MemoryReplays::new(log.clone()),
            schemas,
            instances,
            controls: MemoryControls::new(),
            audit: MemoryAudit::new(),
            resolves: Semaphore::new(ops::MAX_CONCURRENT_RESOLVES),
            log,
        };
        fixture.append(0, 1..3).await;
        fixture.append(0, 3..5).await;
        fixture.append(1, 5..7).await;
        fixture
    }

    async fn append(&self, partition: u32, lsns: std::ops::Range<u64>) {
        let lease = WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        };
        let batch = lsns.map(|n| walle_testkit::change("main", n, 1)).collect();
        self.logs[&"main".into()]
            .append(&lease, partition, batch)
            .await
            .unwrap();
    }

    /// Partition 0 loses its first batch.
    async fn trim(&self) {
        let group = ConsumerGroup("orders".into());
        let lease = ConsumerLease {
            member: "m".into(),
            epoch: 1,
        };
        let view = &self.logs[&"main".into()];
        view.join(&group, &lease, 0).await.unwrap();
        view.commit(&group, &lease, 0, Offset(2)).await.unwrap();
        let namespaces = self.log.namespaces().await.unwrap();
        let main = namespaces.iter().find(|n| n.id == "main").unwrap();
        self.log
            .trim(main.base, Duration::ZERO, 10, None)
            .await
            .unwrap();
    }

    fn env(&self) -> Env<'_> {
        Env {
            deps: Deps {
                catalog: &self.catalog,
                logs: &self.logs,
                replays: &self.replays,
                schemas: &self.schemas,
                instances: &self.instances,
                controls: &self.controls,
                cluster: None,
                retention: self.log.as_ref(),
                resolves: &self.resolves,
            },
            audit: &self.audit,
            actor: "alice",
            config: Path::new("walle.yaml"),
        }
    }

    /// Run with `answer` on standard input, which is a terminal when `interactive`.
    async fn run_with(&self, action: ReplayAction, answer: &str, interactive: bool) -> Ran {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let mut input = answer.as_bytes();
        let io = Io {
            input: &mut input,
            interactive,
            out: &mut out,
            err: &mut err,
        };
        let result = run_replay(self.env(), action, io).await;
        Ran {
            out: String::from_utf8(out).unwrap(),
            err: String::from_utf8(err).unwrap(),
            result,
        }
    }

    async fn run(&self, action: ReplayAction) -> Ran {
        self.run_with(action, "", false).await
    }

    async fn stored(&self) -> Vec<Replay> {
        self.replays.list(None, &[]).await.unwrap()
    }

    /// Starts a replay of everything and gives its id.
    async fn started(&self) -> String {
        self.run(start(yes())).await.ok();
        self.stored().await.last().unwrap().id.0.clone()
    }

    async fn audited(&self) -> Vec<(String, AuditResult)> {
        let filter = AuditFilter {
            after: None,
            limit: 100,
            actor: None,
            action: None,
        };
        let mut rows = self.audit.list(filter).await.unwrap();
        rows.reverse();
        rows.into_iter().map(|r| (r.action, r.result)).collect()
    }
}

fn args() -> StartArgs {
    StartArgs {
        pipeline: "orders".into(),
        since: Some(LONG_AGO.into()),
        ..StartArgs::default()
    }
}

fn yes() -> StartArgs {
    StartArgs {
        yes: true,
        ..args()
    }
}

fn start(args: StartArgs) -> ReplayAction {
    ReplayAction::Start(args)
}

fn dry(args: StartArgs) -> ReplayAction {
    start(StartArgs {
        dry_run: true,
        ..args
    })
}

fn status(id: &str, json: bool) -> ReplayAction {
    ReplayAction::Status {
        id: id.into(),
        json,
    }
}

fn list(state: Vec<StateArg>, json: bool) -> ReplayAction {
    ReplayAction::List {
        pipeline: None,
        state,
        json,
    }
}

fn cancel(id: &str, yes: bool) -> ReplayAction {
    ReplayAction::Cancel { id: id.into(), yes }
}

fn json(text: &str) -> Json {
    serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

fn fields(value: &Json) -> Vec<&str> {
    let mut fields: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    fields
}

#[tokio::test]
async fn a_dry_run_prints_ranges_bound_and_destination_and_stores_nothing() {
    let fixture = Fixture::new().await;
    let (out, err) = fixture.run(dry(args())).await.ok();
    assert_eq!(
        out,
        "pipeline: orders\n\
         destination: the pipeline's own sink (webhook, at_least_once), as configured in \
         walle.yaml\n\
         selection: appended since 2000-01-01T00:00:00Z until now\n\
         tables: every table\n\
         keys: every key\n\
         partition 0: offsets 0..4 (4 entries)\n\
         partition 1: offsets 0..2 (2 entries)\n\
         up to 6 entries, before the table, key and pipeline filters\n\
         An open end is taken again when the replay starts.\n\
         Replayed changes go out beside live ones: walle does not pause live delivery or order \
         the two.\n"
    );
    assert_eq!(err, "");
    assert!(fixture.stored().await.is_empty());
    assert_eq!(
        fixture.audited().await,
        [("replay.start".to_owned(), AuditResult::Ok)]
    );
}

#[tokio::test]
async fn a_dry_run_names_the_target_and_ranges() {
    let fixture = Fixture::new().await;
    let request = StartArgs {
        since: None,
        range: vec![parse_range("0:1..3").unwrap()],
        target: Some("side".into()),
        rate: Some(5),
        ..args()
    };
    let (out, _) = fixture.run(dry(request)).await.ok();
    assert!(
        out.contains("destination: replay target side (stdout, "),
        "{out}"
    );
    assert!(out.contains("selection: offset ranges\n"), "{out}");
    assert!(out.contains("rate: 5 changes per second\n"), "{out}");
    assert!(
        out.contains("partition 0: offsets 1..3 (2 entries)\n"),
        "{out}"
    );
    assert!(!out.contains("An open end"), "{out}");
}

#[tokio::test]
async fn a_dry_run_as_json_is_the_apis_preview_alone_on_stdout() {
    let fixture = Fixture::new().await;
    let request = StartArgs {
        json: true,
        ..args()
    };
    let (out, err) = fixture.run(dry(request)).await.ok();
    assert_eq!(
        json(&out),
        serde_json::json!({
            "ranges": [
                { "partition": 0, "from": 0, "to": 4 },
                { "partition": 1, "from": 0, "to": 2 },
            ],
            "max_entries": 6,
            "routed_by": [],
        })
    );
    assert!(err.contains("go out beside live ones"), "{err}");
}

/// The route's topic takes the place of the target's: whoever previews or starts a replay to the
/// target is told, before the question. The pipeline's own sink is what it is, and a route that
/// sets headers changes nothing.
#[cfg(feature = "kafka")]
#[tokio::test]
async fn a_route_that_replaces_the_targets_address_is_told() {
    const TOLD: &str = "warning: the pipeline's route sets topic, which takes the place of the \
                        target's own: replayed changes may go to the same place as live ones\n";
    let routed = |route: &str| {
        yaml("1h")
            .replace(
                "kind: stdout",
                "kind: kafka, config: { brokers: 'b:1', topic: side }",
            )
            .replace(
                "kind: webhook, config: { url: 'http://x' }",
                "kind: kafka, config: { brokers: 'b:1', topic: live }",
            )
            + &format!("    route: {{ {route} }}\n")
    };
    let mut fixture = Fixture::new().await;
    let catalog = |route: &str| {
        let config = Config::parse_with_env(&routed(route), |_| None).unwrap();
        crate::describe::catalog(&config).unwrap()
    };
    fixture.catalog = catalog("topic: \"'live'\"");
    let to_side = || StartArgs {
        target: Some("side".into()),
        ..args()
    };
    let (out, _) = fixture.run(dry(to_side())).await.ok();
    assert!(out.contains(TOLD), "{out}");
    let ran = fixture.run_with(start(to_side()), "n\n", true).await;
    let (told, asked) = (ran.out.find(TOLD), ran.out.find("Start this replay?"));
    assert!(told.is_some() && told < asked, "{}", ran.out);
    let as_json = StartArgs {
        json: true,
        ..to_side()
    };
    let (out, err) = fixture.run(dry(as_json)).await.ok();
    assert_eq!(json(&out)["routed_by"], serde_json::json!(["topic"]));
    assert!(err.contains(TOLD), "{err}");
    let (out, _) = fixture.run(dry(args())).await.ok();
    assert!(!out.contains("warning"), "{out}");
    // It is told of the replay too, as long as it is there.
    let to_side_now = StartArgs {
        yes: true,
        ..to_side()
    };
    fixture.run(start(to_side_now)).await.ok();
    let id = fixture.stored().await[0].id.0.clone();
    let (out, _) = fixture.run(status(&id, false)).await.ok();
    assert!(out.contains(&TOLD.replace("warning", "routed")), "{out}");
    let (out, _) = fixture.run(list(Vec::new(), false)).await.ok();
    assert!(out.contains("\trouted by: topic"), "{out}");
    fixture.catalog = catalog("headers: \"{'a': 'b'}\"");
    let (out, _) = fixture.run(dry(to_side())).await.ok();
    assert!(!out.contains("warning"), "{out}");
}

#[tokio::test]
async fn start_asks_on_a_terminal() {
    let fixture = Fixture::new().await;
    for answer in ["", "n\n", "nope\n"] {
        let ran = fixture.run_with(start(args()), answer, true).await;
        assert!(ran.out.contains("Start this replay? [y/N] "), "{}", ran.out);
        assert!(
            matches!(ran.result, Err(ReplayCliError::Aborted)),
            "{answer:?}"
        );
        assert!(fixture.stored().await.is_empty());
    }
    let (out, _) = fixture.run_with(start(args()), "y\n", true).await.ok();
    let stored = fixture.stored().await;
    assert_eq!(stored.len(), 1);
    assert!(out.contains("up to 6 entries"), "{out}");
    assert!(
        out.ends_with(&format!("{}\torders\tpending\n", stored[0].id)),
        "{out}"
    );
    assert_eq!(stored[0].created_by.as_deref(), Some("alice"));
}

#[tokio::test]
async fn start_without_a_terminal_needs_yes() {
    let fixture = Fixture::new().await;
    // What stands on a standard input that is no terminal is not an answer.
    let ran = fixture.run_with(start(args()), "y\n", false).await;
    assert_eq!(
        ran.error(),
        "not confirmed: pass --yes to start a replay without a terminal"
    );
    assert!(ran.out.contains("up to 6 entries"), "{}", ran.out);
    assert!(!ran.out.contains("[y/N]"), "{}", ran.out);
    assert!(fixture.stored().await.is_empty());

    fixture.run(start(yes())).await.ok();
    assert_eq!(fixture.stored().await.len(), 1);
}

#[tokio::test]
async fn a_start_as_json_is_the_apis_replay_alone_on_stdout() {
    let fixture = Fixture::new().await;
    let request = StartArgs {
        json: true,
        ..args()
    };
    let (out, err) = fixture.run_with(start(request), "y\n", true).await.ok();
    assert!(err.contains("Start this replay? [y/N] "), "{err}");
    assert!(err.contains("up to 6 entries"), "{err}");
    let view = json(&out);
    assert_eq!(
        fields(&view),
        [
            "counts_final",
            "created_at",
            "created_by",
            "delivered",
            "delivery",
            "entries_left",
            "epoch",
            "error",
            "filtered",
            "finished_at",
            "held_bytes",
            "held_entries",
            "id",
            "key_count",
            "next_step",
            "pipeline",
            "ranges",
            "rate",
            "routed_by",
            "selection",
            "skipped",
            "source",
            "state",
            "tables",
            "target",
            "undelivered",
            "undelivered_ranges",
            "updated_at",
            "waiting",
            "warning",
        ]
    );
    assert_eq!(view["state"], "pending");
    assert_eq!(view["entries_left"], 6);

    let id = view["id"].as_str().unwrap();
    let (out, _) = fixture.run(status(id, true)).await.ok();
    assert_eq!(fields(&json(&out)), fields(&view));
    let (out, _) = fixture.run(list(Vec::new(), true)).await.ok();
    assert_eq!(fields(&json(&out)[0]), fields(&view));
}

#[tokio::test]
async fn trimmed_offsets_name_each_partition_and_the_hint() {
    let fixture = Fixture::new().await;
    fixture.trim().await;
    let request = StartArgs {
        since: None,
        range: vec![parse_range("0:1..").unwrap()],
        ..yes()
    };
    let ran = fixture.run(start(request.clone())).await;
    assert_eq!(
        ran.error(),
        "replay_range_trimmed: entries of the selection were trimmed\n  \
         partition 0: asked for offset 1; the log starts at 2\n\
         pass --from-log-start to replay what is left"
    );
    assert!(fixture.stored().await.is_empty());

    let from_log_start = StartArgs {
        from_log_start: true,
        ..request
    };
    let (out, _) = fixture.run(start(from_log_start)).await.ok();
    assert!(out.contains("partition 0: offsets 2..4"), "{out}");
}

#[tokio::test]
async fn a_trimmed_time_range_says_what_keep_zero_means() {
    let fixture = Fixture::keeping("0s").await;
    fixture.trim().await;
    let error = fixture.run(dry(args())).await.error();
    assert!(
        error.contains("partition 0: asked for what was appended since 2000-01-01T00:00:00Z; the log starts at 2 (oldest retained entry appended at "),
        "{error}"
    );
    assert!(
        error.contains("pass --from-log-start to replay what is left\n"),
        "{error}"
    );
    assert!(error.ends_with(ops::KEEP_IS_ZERO), "{error}");
}

#[tokio::test]
async fn an_unrecorded_trim_is_told_as_a_possibility() {
    let fixture = Fixture::new().await;
    let namespaces = fixture.log.namespaces().await.unwrap();
    let main = namespaces.iter().find(|n| n.id == "main").unwrap();
    fixture.log.test_trim_unrecorded(main.base, Offset(2)).await;
    let error = fixture.run(dry(args())).await.error();
    assert!(
        error.starts_with(
            "replay_range_trimmed: entries of the selection may have been deleted\n  \
             partition 0: asked for what was appended since"
        ),
        "{error}"
    );
}

#[tokio::test]
async fn keys_are_kept_exactly_as_typed() {
    let fixture = Fixture::new().await;
    for (table, typed, kept) in [
        (
            "public.orders",
            r#"{"id": 9223372036854775807}"#,
            "9223372036854775807",
        ),
        (
            "public.orders",
            r#"{"id": "9007199254740993"}"#,
            "9007199254740993",
        ),
        (
            "public.wide",
            r#"{"id": 123456789012345678901234567890}"#,
            "123456789012345678901234567890",
        ),
    ] {
        let request = StartArgs {
            table: vec![table.into()],
            key: vec![typed.into()],
            ..yes()
        };
        let ran = fixture.run(start(request)).await;
        ran.result.unwrap();
        let stored = fixture.stored().await;
        let keys = stored.last().unwrap().keys.as_ref().unwrap();
        let value = &keys[0]["id"];
        assert_eq!(value.to_string().trim_matches('"'), kept, "{table}");
    }
}

#[tokio::test]
async fn no_output_holds_a_key() {
    let fixture = Fixture::new().await;
    let keyed = |key: &str| StartArgs {
        table: vec!["public.orders".into()],
        key: vec![key.into()],
        ..yes()
    };
    let secret_number = "424242424242";
    let ran = fixture
        .run(start(keyed(&format!(r#"{{"id": {secret_number}}}"#))))
        .await;
    assert!(ran.result.is_ok());
    assert!(ran.out.contains("keys: 1 (not shown)"), "{}", ran.out);
    assert!(
        !ran.everything().contains(secret_number),
        "{}",
        ran.everything()
    );
    let id = fixture.stored().await[0].id.0.clone();
    for action in [
        status(&id, false),
        status(&id, true),
        list(Vec::new(), false),
        list(Vec::new(), true),
        cancel(&id, true),
    ] {
        let ran = fixture.run(action).await;
        assert!(ran.result.is_ok());
        assert!(
            !ran.everything().contains(secret_number),
            "{}",
            ran.everything()
        );
    }

    // Keys that are refused, at each place that reads or checks them.
    for bad in [
        SECRET.to_owned(),
        format!("\"{SECRET}\""),
        format!("{{\"id\": {SECRET}}}"),
        format!("{{\"id\": \"{SECRET}\"}}"),
        format!("{{\"{SECRET}\": 1}}"),
        format!("[\"{SECRET}\"]"),
    ] {
        let ran = fixture.run(start(keyed(&bad))).await;
        let error = ran.error();
        assert!(error.starts_with("--key: "), "{bad}: {error}");
        assert!(!ran.everything().contains(SECRET), "{}", ran.everything());
    }
    let stray = StartArgs {
        extra: vec![format!("{SECRET}}}")],
        ..keyed("{\"id\":")
    };
    let ran = fixture.run(start(stray.clone())).await;
    assert!(ran.error().contains("--key"), "{}", ran.error());
    assert!(!ran.everything().contains(SECRET), "{}", ran.everything());
    assert!(!format!("{stray:?}").contains(SECRET));
    assert!(!format!("{:?}", keyed(SECRET)).contains(SECRET));
    assert_eq!(fixture.stored().await.len(), 1);
}

#[tokio::test]
async fn keys_come_from_a_file_or_standard_input() {
    let fixture = Fixture::new().await;
    let file = std::env::temp_dir().join(format!("walle-replay-keys-{}", uuid::Uuid::now_v7()));
    let from = |path: &Path| StartArgs {
        table: vec!["public.orders".into()],
        keys_file: Some(path.to_owned()),
        ..yes()
    };
    for (text, count) in [
        ("[{\"id\": 1}, {\"id\": 2}]\n", 2),
        ("{\"id\": 1}\n{\"id\": 2}\n{\"id\": 3}\n", 3),
    ] {
        std::fs::write(&file, text).unwrap();
        fixture.run(start(from(&file))).await.ok();
        let stored = fixture.stored().await;
        assert_eq!(stored.last().unwrap().keys.as_ref().unwrap().len(), count);
        fixture
            .run_with(start(from(Path::new("-"))), text, false)
            .await
            .ok();
        let stored = fixture.stored().await;
        assert_eq!(stored.last().unwrap().keys.as_ref().unwrap().len(), count);
    }
    let before = fixture.stored().await.len();
    // Nothing in the file must not select every key.
    for (text, expected) in [
        ("", "--keys-file: there is no key in it"),
        ("[]\n", "--keys-file: there is no key in it"),
        (
            "{\"id\": 1}\n{\"id\": s3cretkey}\n",
            "--keys-file: not JSON at line 2",
        ),
        (
            "[{\"id\": 1}, \"s3cretkey\"]",
            "--keys-file: key 2 is not a JSON object",
        ),
    ] {
        std::fs::write(&file, text).unwrap();
        let ran = fixture.run(start(from(&file))).await;
        assert_eq!(ran.error(), expected);
        assert!(!ran.everything().contains(SECRET), "{}", ran.everything());
    }
    std::fs::remove_file(&file).unwrap();
    let error = fixture.run(start(from(&file))).await.error();
    assert!(error.starts_with("--keys-file: cannot read "), "{error}");
    assert_eq!(fixture.stored().await.len(), before);
}

#[tokio::test]
async fn refusals_name_their_flag() {
    let fixture = Fixture::new().await;
    let with = |change: &dyn Fn(&mut StartArgs)| {
        let mut args = yes();
        change(&mut args);
        args
    };
    let cases = [
        (with(&|a| a.since = Some("yesterday".into())), "--since: "),
        (
            with(&|a| a.until = Some("2000-01-01T00:00:00".into())),
            "--until: ",
        ),
        (
            with(&|a| a.until = Some("1999-01-01T00:00:00Z".into())),
            "--until: ",
        ),
        (with(&|a| a.rate = Some(0)), "--rate "),
        (
            with(&|a| a.table = vec!["public.ghost".into()]),
            "--table: ",
        ),
        (with(&|a| a.table = vec!["orders".into()]), "--table: "),
        (with(&|a| a.key = vec!["{\"id\": 1}".into()]), "--key: "),
        (
            with(&|a| {
                a.since = None;
                a.range = vec![parse_range("0:3..1").unwrap()];
            }),
            "--range: ",
        ),
        (
            with(&|a| a.target = Some("ghost".into())),
            "--target: pipeline orders has no replay target \"ghost\"",
        ),
        (
            with(&|a| a.pipeline = "ghost".into()),
            "--pipeline: pipeline \"ghost\" is not in the config walle.yaml",
        ),
    ];
    for (args, start_of) in cases {
        let error = fixture.run(start(args)).await.error();
        assert!(error.starts_with(start_of), "{start_of}: {error}");
    }
    assert!(fixture.stored().await.is_empty());
    let ran = fixture
        .run(ReplayAction::List {
            pipeline: Some("ghost".into()),
            state: Vec::new(),
            json: false,
        })
        .await;
    assert!(ran.error().contains("not in the config"), "{}", ran.error());
    assert_eq!(
        fixture.run(status("rp-9-0", false)).await.error(),
        "replay \"rp-9-0\" not found"
    );
    assert_eq!(
        fixture.run(cancel("rp-9-0", true)).await.error(),
        "replay \"rp-9-0\" not found"
    );
}

#[tokio::test]
async fn a_start_whose_outcome_is_unknown_says_to_check_the_list() {
    let fixture = Fixture::new().await;
    fixture.replays.test_lose_create_answers();
    let error = fixture.run(start(yes())).await.error();
    assert!(
        error.contains("check `walle replay list` before trying again"),
        "{error}"
    );
}

#[tokio::test]
async fn list_is_newest_first_and_filters_after_reading_again() {
    let fixture = Fixture::new().await;
    let first = fixture.started().await;
    let second = fixture.started().await;
    let (out, _) = fixture.run(list(Vec::new(), false)).await.ok();
    assert_eq!(
        out,
        format!("{second}\torders\tpending\t-\t0\t6\n{first}\torders\tpending\t-\t0\t6\n")
    );
    fixture.run(cancel(&first, true)).await.ok();
    let (out, _) = fixture
        .run(list(vec![StateArg::Cancelled], false))
        .await
        .ok();
    assert!(out.starts_with(&first) && out.lines().count() == 1, "{out}");
    // One that ends between the list and its progress is not shown as open.
    fixture.replays.test_cancel_after_next_read();
    let (out, _) = fixture.run(list(vec![StateArg::Pending], false)).await.ok();
    assert_eq!(out, "");
}

#[tokio::test]
async fn status_shows_what_the_apis_detail_shows() {
    let fixture = Fixture::new().await;
    let request = StartArgs {
        table: vec!["public.orders".into()],
        key: vec!["{\"id\": 1}".into()],
        ..yes()
    };
    fixture.run(start(request)).await.ok();
    let id = fixture.stored().await[0].id.clone();
    fixture.replays.claim_running(&id, 1, 1).await.unwrap();
    fixture
        .replays
        .progress(&id, 1, ReplayCounters::default(), true)
        .await
        .unwrap();
    fixture
        .replays
        .finish(&id, 1, ReplayState::Completed, None)
        .await
        .unwrap();
    let warning = fixture.stored().await[0].warning().unwrap();
    let (out, _) = fixture.run(status(&id.0, false)).await.ok();
    for expected in [
        format!("id: {id}\n"),
        "pipeline: orders\n".into(),
        "source: main\n".into(),
        "target: the pipeline's own sink\n".into(),
        "delivery: at_least_once\n".into(),
        "state: completed\n".into(),
        "tables: public.orders\n".into(),
        "keys: 1 (not shown)\n".into(),
        "rate: no limit\n".into(),
        "delivered: 0\n".into(),
        "filtered: 0\n".into(),
        "skipped: 0\n".into(),
        "undelivered: 0\n".into(),
        "held entries: 0\n".into(),
        "partition 0: offsets 0..4, cursor 0\n".into(),
        format!("warning: {warning}\n"),
        "epoch: 1\n".into(),
        "created by: alice\n".into(),
        "finished: ".into(),
    ] {
        assert!(out.contains(&expected), "missing {expected:?} in\n{out}");
    }
    let (out, _) = fixture.run(status(&id.0, true)).await.ok();
    assert_eq!(json(&out)["warning"], warning);
    assert_eq!(json(&out)["key_count"], 1);
    let (out, _) = fixture.run(list(Vec::new(), false)).await.ok();
    assert!(out.contains(&format!("\twarning: {warning}\n")), "{out}");
}

#[tokio::test]
async fn status_shows_why_a_replay_failed() {
    let fixture = Fixture::new().await;
    let id = ReplayId(fixture.started().await);
    let failure = ReplayFailure::Rejected {
        partition: 1,
        offset: Offset(1),
        reason: "message too large".into(),
    };
    fixture.replays.fail(&id, failure).await.unwrap();
    let (out, _) = fixture.run(status(&id.0, false)).await.ok();
    assert!(
        out.contains("error: message too large (partition 1, offset 1)\n"),
        "{out}"
    );
    let (out, _) = fixture.run(status(&id.0, true)).await.ok();
    assert_eq!(json(&out)["error"]["message"], "message too large");
}

/// A replay that was cut short says how to go on, also when nothing is known to be lost.
#[tokio::test]
async fn status_says_what_is_left_of_a_cancelled_replay() {
    let fixture = Fixture::new().await;
    let id = fixture.started().await;
    let (out, _) = fixture.run(status(&id, false)).await.ok();
    assert!(!out.contains("next step"), "{out}");
    fixture.run(cancel(&id, true)).await.ok();
    let (out, _) = fixture.run(status(&id, false)).await.ok();
    assert!(
        out.contains(
            "\nnext step: to send the rest, start a new replay with the same target, tables, keys \
             and rate of: partition 0 offsets 0..4, partition 1 offsets 0..2. Changes"
        ),
        "{out}"
    );
}

#[tokio::test]
async fn list_and_status_show_why_a_replay_waits() {
    let fixture = Fixture::new().await;
    let id = ReplayId(fixture.started().await);
    let next = fixture.started().await;
    let (out, _) = fixture.run(status(&id.0, false)).await.ok();
    assert!(!out.contains("waiting"), "{out}");
    fixture.replays.claim_running(&id, 1, 1).await.unwrap();
    let waiting = Waiting {
        reason: WaitReason::Sink,
        since: 1_767_322_800_000_000,
        attempts: Some(12),
        partition: Some(1),
        detail: Some("webhook, retryable, status 503".into()),
    };
    let store = &fixture.replays;
    store.set_waiting(&id, 1, Some(&waiting)).await.unwrap();
    let (out, _) = fixture.run(status(&id.0, false)).await.ok();
    assert!(
        out.contains(
            "waiting: the sink does not take its changes: they are sent again until it does \
             (partition 1, webhook, retryable, status 503) (since 2026-01-02T03:00:00.000000Z, 12 \
             attempts)\n"
        ),
        "{out}"
    );
    let (out, _) = fixture.run(list(Vec::new(), false)).await.ok();
    assert_eq!(
        out,
        format!(
            "{next}\torders\tpending\t-\t0\t6\twaiting: max_running\n\
             {id}\torders\trunning\t-\t0\t6\twaiting: sink\n"
        )
    );
    let paused = fixture.controls.set_paused("orders", true, None, "op");
    paused.await.unwrap();
    let (out, _) = fixture.run(status(&id.0, true)).await.ok();
    assert_eq!(json(&out)["waiting"]["reason"], "paused");
}

#[tokio::test]
async fn status_shows_what_an_at_most_once_replay_lost() {
    let mut fixture = Fixture::new().await;
    let id = ReplayId(fixture.started().await);
    let lost = |partition, from, to, changes| Undelivered {
        partition,
        from: Offset(from),
        to: Offset(to),
        changes,
    };
    let report = LossReport {
        resent: vec![],
        lost: vec![lost(0, 0, 4, 3), lost(1, 1, 2, 1)],
    };
    fixture.replays.claim_running(&id, 1, 1).await.unwrap();
    fixture.replays.cancel(&id).await.unwrap();
    fixture
        .replays
        .record_losses(&id, 1, &report)
        .await
        .unwrap();
    let (out, _) = fixture.run(status(&id.0, false)).await.ok();
    for expected in [
        "undelivered: 4\n",
        "undelivered in partition 0: offsets 0..4, 3 changes\n",
        "undelivered in partition 1: offsets 1..2, 1 change\n",
        "warning: 4 changes may not have reached the target",
        "\nnext step: to send the rest, start a new replay with the same target, tables, keys and \
         rate of: partition 0 offsets 0..4, partition 1 offsets 0..2. Fix the cause first",
        "sent twice",
        "once the log has deleted them they cannot be replayed",
    ] {
        assert!(out.contains(expected), "missing {expected:?} in\n{out}");
    }
    let (out, _) = fixture.run(list(Vec::new(), false)).await.ok();
    assert!(out.contains("\twarning: 4 changes may not"), "{out}");
    let (out, _) = fixture.run(status(&id.0, true)).await.ok();
    assert_eq!(json(&out)["undelivered"], 4);

    // It does not hide why the progress of another one is not known, nor the other way round.
    let open = ReplayId(fixture.started().await);
    fixture
        .replays
        .record_losses(&open, 1, &report)
        .await
        .unwrap();
    fixture.logs.clear();
    let (out, _) = fixture.run(status(&open.0, false)).await.ok();
    assert!(out.contains("warning: 4 changes may not"), "{out}");
    assert!(out.contains("no longer in the config"), "{out}");
}

/// The run counts on until it sees the cancel, so what is stored by then is a lower bound.
#[tokio::test]
async fn a_cancel_says_at_least_until_the_run_has_told_its_last_counts() {
    let fixture = Fixture::new().await;
    let id = fixture.started().await;
    let counted = |delivered| ReplayCounters {
        delivered,
        ..Default::default()
    };
    let replay = ReplayId(id.clone());
    let store = &fixture.replays;
    store.claim_running(&replay, 1, 1).await.unwrap();
    store.progress(&replay, 1, counted(3), false).await.unwrap();
    let (out, _) = fixture.run(status(&id, false)).await.ok();
    assert!(out.contains("\ndelivered: 3\n"), "{out}");
    let (out, _) = fixture.run(cancel(&id, true)).await.ok();
    assert_eq!(out, format!("{id}\tcancelled now, at least 3 delivered\n"));
    let (out, _) = fixture.run(status(&id, false)).await.ok();
    assert!(out.contains("\ndelivered: at least 3\n"), "{out}");
    store.progress(&replay, 1, counted(5), true).await.unwrap();
    let (out, _) = fixture.run(status(&id, false)).await.ok();
    assert!(out.contains("\ndelivered: 5\n"), "{out}");
}

#[tokio::test]
async fn cancel_asks_first_and_tells_the_outcomes_apart() {
    let fixture = Fixture::new().await;
    let id = fixture.started().await;
    let ran = fixture.run_with(cancel(&id, false), "n\n", true).await;
    assert!(
        ran.out.contains("Cancel this replay? [y/N] "),
        "{}",
        ran.out
    );
    assert!(matches!(ran.result, Err(ReplayCliError::Aborted)));
    assert_eq!(
        fixture.run(cancel(&id, false)).await.error(),
        "not confirmed: pass --yes to cancel a replay without a terminal"
    );
    assert_eq!(fixture.stored().await[0].state, ReplayState::Pending);

    let (out, _) = fixture.run_with(cancel(&id, false), "y\n", true).await.ok();
    assert!(
        out.ends_with(&format!("{id}\tcancelled now, 0 delivered\n")),
        "{out}"
    );
    assert_eq!(fixture.stored().await[0].state, ReplayState::Cancelled);

    // Cancelled already: nothing to ask, nothing to record, and no error.
    let before = fixture.audited().await.len();
    let (out, _) = fixture.run(cancel(&id, false)).await.ok();
    assert_eq!(out, format!("{id}\talready cancelled\n"));
    assert_eq!(fixture.audited().await.len(), before);

    let ended = fixture.started().await;
    fixture
        .replays
        .fail(
            &ReplayId(ended.clone()),
            ReplayFailure::Fatal("boom".into()),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.run(cancel(&ended, false)).await.error(),
        "replay already failed: nothing to cancel"
    );
    assert_eq!(
        fixture.audited().await.last().unwrap(),
        &("replay.cancel".to_owned(), AuditResult::Error)
    );
}

/// Takes what a command writes until `fail` says so of what it has taken, then fails.
struct Failing {
    taken: Vec<u8>,
    fail: fn(&str) -> bool,
}

impl Write for Failing {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if (self.fail)(&String::from_utf8_lossy(&self.taken)) {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        }
        self.taken.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn after_the_preview(taken: &str) -> bool {
    taken.ends_with("order the two.\n")
}

fn at_once(_: &str) -> bool {
    true
}

impl Fixture {
    /// Run with a standard output that fails as `fail` says.
    async fn run_failing(&self, action: ReplayAction, fail: fn(&str) -> bool) -> ReplayCliError {
        let mut out = Failing {
            taken: Vec::new(),
            fail,
        };
        let (mut err, mut input) = (Vec::new(), &b""[..]);
        let io = Io {
            input: &mut input,
            interactive: false,
            out: &mut out,
            err: &mut err,
        };
        run_replay(self.env(), action, io)
            .await
            .expect_err("the output fails")
    }
}

#[tokio::test]
async fn a_created_or_cancelled_replay_is_never_reported_as_a_plain_failure() {
    for (json, fail) in [
        (false, after_the_preview as fn(&str) -> bool),
        (true, at_once),
    ] {
        let fixture = Fixture::new().await;
        let request = StartArgs { json, ..yes() };
        let error = fixture.run_failing(start(request), fail).await;
        let stored = fixture.stored().await;
        assert_eq!(stored.len(), 1);
        let id = &stored[0].id;
        assert_eq!(error.exit_code(), 7, "{error}");
        let text = error.to_string();
        assert!(
            text.starts_with(&format!("replay {id} was created")),
            "{text}"
        );
        assert!(
            text.contains(&format!("`walle replay status {id}`")),
            "{text}"
        );

        let error = fixture.run_failing(cancel(&id.0, true), at_once).await;
        assert_eq!(fixture.stored().await[0].state, ReplayState::Cancelled);
        assert_eq!(error.exit_code(), 7, "{error}");
        let text = error.to_string();
        assert!(
            text.starts_with(&format!("replay {id} is cancelled")),
            "{text}"
        );
        assert!(
            text.contains(&format!("`walle replay status {id}`")),
            "{text}"
        );
    }
    // Before the create nothing happened: a plain failure.
    let fixture = Fixture::new().await;
    let error = fixture.run_failing(start(yes()), at_once).await;
    assert_eq!(error.exit_code(), 1, "{error}");
    assert!(fixture.stored().await.is_empty());
}

#[tokio::test]
async fn exit_codes_tell_what_happened() {
    let fixture = Fixture::new().await;
    let code = |ran: Ran| ran.result.expect_err("fails").exit_code();
    let empty = StartArgs {
        since: None,
        range: vec![parse_range("0:1..1").unwrap()],
        ..yes()
    };
    assert_eq!(code(fixture.run(dry(empty.clone())).await), 5);
    assert_eq!(code(fixture.run(start(empty)).await), 5);
    assert_eq!(code(fixture.run(start(args())).await), 1);
    assert_eq!(code(fixture.run_with(start(args()), "n\n", true).await), 1);
    assert_eq!(code(fixture.run(status("rp-9-0", false)).await), 1);
    fixture.replays.test_lose_create_answers();
    assert_eq!(code(fixture.run(start(yes())).await), 6);
}

#[tokio::test]
async fn a_key_in_the_wrong_flag_reaches_neither_the_audit_log_nor_a_table_error() {
    let fixture = Fixture::new().await;
    for table in [SECRET, "{\"id\":\"s3cretkey.5\"}"] {
        let request = StartArgs {
            table: vec![table.into()],
            ..yes()
        };
        let ran = fixture.run(start(request)).await;
        assert!(ran.error().starts_with("--table: "), "{}", ran.error());
        assert!(!ran.everything().contains(SECRET), "{}", ran.everything());
    }
    let request = StartArgs {
        target: Some(SECRET.into()),
        ..yes()
    };
    fixture.run(start(request)).await.result.unwrap_err();
    let filter = AuditFilter {
        after: None,
        limit: 100,
        actor: None,
        action: None,
    };
    let rows = fixture.audit.list(filter).await.unwrap();
    assert_eq!(rows.len(), 3);
    let recorded = format!("{rows:?}");
    assert!(!recorded.contains(SECRET), "{recorded}");
    assert!(recorded.contains("<invalid>"), "{recorded}");
}

#[tokio::test]
async fn key_refusals_name_the_flag_the_keys_came_from() {
    let fixture = Fixture::new().await;
    let file = std::env::temp_dir().join(format!("walle-replay-keys-{}", uuid::Uuid::now_v7()));
    std::fs::write(&file, "{\"wrong\": 1}\n").unwrap();
    let request = |key: &[&str]| StartArgs {
        table: vec!["public.orders".into()],
        key: key.iter().map(|k| (*k).to_owned()).collect(),
        keys_file: Some(file.clone()),
        ..yes()
    };
    let error = fixture.run(start(request(&[]))).await.error();
    assert!(error.starts_with("--keys-file: "), "{error}");
    let error = fixture.run(start(request(&["{\"id\": 1}"]))).await.error();
    assert!(error.starts_with("--key, --keys-file: "), "{error}");
    std::fs::remove_file(&file).unwrap();
}

#[tokio::test]
async fn a_keys_file_has_a_size_limit() {
    let fixture = Fixture::new().await;
    let file = std::env::temp_dir().join(format!("walle-replay-keys-{}", uuid::Uuid::now_v7()));
    // One key and a lot of space: refused by its size, before it is parsed.
    let text = format!("{{\"id\": 1}}{}", " ".repeat(1 << 20));
    std::fs::write(&file, &text).unwrap();
    for (path, stdin) in [(file.as_path(), ""), (Path::new("-"), text.as_str())] {
        let request = StartArgs {
            table: vec!["public.orders".into()],
            keys_file: Some(path.to_owned()),
            ..yes()
        };
        let ran = fixture.run_with(start(request), stdin, false).await;
        assert_eq!(ran.error(), "--keys-file: larger than 1 MiB");
    }
    std::fs::remove_file(&file).unwrap();
    assert!(fixture.stored().await.is_empty());
}

#[tokio::test]
async fn usage_errors_found_after_clap_exit_2() {
    let fixture = Fixture::new().await;
    let base = || StartArgs {
        table: vec!["public.orders".into()],
        ..yes()
    };
    for args in [
        StartArgs {
            key: vec!["nope".into()],
            ..base()
        },
        StartArgs {
            keys_file: Some("/nonexistent/keys".into()),
            ..base()
        },
        StartArgs {
            extra: vec!["x".into()],
            ..base()
        },
    ] {
        let ran = fixture.run(start(args)).await;
        assert_eq!(
            ran.result.as_ref().unwrap_err().exit_code(),
            2,
            "{}",
            ran.error()
        );
    }
    assert!(fixture.stored().await.is_empty());
}

#[tokio::test]
async fn an_id_that_is_no_replay_id_is_not_repeated() {
    let fixture = Fixture::new().await;
    for action in [
        status(SECRET, false),
        status(SECRET, true),
        cancel(SECRET, true),
        cancel("rp-1-s3cretkey", false),
    ] {
        let ran = fixture.run(action).await;
        let error = ran.error();
        assert!(error.contains("not a replay id"), "{error}");
        assert!(!ran.everything().contains(SECRET), "{}", ran.error());
    }
}

#[tokio::test]
async fn a_cancel_the_store_could_not_answer_says_its_outcome_is_unknown() {
    let fixture = Fixture::new().await;
    let id = fixture.started().await;
    fixture.replays.test_lose_cancel_answers();
    let ran = fixture.run(cancel(&id, true)).await;
    let error = ran.error();
    assert!(
        error.contains("whether the replay was cancelled is unknown"),
        "{error}"
    );
    assert!(error.contains("cancelling it again is safe"), "{error}");
    assert_eq!(ran.result.unwrap_err().exit_code(), 1);
}

#[tokio::test]
async fn what_is_typed_in_the_wrong_place_is_not_audited() {
    let fixture = Fixture::new().await;
    // Longer than what a resource keeps of a name walle does not have.
    let long = SECRET.repeat(5);
    let kept: String = long.chars().take(32).collect();
    let request = StartArgs {
        since: Some(long.clone()),
        until: Some(long.clone()),
        ..yes()
    };
    fixture.run(start(request)).await.result.unwrap_err();
    let request = StartArgs {
        pipeline: long.clone(),
        ..yes()
    };
    fixture.run(start(request)).await.result.unwrap_err();
    ops::cancel_audited(fixture.env().deps, &fixture.audit, "alice", &long)
        .await
        .unwrap_err();
    let filter = AuditFilter {
        after: None,
        limit: 100,
        actor: None,
        action: None,
    };
    let mut rows = fixture.audit.list(filter).await.unwrap();
    rows.reverse();
    assert_eq!(rows.len(), 3, "{rows:?}");
    for row in &rows {
        // The resource alone says what was asked for, cut short.
        let mut row = row.clone();
        row.resource.clear();
        let recorded = format!("{row:?}");
        assert!(!recorded.contains(SECRET), "{recorded}");
    }
    assert_eq!(rows[0].params["since"], "<invalid>");
    assert_eq!(rows[0].params["until"], "<invalid>");
    assert_eq!(rows[1].params["pipeline"], "<invalid>");
    assert_eq!(rows[1].resource, format!("pipeline:{kept}"));
    assert_eq!(rows[2].params["id"], "<invalid>");
    assert_eq!(rows[2].resource, format!("replay:{kept}"));
}
