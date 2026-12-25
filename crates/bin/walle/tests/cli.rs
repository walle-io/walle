//! `walle replay` as a process, on a SQLite system DB: arguments, exit codes, what goes to which
//! stream, and that no key reaches either. No Docker.

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use walle::config::Config;
use walle::system::{PoolRole, Purpose, SystemDb};
use walle_core::log::WriterLease;
use walle_core::schema::{Column, NewSchema};
use walle_core::{Position, SourceId};

const LONG_AGO: &str = "2000-01-01T00:00:00Z";
const KEY: &str = "9007199254740993";

/// A config on a SQLite system DB in a directory of its own, removed on drop.
struct Stack {
    dir: PathBuf,
}

impl Drop for Stack {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Stack {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("walle-cli-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let stack = Self { dir };
        let yaml = format!(
            "
system_db: \"sqlite://{}\"
log: {{ partitions: 2, retention: {{ keep: 1h }} }}
sources:
  - {{ id: main, kind: postgres, connection: 'postgres://u@localhost:1/app', publication: pub }}
pipelines:
  - id: orders
    source: main
    sink: {{ kind: stdout }}
    replay: {{ targets: {{ side: {{ kind: stdout }} }} }}
",
            stack.dir.join("walle.db").display()
        );
        std::fs::write(stack.config(), yaml).unwrap();
        stack
    }

    fn config(&self) -> PathBuf {
        self.dir.join("walle.yaml")
    }

    fn walle(&self, args: &[&str], stdin: &str) -> Output {
        use std::io::Write as _;
        let mut child = self.spawn(args);
        // A command that reads nothing may have exited by now.
        let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes());
        child.wait_with_output().unwrap()
    }

    /// As [`Stack::walle`], with nobody reading standard output.
    fn walle_unread(&self, args: &[&str]) -> Output {
        let mut child = self.spawn(args);
        drop(child.stdout.take());
        child.wait_with_output().unwrap()
    }

    /// Every insert of a replay fails, as a store whose answer to a create is lost.
    async fn break_creates(&self) {
        let yaml = std::fs::read_to_string(self.config()).unwrap();
        let config = Config::parse_with_env(&yaml, |_| None).unwrap();
        let system = SystemDb::connect(&config, Purpose::Cli).await.unwrap();
        let SystemDb::Sqlite { db, .. } = &system else {
            panic!("a SQLite system DB");
        };
        sqlx::query(
            "CREATE TRIGGER broken BEFORE INSERT ON replays BEGIN SELECT RAISE(ABORT, 'no'); END",
        )
        .execute(db.writer())
        .await
        .unwrap();
        system.close().await;
    }

    fn spawn(&self, args: &[&str]) -> std::process::Child {
        Command::new(env!("CARGO_BIN_EXE_walle"))
            .args(args)
            .arg("--config")
            .arg(self.config())
            .env_remove("WALLE_LOG")
            .env_remove("WALLE_LOG_FORMAT")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start walle")
    }

    /// What a reader would have left: three entries in partition 0 and `public.orders` in the
    /// schema history.
    async fn seed(&self) {
        let yaml = std::fs::read_to_string(self.config()).unwrap();
        let config = Config::parse_with_env(&yaml, |_| None).unwrap();
        let system = SystemDb::connect(&config, Purpose::Cli).await.unwrap();
        let namespaces = system.log_namespaces(PoolRole::Api).await.unwrap();
        let log = namespaces.open(&SourceId::from("main")).await.unwrap();
        let lease = WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        };
        let batch = (1..4)
            .map(|n| walle_testkit::change("main", n, 1))
            .collect();
        log.append(&lease, 0, batch).await.unwrap();
        let column = Column {
            name: "id".into(),
            type_name: "int8".into(),
            nullable: false,
            key_ordinal: Some(1),
            source: serde_json::json!({}),
        };
        system
            .schemas(PoolRole::Api)
            .await
            .unwrap()
            .register(NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: "orders".into(),
                columns: vec![column],
                first_position: Position::postgres(1, 0),
            })
            .await
            .unwrap();
        system.close().await;
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// stdout of a command that succeeded, neither of whose streams holds the key.
fn ok(output: Output) -> String {
    let (out, err) = (text(&output.stdout), text(&output.stderr));
    assert!(output.status.success(), "{err}");
    assert!(!out.contains(KEY) && !err.contains(KEY), "{out}{err}");
    out
}

/// stderr of a command that ended with `code`, having printed nothing that holds the key.
fn failed(output: Output, code: i32) -> String {
    let (out, err) = (text(&output.stdout), text(&output.stderr));
    assert_eq!(output.status.code(), Some(code), "{out}{err}");
    assert!(!out.contains(KEY) && !err.contains(KEY), "{out}{err}");
    err
}

#[tokio::test]
async fn replay_commands_run_as_a_process() {
    let stack = Stack::new();
    ok(stack.walle(&["migrate"], ""));

    assert_eq!(ok(stack.walle(&["replay", "list", "--json"], "")), "[]\n");
    let start = [
        "replay",
        "start",
        "--pipeline",
        "orders",
        "--since",
        LONG_AGO,
    ];
    let err = failed(stack.walle(&start, ""), 1);
    assert!(err.contains("the log has not started yet"), "{err}");

    stack.seed().await;
    let with = |more: &[&'static str]| {
        let mut args = start.to_vec();
        args.extend_from_slice(more);
        args
    };

    // Clap's refusals: exit 2, naming the flag.
    let err = failed(
        stack.walle(
            &["replay", "start", "--pipeline", "orders", "--range", "0-1"],
            "",
        ),
        2,
    );
    assert!(err.contains("--range"), "{err}");

    let out = ok(stack.walle(&with(&["--dry-run", "--json"]), ""));
    let preview: serde_json::Value = serde_json::from_str(&out).expect("JSON alone on stdout");
    assert_eq!(preview["max_entries"], 3, "{out}");

    // Standard input is a pipe: no question, and no start.
    let err = failed(stack.walle(&start, "y\n"), 1);
    assert!(err.contains("pass --yes"), "{err}");
    assert_eq!(ok(stack.walle(&["replay", "list"], "")), "");

    // An unquoted key splits; no part of it is repeated, by walle or by clap.
    let mut stray = with(&["--table", "public.orders", "--key", "{\"id\":"]);
    let tail = format!("{KEY}}}");
    stray.push(&tail);
    let err = failed(stack.walle(&stray, ""), 1);
    assert!(err.contains("--key"), "{err}");

    let mut args = with(&["--table", "public.orders", "--keys-file", "-", "--yes"]);
    args.push("--json");
    let out = ok(stack.walle(&args, &format!("{{\"id\": {KEY}}}\n")));
    assert!(!out.contains(KEY), "{out}");
    let view: serde_json::Value = serde_json::from_str(&out).expect("JSON alone on stdout");
    assert_eq!(view["state"], "pending", "{out}");
    assert_eq!(view["key_count"], 1, "{out}");
    let id = view["id"].as_str().unwrap().to_owned();

    let out = ok(stack.walle(&["replay", "status", &id], ""));
    assert!(out.contains("keys: 1 (not shown)\n"), "{out}");
    assert!(!out.contains(KEY), "{out}");
    let out = ok(stack.walle(&["replay", "list", "--state", "pending"], ""));
    assert!(
        out.starts_with(&format!("{id}\torders\tpending\t-\t0\t3")),
        "{out}"
    );

    let err = failed(stack.walle(&["replay", "cancel", &id], "y\n"), 1);
    assert!(err.contains("pass --yes"), "{err}");
    let out = ok(stack.walle(&["replay", "cancel", &id, "--yes"], ""));
    assert_eq!(out, format!("{id}\tcancelled now, 0 delivered\n"));
    let out = ok(stack.walle(&["replay", "cancel", &id], ""));
    assert_eq!(out, format!("{id}\talready cancelled\n"));
    let err = failed(stack.walle(&["replay", "status", "rp-9-0"], ""), 1);
    assert!(err.contains("replay \"rp-9-0\" not found"), "{err}");

    // An unquoted key whose second word looks like a flag: clap's refusal does not repeat it.
    let flag = format!("--{KEY}}}");
    let mut stray = with(&["--table", "public.orders", "--key", "{\"id\":"]);
    stray.push(&flag);
    let err = failed(stack.walle(&stray, ""), 2);
    assert!(err.contains("not shown"), "{err}");

    // Exit codes: nothing to replay, created but not reported, outcome unknown.
    let empty = [
        "replay",
        "start",
        "--pipeline",
        "orders",
        "--range",
        "0:1..1",
    ];
    let err = failed(stack.walle(&empty, ""), 5);
    assert!(err.contains("nothing to replay"), "{err}");
    let err = failed(stack.walle_unread(&with(&["--yes", "--json"])), 7);
    assert!(err.contains("was created"), "{err}");
    assert!(err.contains("walle replay status rp-"), "{err}");
    let out = ok(stack.walle(&["replay", "list", "--state", "pending"], ""));
    assert_eq!(out.lines().count(), 1, "{out}");
    stack.break_creates().await;
    let err = failed(stack.walle(&with(&["--yes"]), ""), 6);
    assert!(err.contains("may have been created"), "{err}");
}
