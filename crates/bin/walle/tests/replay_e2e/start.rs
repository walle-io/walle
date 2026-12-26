//! Replays started as operators start them: through the management API, and with `walle replay
//! start`, with and without a terminal. The walle that runs them is another process.

use std::io::{Read as _, Write as _};
use std::process::{Command, Output, Stdio};

use super::*;
use gate::Gate;

/// Runs `walle` with `args` on `config` to its end.
async fn command(config: &std::path::Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_walle"));
    command.args(args).arg("--config").arg(config);
    command.stdin(Stdio::null());
    let run = tokio::task::spawn_blocking(move || command.output());
    let output = tokio::time::timeout(WAIT, run).await.expect("it ends");
    output.expect("its task").expect("walle runs")
}

fn stdout(output: &Output) -> String {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{:?}: {error}", output.status);
    String::from_utf8(output.stdout.clone()).expect("UTF-8")
}

/// Runs `walle` with `args` on a terminal of its own (`script`'s), and types `answer` once it asks.
/// Its exit code, and what the terminal showed.
fn on_a_terminal(config: &std::path::Path, args: &[&str], answer: &str) -> (Option<i32>, String) {
    let walle = env!("CARGO_BIN_EXE_walle");
    let config = config.to_str().expect("a path");
    let mut command = Command::new("script");
    if cfg!(target_os = "linux") {
        // util-linux's takes a command line; none of these words needs quotes.
        let line = [&[walle][..], args, &["--config", config]].concat();
        command.args(["-q", "-e", "-c", &line.join(" "), "/dev/null"]);
    } else {
        command.args(["-q", "/dev/null", walle]).args(args);
        command.args(["--config", config]);
    }
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = command.spawn().expect("run script");
    let mut keyboard = child.stdin.take().expect("its input");
    let mut screen = child.stdout.take().expect("its output");
    let (shown, seen) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut buffer = [0; 1024];
        // On Linux a terminal whose program has ended is an error, not an end.
        while let Ok(n @ 1..) = screen.read(&mut buffer) {
            if shown.send(buffer[..n].to_vec()).is_err() {
                return;
            }
        }
    });
    let deadline = Instant::now() + WAIT;
    let mut text = Vec::new();
    let mut asked = false;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match seen.recv_timeout(left) {
            Ok(more) => text.extend(more),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                let _ = child.kill();
                panic!("it does not end: {}", String::from_utf8_lossy(&text));
            }
        }
        if !asked && String::from_utf8_lossy(&text).contains("Start this replay? [y/N] ") {
            asked = true;
            keyboard.write_all(answer.as_bytes()).expect("type");
        }
    }
    reader.join().expect("the reader");
    let code = child.wait().expect("it is gone").code();
    let text = String::from_utf8(text).expect("UTF-8");
    assert!(asked, "it did not ask: {text}");
    (code, text)
}

pub async fn api(request: reqwest::RequestBuilder) -> (u16, Json) {
    let answer = request.timeout(WAIT).send().await.expect("the API");
    let status = answer.status().as_u16();
    (status, answer.json().await.expect("a JSON body"))
}

/// The address of the API that `walle` serves.
pub async fn api_of(walle: &Proc) -> String {
    let deadline = Instant::now() + WAIT;
    loop {
        let entry = |line: &str| serde_json::from_str::<Json>(line).ok();
        let up = |entry: &Json| entry["fields"]["message"] == "api listener up";
        let log = walle.output();
        if let Some(entry) = log.lines().filter_map(entry).find(up) {
            let addr = entry["fields"]["addr"].as_str().expect("an address");
            return format!("http://{addr}/api/v1");
        }
        assert!(Instant::now() < deadline, "no API: {log}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// On Postgres one process has the reader and the workers and another one the API. On SQLite one
/// process has them all, as it must. The commands are processes of their own on both.
async fn started_by_an_operator(mode: Mode) {
    const ROWS: usize = 40;
    let _slot = heavy_slot();
    let gate = Gate::start().await;
    let h = Harness::with(Setup {
        targets: vec![format!(
            "gate: {{ kind: webhook, config: {} }}",
            gate.config()
        )],
        more: "api: { listen: \"127.0.0.1:0\" }",
        args: match mode {
            Mode::Sqlite => &[],
            _ => &["--roles=reader,worker"],
        },
        ..Setup::new(mode)
    })
    .await;
    let mut walle = h.start().await;
    let served = match mode {
        Mode::Sqlite => None,
        _ => Some(Proc::spawn_with_args(&h.yaml, "10s", &["--roles=api"])),
    };
    let base = api_of(served.as_ref().unwrap_or(&walle)).await;
    let config = walle.config_path.clone();
    h.insert(1..=ROWS as i64).await;
    until("live delivers", || h.live.got().len() == ROWS).await;
    let all: Vec<i64> = (1..=ROWS as i64).collect();
    let of = |id: &ReplayId| -> Vec<Got> {
        let mut got = gate.got();
        got.retain(|g| g.header("walle-replay-id") == Some(&id.0));
        got
    };

    // The API. The first call waits for its answer until everybody was asked what they see.
    gate.hold_after(None, 0);
    let client = reqwest::Client::builder().no_proxy().build();
    let client = client.expect("a client");
    let start = client
        .post(format!("{base}/pipelines/{PIPELINE}/replays"))
        .header("content-type", "application/json")
        .body(r#"{"since": "2020-01-01T00:00:00Z", "target": "gate"}"#);
    let (status, body) = api(start).await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["state"], "pending");
    let id = ReplayId(body["id"].as_str().expect("an id").to_owned());
    until("another process picks it up", || !gate.held().is_empty()).await;
    let (status, body) = api(client.get(format!("{base}/replays/{id}"))).await;
    assert_eq!((status, &body["state"]), (200, &Json::from("running")));
    let described = stdout(&command(&config, &["describe", "--connect"]).await);
    let line = format!("{id} (running, to gate)");
    assert!(described.contains(&line), "{described}");
    let described = stdout(&command(&config, &["describe", "--connect", "--json"]).await);
    let described: Json = serde_json::from_str(&described).expect("JSON");
    assert_eq!(
        described["running_replays"][PIPELINE],
        serde_json::json!([{ "id": id.0, "state": "running", "target": "gate" }])
    );
    gate.open();
    h.completed(&id, &mut walle).await;
    assert_eq!(once_each(&of(&id)), all);
    let (_, body) = api(client.get(format!("{base}/replays/{id}"))).await;
    assert_eq!(body["state"], "completed");
    assert_eq!(body["delivered"], ROWS);
    let described = stdout(&command(&config, &["describe", "--connect"]).await);
    assert!(!described.contains(&id.0), "it has ended: {described}");

    // The command, as a script runs it.
    let start = [
        "replay",
        "start",
        "--pipeline",
        PIPELINE,
        "--since",
        "2020-01-01T00:00:00Z",
        "--target",
        "gate",
    ];
    let refused = command(&config, &start).await;
    assert_eq!(refused.status.code(), Some(1), "no terminal, and no --yes");
    let started = command(&config, &[&start[..], &["--yes", "--json"]].concat()).await;
    let started: Json = serde_json::from_str(&stdout(&started)).expect("JSON");
    let id = ReplayId(started["id"].as_str().expect("an id").to_owned());
    h.completed(&id, &mut walle).await;
    assert_eq!(once_each(&of(&id)), all);
    let status = command(&config, &["replay", "status", &id.0, "--json"]).await;
    let status: Json = serde_json::from_str(&stdout(&status)).expect("JSON");
    assert_eq!(
        (&status["state"], &status["delivered"]),
        (&"completed".into(), &ROWS.into())
    );

    // The command, as somebody at a terminal does.
    let replays = async || h.replays.list(None, &[]).await.expect("the store");
    let before = replays().await.len();
    let ask = |answer: &'static str| {
        let config = config.clone();
        tokio::task::spawn_blocking(move || on_a_terminal(&config, &start, answer))
    };
    let (code, screen) = ask("n\n").await.expect("the terminal");
    assert_eq!(code, Some(1), "{screen}");
    assert_eq!(replays().await.len(), before, "nothing was created");
    let (code, screen) = ask("y\n").await.expect("the terminal");
    assert_eq!(code, Some(0), "{screen}");
    let after = replays().await;
    assert_eq!(after.len(), before + 1);
    let created = (after.iter())
        .find(|r| screen.contains(&r.id.0))
        .unwrap_or_else(|| panic!("it names the replay: {screen}"));
    h.completed(&created.id, &mut walle).await;
    assert_eq!(once_each(&of(&created.id)), all);

    if let Some(mut served) = served {
        served.terminate().await;
    }
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_started_by_api_and_cli() {
    started_by_an_operator(Mode::Distributed).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_started_by_api_and_cli_sqlite() {
    started_by_an_operator(Mode::Sqlite).await;
}
