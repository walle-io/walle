//! The generated config JSON Schema and configuration reference (D4). Both are committed under
//! `site/` and describe the default build, so these tests need the `kafka`, `nats`, `sqs`, `sns` and
//! `redis` features.
//! `WALLE_BLESS_DOCS=1` (`just docs-ref`) rewrites them; otherwise a stale file fails.
#![cfg(all(
    feature = "kafka",
    feature = "nats",
    feature = "sqs",
    feature = "sns",
    feature = "redis"
))]

use std::path::{Path, PathBuf};

use clap::CommandFactory as _;
use walle::cli::Cli;
use walle::docs::{
    CLI_REFERENCE_PATH, CONFIG_REFERENCE_PATH, CONFIG_SCHEMA_PATH, config_schema,
    render_cli_reference, render_config_reference,
};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..")
}

fn bless() -> bool {
    std::env::var_os("WALLE_BLESS_DOCS").is_some_and(|v| v == "1")
}

/// Writes `generated` to `relative` when blessing; otherwise fails unless the file equals it.
fn check_current(relative: &str, generated: &str) {
    let path = workspace_root().join(relative);
    if bless() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, generated).unwrap();
        return;
    }
    let committed = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        generated == committed,
        "{relative} is out of date: run `just docs-ref` and commit the result"
    );
}

fn schema_json() -> serde_json::Value {
    serde_json::to_value(config_schema()).unwrap()
}

#[test]
fn config_schema_is_current() {
    let generated = serde_json::to_string_pretty(config_schema().as_value()).unwrap() + "\n";
    check_current(CONFIG_SCHEMA_PATH, &generated);
}

#[test]
fn config_reference_is_current() {
    check_current(
        CONFIG_REFERENCE_PATH,
        &render_config_reference(&config_schema()),
    );
}

#[test]
fn config_schema_has_its_id() {
    assert_eq!(
        schema_json()["$id"],
        "https://walle-io.github.io/walle/schema/walle.schema.json"
    );
}

#[test]
fn config_reference_lists_known_keys() {
    let page = render_config_reference(&config_schema());
    assert!(
        page.starts_with("---\ntitle: Configuration reference\n"),
        "{page}"
    );
    assert!(page.contains("/walle/schema/walle.schema.json"), "{page}");
    assert!(page.contains("yaml-language-server: $schema="), "{page}");
    // A key appears as a heading or as a table row's first cell.
    let lists = |key: &str| {
        page.lines().any(|line| {
            (line.starts_with('#') && line.contains(&format!("`{key}`")))
                || line.starts_with(&format!("| `{key}` |"))
        })
    };
    for key in [
        "shutdown_timeout",
        "log.retention.keep",
        "pipelines[].sink.delivery",
        "system_db_migrations",
    ] {
        assert!(lists(key), "{key} missing from the reference:\n{page}");
    }
    let migrations = page
        .lines()
        .find(|line| line.starts_with("| `system_db_migrations` |"))
        .expect("system_db_migrations row");
    assert!(
        migrations.contains("`auto`") && migrations.contains("`verify`"),
        "{migrations}"
    );
    let section = |title: &str| {
        let start = page
            .find(title)
            .unwrap_or_else(|| panic!("no {title}:\n{page}"));
        let rest = &page[start + title.len()..];
        let end = rest.find("\n### Sink `").unwrap_or(rest.len());
        rest[..end].to_owned()
    };
    let kafka = section("### Sink `kafka`");
    assert!(
        kafka.contains("| `pipelines[].sink.config.linger_ms` |"),
        "{kafka}"
    );
    assert!(!kafka.contains("ack_timeout_ms"), "{kafka}");
    let nats = section("### Sink `nats`");
    assert!(
        nats.contains("| `pipelines[].sink.config.ack_timeout_ms` |"),
        "{nats}"
    );
    assert!(!nats.contains("linger_ms"), "{nats}");
    // Each of the newer kinds lists its own fields and none of the others'.
    let sqs = section("### Sink `sqs`");
    assert!(
        sqs.contains("| `pipelines[].sink.config.queue_url` |")
            && sqs.contains("| `pipelines[].sink.config.max_in_flight` |")
            && sqs.contains("| `pipelines[].sink.config.auth.assume_role.role_arn` |"),
        "{sqs}"
    );
    for foreign in ["topic_arn", "max_pipeline", "linger_ms", "ack_timeout_ms"] {
        assert!(
            !sqs.contains(foreign),
            "{foreign} in the sqs section:\n{sqs}"
        );
    }
    let sns = section("### Sink `sns`");
    assert!(
        sns.contains("| `pipelines[].sink.config.topic_arn` |")
            && sns.contains("| `pipelines[].sink.config.max_in_flight` |"),
        "{sns}"
    );
    for foreign in ["queue_url", "max_pipeline", "linger_ms", "ack_timeout_ms"] {
        assert!(
            !sns.contains(foreign),
            "{foreign} in the sns section:\n{sns}"
        );
    }
    let redis = section("### Sink `redis`");
    assert!(
        redis.contains("| `pipelines[].sink.config.max_pipeline` |")
            && redis.contains("| `pipelines[].sink.config.wait_aof.local` |")
            && redis.contains("| `pipelines[].sink.config.tls.ca_file` |"),
        "{redis}"
    );
    for foreign in ["queue_url", "topic_arn", "max_in_flight", "linger_ms"] {
        assert!(
            !redis.contains(foreign),
            "{foreign} in the redis section:\n{redis}"
        );
    }
}

/// A plain enum's description is the row's; it is not repeated after each value.
#[test]
fn config_reference_enum_values_carry_only_their_own_notes() {
    let page = render_config_reference(&config_schema());
    let kind = page
        .lines()
        .find(|line| line.starts_with("| `pipelines[].sink.kind` |"))
        .expect("sink kind row");
    assert!(!kind.contains("(The sink kind)"), "{kind}");
    for row in page.lines().filter(|line| line.contains("Values: ")) {
        let cells: Vec<&str> = row.split(" | ").collect();
        let description = cells[3].trim_end_matches(" |");
        let (own, values) = description.split_once("Values: ").unwrap();
        let own = own.trim().trim_end_matches('.');
        if !own.is_empty() {
            assert!(
                !values.contains(&format!("({own})")),
                "a value repeats the row's description: {row}"
            );
        }
        // An enum's own doc (e.g. "`sink.config.compression`.") is not a value's note.
        assert!(
            !values.contains("(`sink.config"),
            "a value note leaks a config path: {row}"
        );
    }
}

#[test]
fn top_level_order_lists_every_root_key() {
    let schema = schema_json();
    let mut keys: Vec<&str> = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let mut listed = walle::docs::TOP_LEVEL_ORDER.to_vec();
    keys.sort_unstable();
    listed.sort_unstable();
    assert_eq!(listed, keys, "update walle::docs::TOP_LEVEL_ORDER");
}

#[test]
fn cli_reference_is_current() {
    check_current(CLI_REFERENCE_PATH, &render_cli_reference(&Cli::command()));
}

/// Every visible command path as a `## walle ...` heading, with its long flags in its section.
#[test]
fn cli_reference_covers_every_subcommand() {
    fn walk(cmd: &clap::Command, path: &str, out: &mut Vec<(String, Vec<String>)>) {
        let flags = cmd
            .get_arguments()
            .filter(|a| !a.is_hide_set())
            .filter_map(|a| a.get_long().map(|l| format!("--{l}")))
            .collect();
        out.push((path.to_owned(), flags));
        for sub in cmd.get_subcommands().filter(|s| !s.is_hide_set()) {
            walk(sub, &format!("{path} {}", sub.get_name()), out);
        }
    }
    let root = Cli::command();
    let page = render_cli_reference(&root);
    let mut commands = Vec::new();
    walk(&root, "walle", &mut commands);
    assert!(commands.len() > 5, "{commands:?}");
    assert!(page.starts_with("---\ntitle: CLI reference\n"), "{page}");
    for (path, flags) in commands {
        let heading = format!("\n## `{path}`\n");
        let start = page
            .find(&heading)
            .unwrap_or_else(|| panic!("no heading for {path}:\n{page}"));
        let rest = &page[start + heading.len()..];
        let section = &rest[..rest.find("\n## `").unwrap_or(rest.len())];
        for flag in flags {
            assert!(
                section.contains(&flag),
                "{flag} missing from {path}:\n{section}"
            );
        }
    }
    assert!(!page.contains("walle help"), "{page}");
}

#[test]
fn cli_reference_is_plain_text_and_machine_independent() {
    let page = render_cli_reference(&Cli::command());
    assert!(!page.contains('\u{1b}'), "ANSI escape codes in the page");
    // The environment variable is named, never its value on the machine that generated the page.
    assert!(page.contains("[env: WALLE_CONFIG]"), "{page}");
    assert!(!page.contains("WALLE_CONFIG="), "{page}");
}
