//! `walle.yaml`: parsing, `${ENV}` interpolation and validation.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::registry::default_sink_registry;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// walle's own Postgres: etl state and the log.
    pub system_db: String,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    #[serde(default)]
    pub pipelines: Vec<PipelineConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    #[serde(default = "LogConfig::default_partitions")]
    pub partitions: u32,
}

impl LogConfig {
    fn default_partitions() -> u32 {
        16
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            partitions: Self::default_partitions(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Also names the etl pipeline (and so the replication slot); keep it stable.
    pub id: String,
    pub kind: String,
    pub connection: String,
    pub publication: String,
    /// Pause reading while memory use is high. Omitted: never pause.
    #[serde(default)]
    pub memory_backpressure: Option<MemoryBackpressureConfig>,
}

/// Pause reading at `pause_ratio` of memory capacity, resume below `resume_ratio`. Capacity is
/// the cgroup limit on Linux when one applies, otherwise the whole host's memory (always on
/// macOS), so on a busy host a pause can last indefinitely.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryBackpressureConfig {
    pub pause_ratio: f32,
    pub resume_ratio: f32,
}

impl MemoryBackpressureConfig {
    /// Both ratios in (0, 1], and `resume_ratio < pause_ratio`.
    fn validate(&self) -> Result<(), String> {
        let in_range = |r: f32| r > 0.0 && r <= 1.0;
        if !in_range(self.pause_ratio) || !in_range(self.resume_ratio) {
            return Err("ratios must be in (0, 1]".into());
        }
        if self.resume_ratio >= self.pause_ratio {
            return Err("resume_ratio must be lower than pause_ratio".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    pub id: String,
    /// Id of one of `sources`.
    pub source: String,
    pub sink: SinkConfig,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkConfig {
    pub kind: String,
    /// Handed to the sink factory as is.
    #[serde(default)]
    pub config: serde_json::Value,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {}: {source}", path.display())]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid config: {0}")]
    Parse(String),
    #[error("environment variable {var} is not set (referenced as ${{{var}}} in the config)")]
    MissingEnv { var: String },
    #[error("invalid config: {0}")]
    Invalid(String),
}

impl Config {
    /// Read, interpolate (`${VAR}` from the process environment) and validate a config file.
    pub fn load(path: &Path) -> Result<Config, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse_with_env(&text, |name| std::env::var(name).ok())
    }

    /// Like `load` on YAML text, with `env` supplying variable values.
    pub fn parse_with_env(
        yaml: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Config, ConfigError> {
        let mut tree: serde_json::Value =
            serde_saphyr::from_str(yaml).map_err(|e| ConfigError::Parse(e.to_string()))?;
        interpolate_tree(&mut tree, &env)?;
        let config: Config =
            serde_json::from_value(tree).map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |msg: String| Err(ConfigError::Invalid(msg));
        if self.log.partitions == 0 {
            return invalid("log.partitions must be greater than 0".into());
        }
        let mut source_ids = HashSet::new();
        for source in &self.sources {
            if !source_ids.insert(source.id.as_str()) {
                return invalid(format!("duplicate source id {:?}", source.id));
            }
            if source.kind != "postgres" {
                return invalid(format!(
                    "source {:?}: unknown kind {:?} (known: postgres)",
                    source.id, source.kind
                ));
            }
            if let Some(backpressure) = &source.memory_backpressure
                && let Err(why) = backpressure.validate()
            {
                return invalid(format!(
                    "source {:?}: memory_backpressure: {why}",
                    source.id
                ));
            }
            // The id names the etl pipeline and so the replication slot.
            if etl_postgres::slots::validate_pipeline_id(&source.id).is_err() {
                return invalid(format!(
                    "source id {:?}: must be 1 to 28 lowercase ASCII letters, numbers or underscores",
                    source.id
                ));
            }
        }
        let kinds = default_sink_registry().kinds();
        let mut pipeline_ids = HashSet::new();
        for pipeline in &self.pipelines {
            if !pipeline_ids.insert(pipeline.id.as_str()) {
                return invalid(format!("duplicate pipeline id {:?}", pipeline.id));
            }
            if !source_ids.contains(pipeline.source.as_str()) {
                return invalid(format!(
                    "pipeline {:?}: unknown source {:?}",
                    pipeline.id, pipeline.source
                ));
            }
            if !kinds.contains(&pipeline.sink.kind.as_str()) {
                return invalid(format!(
                    "pipeline {:?}: unknown sink kind {:?} (known: {})",
                    pipeline.id,
                    pipeline.sink.kind,
                    kinds.join(", ")
                ));
            }
        }
        Ok(())
    }
}

fn interpolate_tree(
    value: &mut serde_json::Value,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<(), ConfigError> {
    match value {
        serde_json::Value::String(s) => *s = interpolate(s, env)?,
        serde_json::Value::Array(items) => {
            for item in items {
                interpolate_tree(item, env)?;
            }
        }
        serde_json::Value::Object(map) => {
            for item in map.values_mut() {
                interpolate_tree(item, env)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Replace every `${NAME}` (`NAME` = `[A-Za-z_][A-Za-z0-9_]*`) with its value. Any other `$`,
/// including a `${` that is not a well-formed reference, is kept as is.
fn interpolate(s: &str, env: &impl Fn(&str) -> Option<String>) -> Result<String, ConfigError> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let name_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        let name = &after[..name_len];
        let well_formed = after[name_len..].starts_with('}')
            && name
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
        if well_formed {
            let value = env(name).ok_or_else(|| ConfigError::MissingEnv {
                var: name.to_owned(),
            })?;
            out.push_str(&value);
            rest = &after[name_len + 1..];
        } else {
            out.push_str("${");
            rest = after;
        }
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    const MINIMAL: &str = "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: postgres://src, publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
";

    fn parse(yaml: &str) -> Result<Config, ConfigError> {
        Config::parse_with_env(yaml, no_env)
    }

    #[test]
    fn loads_example_yaml() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let config = Config::load(&path).unwrap();
        assert_eq!(config.log.partitions, 16);
        assert_eq!(config.sources[0].id, "main");
        assert_eq!(config.sources[0].publication, "walle_pub");
        assert_eq!(config.pipelines[0].id, "users-to-hook");
        assert_eq!(config.pipelines[0].sink.kind, "webhook");
        assert_eq!(
            config.pipelines[0].sink.config["url"],
            "http://localhost:9000/hook"
        );
    }

    #[test]
    fn env_interpolation() {
        let yaml = "
system_db: postgres://u:${PW}@${HOST}:5432/db
sources:
  - { id: main, kind: postgres, connection: 'postgres://x', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: webhook, config: { url: 'http://${HOST}/hook', cost: '$5 and $$ and ${' } }
";
        let env = |name: &str| match name {
            "PW" => Some("s3cret".to_owned()),
            "HOST" => Some("db.internal".to_owned()),
            _ => None,
        };
        let config = Config::parse_with_env(yaml, env).unwrap();
        assert_eq!(config.system_db, "postgres://u:s3cret@db.internal:5432/db");
        assert_eq!(
            config.pipelines[0].sink.config["url"],
            "http://db.internal/hook"
        );
        assert_eq!(config.pipelines[0].sink.config["cost"], "$5 and $$ and ${");
    }

    #[test]
    fn missing_env_var_errors() {
        let err = parse("system_db: ${WALLE_NOPE}\n").unwrap_err();
        assert!(matches!(err, ConfigError::MissingEnv { .. }));
        assert!(err.to_string().contains("WALLE_NOPE"), "{err}");
    }

    #[test]
    fn minimal_is_valid() {
        let config = parse(MINIMAL).unwrap();
        assert_eq!(config.log.partitions, 16);
        assert_eq!(config.pipelines[0].sink.config, serde_json::Value::Null);
    }

    #[test]
    fn unknown_key_rejected() {
        let err = parse(&format!("{MINIMAL}extra: 1\n")).unwrap_err();
        assert!(err.to_string().contains("extra"), "{err}");
        let err =
            parse(&MINIMAL.replace("publication: pub", "publication: pub, nope: 1")).unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");
    }

    #[test]
    fn pipeline_unknown_source_rejected() {
        let err = parse(&MINIMAL.replace("source: main", "source: other")).unwrap_err();
        assert!(err.to_string().contains("other"), "{err}");
    }

    #[test]
    fn unknown_sink_kind_rejected() {
        let err = parse(&MINIMAL.replace("kind: stdout", "kind: carrier-pigeon")).unwrap_err();
        assert!(err.to_string().contains("carrier-pigeon"), "{err}");
    }

    #[test]
    fn zero_partitions_rejected() {
        let err = parse(&format!("{MINIMAL}log: {{ partitions: 0 }}\n")).unwrap_err();
        assert!(err.to_string().contains("partitions"), "{err}");
    }

    #[test]
    fn duplicate_ids_rejected() {
        let dup_source = MINIMAL.replace(
            "pipelines:",
            "  - { id: main, kind: postgres, connection: x, publication: p }\npipelines:",
        );
        assert!(
            parse(&dup_source)
                .unwrap_err()
                .to_string()
                .contains("duplicate source")
        );
        let dup_pipeline =
            format!("{MINIMAL}  - id: p1\n    source: main\n    sink: {{ kind: stdout }}\n");
        assert!(
            parse(&dup_pipeline)
                .unwrap_err()
                .to_string()
                .contains("duplicate pipeline")
        );
    }

    #[test]
    fn source_id_must_fit_etl_rules() {
        let err = parse(&MINIMAL.replace("id: main", "id: Main-1")).unwrap_err();
        assert!(err.to_string().contains("Main-1"), "{err}");
    }
    #[test]
    fn memory_backpressure_omitted_is_off() {
        assert_eq!(parse(MINIMAL).unwrap().sources[0].memory_backpressure, None);
    }

    fn with_backpressure(block: &str) -> String {
        MINIMAL.replace(
            "publication: pub }",
            &format!("publication: pub, memory_backpressure: {block} }}"),
        )
    }

    #[test]
    fn memory_backpressure_block_parsed() {
        let config = parse(&with_backpressure(
            "{ pause_ratio: 0.9, resume_ratio: 0.8 }",
        ))
        .unwrap();
        assert_eq!(
            config.sources[0].memory_backpressure,
            Some(MemoryBackpressureConfig {
                pause_ratio: 0.9,
                resume_ratio: 0.8
            })
        );
    }

    #[test]
    fn memory_backpressure_invalid_ratios_rejected() {
        for block in [
            "{ pause_ratio: 0.0, resume_ratio: 0.0 }",
            "{ pause_ratio: 1.1, resume_ratio: 0.5 }",
            "{ pause_ratio: 0.5, resume_ratio: 0.0 }",
            "{ pause_ratio: 0.5, resume_ratio: -0.1 }",
            "{ pause_ratio: 0.8, resume_ratio: 0.8 }",
            "{ pause_ratio: 0.7, resume_ratio: 0.8 }",
            "{ pause_ratio: .nan, resume_ratio: 0.5 }",
        ] {
            let err = parse(&with_backpressure(block)).unwrap_err();
            assert!(
                err.to_string().contains("memory_backpressure"),
                "{block}: {err}"
            );
        }
    }

    #[test]
    fn memory_backpressure_unknown_field_rejected() {
        let block = "{ pause_ratio: 0.9, resume_ratio: 0.8, extra: 1 }";
        let err = parse(&with_backpressure(block)).unwrap_err();
        assert!(err.to_string().contains("extra"), "{err}");
    }
}
