//! JSON Schema helpers for config fields whose Rust type differs from what `walle.yaml` holds
//! (D4): durations and byte sizes are written as text, and a schema's `default` must read the
//! way a user writes it.

use std::time::Duration;

use schemars::{Schema, SchemaGenerator, json_schema};
use serde::Serializer;

/// Serializes `duration` as humantime text in its largest exact unit (`25s`, `1h`, `90d`), for
/// the `default` of a duration field (`#[serde(serialize_with = …)]`; the config structs never
/// serialize otherwise). A duration with no exact unit falls back to humantime's own format.
pub fn ser_duration<S: Serializer>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    const UNITS: [(u128, &str); 5] = [
        (86_400_000, "d"),
        (3_600_000, "h"),
        (60_000, "m"),
        (1_000, "s"),
        (1, "ms"),
    ];
    let millis = duration.as_millis();
    let exact = duration.subsec_nanos().is_multiple_of(1_000_000);
    match UNITS.iter().find(|(unit, _)| millis.is_multiple_of(*unit)) {
        _ if millis == 0 => serializer.serialize_str("0s"),
        Some((unit, name)) if exact => {
            serializer.collect_str(&format_args!("{}{name}", millis / unit))
        }
        _ => serializer.collect_str(&humantime::format_duration(*duration)),
    }
}

/// [`ser_duration`] for an optional duration; `None` is `null`.
pub fn ser_optional_duration<S: Serializer>(
    duration: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match duration {
        Some(duration) => ser_duration(duration, serializer),
        None => serializer.serialize_none(),
    }
}

/// A byte size: a number of bytes, or text such as `512MiB`.
pub fn byte_size(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": ["string", "integer"],
        "minimum": 0,
    })
}

/// [`byte_size`], or `null`.
pub fn optional_byte_size(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": ["string", "integer", "null"],
        "minimum": 0,
    })
}

/// A duration as humantime text, or `null`.
pub fn optional_duration(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "type": ["string", "null"],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Serialize)]
    struct Durations {
        #[serde(serialize_with = "ser_duration")]
        one: Duration,
        #[serde(serialize_with = "ser_optional_duration")]
        some: Option<Duration>,
        #[serde(serialize_with = "ser_optional_duration")]
        none: Option<Duration>,
        #[serde(serialize_with = "ser_duration")]
        days: Duration,
        #[serde(serialize_with = "ser_duration")]
        zero: Duration,
        #[serde(serialize_with = "ser_duration")]
        odd: Duration,
    }

    #[test]
    fn durations_serialize_as_humantime() {
        let value = serde_json::to_value(Durations {
            one: Duration::from_secs(25),
            some: Some(Duration::from_secs(3600)),
            none: None,
            days: Duration::from_secs(90 * 86_400),
            zero: Duration::ZERO,
            odd: Duration::from_micros(1_500),
        })
        .unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "one": "25s", "some": "1h", "none": null, "days": "90d", "zero": "0s",
                "odd": "1ms 500us",
            })
        );
    }
}
