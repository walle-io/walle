//! Development sink: one payload v1 JSON object per line (see `walle_core::payload`).

use std::io::Write;
use std::sync::Mutex;

use async_trait::async_trait;
use walle_core::Change;
use walle_core::payload::ChangeV1;
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCapabilities, SinkError, SinkFactory,
};

pub struct StdoutSink {
    out: Mutex<Box<dyn Write + Send>>,
}

impl StdoutSink {
    pub fn new(out: Box<dyn Write + Send>) -> Self {
        Self {
            out: Mutex::new(out),
        }
    }
}

#[async_trait]
impl Sink for StdoutSink {
    fn kind(&self) -> &'static str {
        "stdout"
    }

    /// Writes are blocking `std::io` calls: fine for a development sink, not for production.
    /// After the first error of any class nothing else in the batch is written; the rest is
    /// `Retryable`.
    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        let mut out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        write_lines(&mut **out, batch, encode)
    }

    async fn flush(&self) -> Result<(), SinkError> {
        self.out
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush()
            .map_err(|e| SinkError::retryable(format!("flush: {e}")))
    }
}

/// One payload v1 JSON line.
fn encode(change: &Change) -> Result<Vec<u8>, SinkError> {
    let mut line = serde_json::to_vec(&ChangeV1(change))
        .map_err(|e| SinkError::fatal(format!("serialize change: {e}")))?;
    line.push(b'\n');
    Ok(line)
}

/// Write each change of `batch` as `encode` makes it. The sink cannot tell keys apart, so it
/// stops at the first failure of any class (encoding or I/O): every later change is reported
/// `Retryable` "not attempted", never written past a failed one.
fn write_lines(
    out: &mut dyn Write,
    batch: &[Change],
    encode: impl Fn(&Change) -> Result<Vec<u8>, SinkError>,
) -> BatchOutcome {
    let mut outcome = Vec::with_capacity(batch.len());
    let mut failed = false;
    for change in batch {
        if failed {
            outcome.push(Err(SinkError::retryable(
                "not attempted: an earlier change of the batch failed",
            )));
            continue;
        }
        let result = encode(change).and_then(|line| {
            out.write_all(&line)
                .map_err(|e| SinkError::retryable(format!("write: {e}")))
        });
        failed = result.is_err();
        outcome.push(result);
    }
    outcome
}

/// Builds `StdoutSink` on the process stdout. Config: `null` or `{}`.
pub struct StdoutSinkFactory;

impl SinkFactory for StdoutSinkFactory {
    fn kind(&self) -> &'static str {
        "stdout"
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            guarantees: &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
            ],
            per_message_outcome: true,
        }
    }

    /// `null` or `{}`: the sink takes no options.
    fn config_schema(&self, _generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "The stdout sink takes no options: omit `config`, or write `{}`.",
            "type": ["object", "null"],
            "additionalProperties": false,
        })
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        match &config {
            serde_json::Value::Null => {}
            serde_json::Value::Object(map) if map.is_empty() => {}
            serde_json::Value::Object(map) => {
                let keys: Vec<_> = map.keys().cloned().collect();
                return Err(SinkError::fatal(format!(
                    "stdout sink takes no options, got: {}",
                    keys.join(", ")
                )));
            }
            other => {
                return Err(SinkError::fatal(format!(
                    "stdout sink config must be an object, got: {other}"
                )));
            }
        }
        Ok(Box::new(StdoutSink::new(Box::new(std::io::stdout()))))
    }
}

#[cfg(test)]
mod tests {
    use walle_core::sink::ErrorClass;
    use walle_testkit::change;

    use super::*;

    /// A failure of any class stops the batch: nothing after it is written, and the rest is
    /// reported `Retryable` "not attempted" (the sink cannot tell keys apart).
    #[test]
    fn stops_at_the_first_error_of_any_class() {
        let batch = [change("s", 1, 1), change("s", 2, 2), change("s", 3, 3)];
        let mut out = Vec::new();
        let outcome = write_lines(&mut out, &batch, |c| {
            if c.position == batch[1].position {
                return Err(SinkError::fatal("cannot encode"));
            }
            encode(c)
        });
        assert_eq!(outcome.len(), 3);
        assert!(outcome[0].is_ok());
        assert_eq!(outcome[1].as_ref().unwrap_err().class, ErrorClass::Fatal);
        let rest = outcome[2].as_ref().expect_err("not attempted");
        assert_eq!(rest.class, ErrorClass::Retryable);
        assert!(rest.message.contains("not attempted"), "{}", rest.message);
        assert_eq!(
            out,
            encode(&batch[0]).unwrap(),
            "only the first change is written"
        );
    }
}
