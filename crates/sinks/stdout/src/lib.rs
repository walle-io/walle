//! Development sink: one JSON line per change.

use std::io::Write;
use std::sync::Mutex;

use async_trait::async_trait;
use walle_core::Change;
use walle_core::sink::{BatchOutcome, Sink, SinkError, SinkFactory};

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
    /// After the first I/O error nothing else in the batch is written; the rest is `Retryable`.
    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        let mut out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        let mut outcome = Vec::with_capacity(batch.len());
        let mut io_failed = false;
        for change in batch {
            if io_failed {
                outcome.push(Err(SinkError::retryable(
                    "not attempted: earlier write failed",
                )));
                continue;
            }
            let result = serde_json::to_vec(change)
                .map_err(|e| SinkError::fatal(format!("serialize change: {e}")))
                .and_then(|mut line| {
                    line.push(b'\n');
                    out.write_all(&line).map_err(|e| {
                        io_failed = true;
                        SinkError::retryable(format!("write: {e}"))
                    })
                });
            outcome.push(result);
        }
        outcome
    }

    async fn flush(&self) -> Result<(), SinkError> {
        self.out
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush()
            .map_err(|e| SinkError::retryable(format!("flush: {e}")))
    }
}

/// Builds `StdoutSink` on the process stdout. Config: `null` or `{}`.
pub struct StdoutSinkFactory;

impl SinkFactory for StdoutSinkFactory {
    fn kind(&self) -> &'static str {
        "stdout"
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
