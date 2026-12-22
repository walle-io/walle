//! Development sink: one payload v1 JSON object per line (see `walle_core::payload`).

use std::io::Write;
use std::sync::Mutex;

use async_trait::async_trait;
use walle_core::Change;
use walle_core::payload::ChangeV1;
use walle_core::sink::{
    BatchOutcome, Delivery, DeliveryGuarantee, Sink, SinkCapabilities, SinkError, SinkFactory,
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
        write_lines(&mut **out, batch, |_, c| encode(c))
    }

    /// Like `deliver`, but each line carries the change's log `offset`, as the webhook sends it
    /// (no fencing headers: stdout has none). A development sink: the fence is not checked.
    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        let mut out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        write_lines(&mut **out, batch, |i, c| {
            encode_with_offset(c, delivery.fencing(i, c).offset)
        })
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
    encode_with_offset(change, None)
}

/// One payload v1 JSON line with the change's log `offset` (`None`: omitted, the bytes of
/// [`encode`]).
fn encode_with_offset(change: &Change, offset: Option<u64>) -> Result<Vec<u8>, SinkError> {
    let mut line = serde_json::to_vec(&ChangeV1::with_offset(change, offset))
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
    encode: impl Fn(usize, &Change) -> Result<Vec<u8>, SinkError>,
) -> BatchOutcome {
    let mut outcome = Vec::with_capacity(batch.len());
    let mut failed = false;
    for (index, change) in batch.iter().enumerate() {
        if failed {
            outcome.push(Err(SinkError::retryable(
                "not attempted: an earlier change of the batch failed",
            )));
            continue;
        }
        let result = encode(index, change).and_then(|line| {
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
        let outcome = write_lines(&mut out, &batch, |_, c| {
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

    /// A writer whose bytes the test can read back.
    #[derive(Clone, Default)]
    struct Shared(std::sync::Arc<Mutex<Vec<u8>>>);

    impl Write for Shared {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A fenced delivery prints each change's `offset`, as the webhook sends it; `deliver` prints
    /// the bytes it always did.
    #[tokio::test]
    async fn fenced_lines_carry_the_offset() {
        use walle_core::sink::{AlwaysValid, Delivery};
        let batch = [change("s", 1, 1), change("s", 2, 2)];
        let out = Shared::default();
        let sink = StdoutSink::new(Box::new(out.clone()));
        let delivery = Delivery {
            pipeline: "p",
            partition: 3,
            epoch: 9,
            offsets: &[40],
            fence: &AlwaysValid,
        };
        let outcome = sink.deliver_fenced(&batch, delivery).await;
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
        let mut want = Vec::new();
        for (c, offset) in batch.iter().zip([Some(40), None]) {
            want.extend(serde_json::to_vec(&ChangeV1::with_offset(c, offset)).unwrap());
            want.push(b'\n');
        }
        assert_eq!(*out.0.lock().unwrap(), want, "a missing offset is omitted");

        out.0.lock().unwrap().clear();
        let outcome = sink.deliver(&batch).await;
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
        let plain: Vec<u8> = batch.iter().flat_map(|c| encode(c).unwrap()).collect();
        assert_eq!(*out.0.lock().unwrap(), plain);
    }

    fn replayed(mut c: walle_core::Change) -> walle_core::Change {
        c.replay = Some(std::sync::Arc::new(walle_core::replay::ReplayMark {
            id: walle_core::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        c
    }

    /// stdout has no headers: a replay is told by payload v1's `replay` field, fenced or not.
    #[tokio::test]
    async fn replay_headers_never_carry_walle_epoch() {
        use walle_core::payload::hex;
        use walle_core::sink::{AlwaysValid, Delivery};
        let live = change("s", 1, 1);
        let batch = [replayed(live.clone())];
        let want = serde_json::json!({
            "id": "rp-7", "of": hex(&live.idempotency_key()), "epoch": 5
        });
        let out = Shared::default();
        let sink = StdoutSink::new(Box::new(out.clone()));
        let delivery = Delivery {
            pipeline: "p",
            partition: 3,
            epoch: 9,
            offsets: &[40],
            fence: &AlwaysValid,
        };
        assert!(sink.deliver_fenced(&batch, delivery).await[0].is_ok());
        assert!(sink.deliver(&batch).await[0].is_ok());
        let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        assert!(!text.contains("walle-"), "{text}");
        assert_eq!(text.lines().count(), 2);
        for line in text.lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(v["replay"], want);
            assert_eq!(v["idempotency_key"], hex(&batch[0].idempotency_key()));
        }
    }
}
