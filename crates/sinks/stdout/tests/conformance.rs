use std::io::Write;
use std::sync::{Arc, Mutex};

use walle_core::sink::{ErrorClass, Sink, SinkFactory};
use walle_core::{Change, Value};
use walle_sink_stdout::{StdoutSink, StdoutSinkFactory};
use walle_testkit::sink_conformance::{run_all, sample_changes};

#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Write for Shared {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn conformance() {
    run_all(
        &StdoutSink::new(Box::new(Shared::default())),
        StdoutSinkFactory.capabilities(),
        sample_changes(),
    )
    .await;
}

#[tokio::test]
async fn writes_one_json_line_per_change() {
    let buf = Shared::default();
    let sink = StdoutSink::new(Box::new(buf.clone()));
    let sample = sample_changes();
    let outcome = sink.deliver(&sample).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");

    let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), sample.len());
    for (line, expected) in lines.iter().zip(&sample) {
        let got: Change = serde_json::from_str(line).unwrap();
        if expected.position == sample[3].position {
            // NaN != NaN: compare the awkward row field by field.
            let row = &got.after.as_ref().unwrap().0;
            assert!(matches!(row[1], Value::Float(f) if f.is_nan()));
            assert_eq!(row[2], expected.after.as_ref().unwrap().0[2]);
        } else {
            assert_eq!(&got, expected);
        }
    }
}

#[test]
fn factory_accepts_empty_config() {
    let f = StdoutSinkFactory;
    assert_eq!(f.kind(), "stdout");
    assert!(f.build(serde_json::Value::Null).is_ok());
    assert!(f.build(serde_json::json!({})).is_ok());
}

#[test]
fn factory_rejects_unknown_config_key() {
    let err = StdoutSinkFactory
        .build(serde_json::json!({"x": 1}))
        .err()
        .expect("error");
    assert_eq!(err.class, ErrorClass::Fatal);
}

/// Fails exactly the write with index `fail_at` (a transient error), accepts all others.
struct FailOnce {
    fail_at: usize,
    calls: usize,
    written: Arc<Mutex<Vec<u8>>>,
}

impl Write for FailOnce {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let call = self.calls;
        self.calls += 1;
        if call == self.fail_at {
            return Err(std::io::Error::other("transient"));
        }
        self.written.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn stops_after_first_write_error() {
    let written = Arc::new(Mutex::new(Vec::new()));
    let sink = StdoutSink::new(Box::new(FailOnce {
        fail_at: 1,
        calls: 0,
        written: written.clone(),
    }));
    let sample = sample_changes();
    let outcome = sink.deliver(&sample[..3]).await;

    assert!(outcome[0].is_ok());
    for result in &outcome[1..] {
        assert_eq!(result.as_ref().unwrap_err().class, ErrorClass::Retryable);
    }
    // Nothing after the failure was written, so a retry of [1..] keeps per-key order.
    let text = String::from_utf8(written.lock().unwrap().clone()).unwrap();
    assert_eq!(text.lines().count(), 1);
}
