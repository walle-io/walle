//! Behaviour every `Sink` must have. Call `run_all` from a sink crate's tests.

use walle_core::sink::{AlwaysValid, Delivery, Sink, SinkCapabilities};
use walle_core::{Change, Op, Position, Row, Value};

use crate::change;

/// Representative changes: insert, update with `before`, delete, and an insert with
/// awkward values (NaN, raw bytes).
pub fn sample_changes() -> Vec<Change> {
    let insert = change("src", 1, 1);
    let mut update = change("src", 2, 1);
    update.op = Op::Update;
    update.before = Some(Row(vec![Value::Int(1)]));
    let mut delete = change("src", 3, 1);
    delete.op = Op::Delete;
    delete.before = Some(Row(vec![Value::Int(1)]));
    delete.after = None;
    let mut awkward = change("src", 4, 2);
    awkward.position = Position::postgres(4, 1);
    awkward.after = Some(Row(vec![
        Value::Int(2),
        Value::Float(f64::NAN),
        Value::Bytes(bytes_of(b"\x00\xff")),
    ]));
    vec![insert, update, delete, awkward]
}

fn bytes_of(b: &'static [u8]) -> bytes::Bytes {
    bytes::Bytes::from_static(b)
}

/// Outcome length must equal batch length for empty, single and full batches, and for a full
/// batch through `deliver_fenced` with a valid fence; `flush` succeeds.
/// When `caps.per_message_outcome` is `false`, every outcome of a batch must be `Ok` or every
/// one `Err`.
pub async fn run_all(sink: &dyn Sink, caps: SinkCapabilities, sample: Vec<Change>) {
    assert!(
        sink.deliver(&[]).await.is_empty(),
        "empty batch must yield empty outcome"
    );
    let one = sink.deliver(&sample[..1]).await;
    assert_eq!(one.len(), 1, "outcome length for single batch");
    let all = sink.deliver(&sample).await;
    assert_eq!(all.len(), sample.len(), "outcome length for full batch");
    let offsets: Vec<u64> = (0..sample.len() as u64).collect();
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 1,
        offsets: &offsets,
        fence: &AlwaysValid,
    };
    let fenced = sink.deliver_fenced(&sample, delivery).await;
    assert_eq!(
        fenced.len(),
        sample.len(),
        "outcome length for a fenced full batch with a valid fence"
    );
    if !caps.per_message_outcome {
        assert!(
            all.iter().all(Result::is_ok) || all.iter().all(Result::is_err),
            "sink without per-message outcomes must report one Ok/Err class per batch: {all:?}"
        );
    }
    sink.flush().await.expect("flush after deliveries");
}
