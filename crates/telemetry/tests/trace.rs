//! Trace propagation across hops: `traceparent` stamping and the delivery span.

use opentelemetry::trace::{SpanId, TraceId};
use walle_telemetry::testing::TraceCapture;
use walle_telemetry::trace::{context_from_traceparent, current_traceparent, deliver_span};

const TRACE_A: &str = "0af7651916cd43dd8448eb211c80319c";
const TRACE_B: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

fn traceparent(trace: &str, span: &str) -> String {
    format!("00-{trace}-{span}-01")
}

#[test]
fn sampled_span_has_a_traceparent() {
    let capture = TraceCapture::new(1.0);
    let traceparent = tracing::subscriber::with_default(capture.subscriber(), || {
        tracing::info_span!("work").in_scope(current_traceparent)
    });
    let traceparent = traceparent.expect("sampled span yields a traceparent");
    let spans = capture.finished_spans();
    assert_eq!(spans.len(), 1);
    let context = spans[0].span_context.clone();
    assert_eq!(
        traceparent,
        format!("00-{}-{}-01", context.trace_id(), context.span_id())
    );
    // The value parses back to the same span.
    let parsed = context_from_traceparent(&traceparent).unwrap();
    use opentelemetry::trace::TraceContextExt as _;
    assert_eq!(parsed.span().span_context().trace_id(), context.trace_id());
}

#[test]
fn unsampled_or_untraced_span_has_no_traceparent() {
    let capture = TraceCapture::new(0.0);
    let unsampled = tracing::subscriber::with_default(capture.subscriber(), || {
        tracing::info_span!("work").in_scope(current_traceparent)
    });
    assert_eq!(unsampled, None);
    // No OpenTelemetry layer at all.
    assert_eq!(current_traceparent(), None);
}

#[test]
fn malformed_traceparent_is_none() {
    assert!(context_from_traceparent("garbage").is_none());
    assert!(context_from_traceparent(&traceparent(TRACE_A, "0000000000000000")).is_none());
}

#[test]
fn deliver_span_parents_first_and_links_rest() {
    let capture = TraceCapture::new(1.0);
    let a = traceparent(TRACE_A, "b7ad6b7169203331");
    let b = traceparent(TRACE_B, "00f067aa0ba902b7");
    // Three changes, two distinct traces.
    tracing::subscriber::with_default(capture.subscriber(), || {
        deliver_span(&[&a, &b, &a]).in_scope(|| {});
    });

    let spans = capture.finished_spans();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.name, "walle.deliver");
    assert_eq!(
        span.span_context.trace_id(),
        TraceId::from_hex(TRACE_A).unwrap()
    );
    assert_eq!(
        span.parent_span_id,
        SpanId::from_hex("b7ad6b7169203331").unwrap()
    );
    assert!(span.span_context.is_sampled());
    let links: Vec<_> = span.links.iter().collect();
    assert_eq!(links.len(), 1, "{links:?}");
    assert_eq!(
        links[0].span_context.trace_id(),
        TraceId::from_hex(TRACE_B).unwrap()
    );
    assert_eq!(
        links[0].span_context.span_id(),
        SpanId::from_hex("00f067aa0ba902b7").unwrap()
    );
}

#[test]
fn deliver_span_none_without_traces() {
    let capture = TraceCapture::new(1.0);
    tracing::subscriber::with_default(capture.subscriber(), || {
        assert!(deliver_span(&[]).is_none());
        // Nothing parses: no span either.
        assert!(deliver_span(&["garbage"]).is_none());
    });
    assert!(capture.finished_spans().is_empty());
}

#[tokio::test]
async fn log_append_joins_the_batch_trace() {
    use std::sync::Arc;

    use tracing::Instrument as _;
    use walle_core::log::{LogStore as _, WriterLease};
    use walle_telemetry::testing::MetricsCapture;
    use walle_telemetry::{LogMetrics, MeteredLog};
    use walle_testkit::{MemoryLog, change};

    let capture = TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());
    let metrics = MetricsCapture::new();
    let log = MeteredLog::new(
        Arc::new(MemoryLog::new(1)),
        MemoryLog::DEFAULT_NAMESPACE,
        LogMetrics::new(&metrics.meter()),
    );
    let lease = WriterLease {
        writer: "reader:s".into(),
        epoch: 1,
    };
    log.append(&lease, 0, vec![change("s", 1, 1)])
        .instrument(tracing::info_span!("walle.source.batch"))
        .await
        .unwrap();

    let spans = capture.finished_spans();
    let find = |name: &str| spans.iter().find(|s| s.name == name).unwrap();
    let (append, batch) = (find("log.append"), find("walle.source.batch"));
    assert_eq!(
        append.span_context.trace_id(),
        batch.span_context.trace_id()
    );
    assert_eq!(append.parent_span_id, batch.span_context.span_id());
}
