//! Trace propagation across walle's hops. The reader stamps each change of a sampled batch with
//! the W3C `traceparent` of its batch span ([`current_traceparent`]); the worker continues those
//! traces in its delivery span ([`deliver_span`]); a sink forwards the delivery span's
//! `traceparent` to its receiver.

use std::collections::HashSet;

use opentelemetry::Context;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator as _};
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tracing::Span;
use tracing::field::Empty;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

const TRACEPARENT: &str = "traceparent";

/// Carries one `traceparent` value in and out of the propagator; other fields are dropped.
struct Traceparent(Option<String>);

impl Injector for Traceparent {
    fn set(&mut self, key: &str, value: String) {
        if key == TRACEPARENT {
            self.0 = Some(value);
        }
    }
}

impl Extractor for Traceparent {
    fn get(&self, key: &str) -> Option<&str> {
        (key == TRACEPARENT).then_some(self.0.as_deref()).flatten()
    }

    fn keys(&self) -> Vec<&str> {
        vec![TRACEPARENT]
    }
}

/// The W3C `traceparent` of the current `tracing` span when its OpenTelemetry context is
/// sampled, else `None` (no span, no trace layer, or not sampled).
pub fn current_traceparent() -> Option<String> {
    let context = Span::current().context();
    if !context.span().span_context().is_sampled() {
        return None;
    }
    let mut carrier = Traceparent(None);
    TraceContextPropagator::new().inject_context(&context, &mut carrier);
    carrier.0
}

/// The remote context a `traceparent` names, or `None` when it is malformed or invalid.
pub fn context_from_traceparent(s: &str) -> Option<Context> {
    let carrier = Traceparent(Some(s.to_owned()));
    let context = TraceContextPropagator::new().extract(&carrier);
    context.span().span_context().is_valid().then_some(context)
}

/// The span of one sink delivery over changes carrying `traces`: `walle.deliver`, whose parent is
/// the first trace's context and which links every other distinct one. Fields `pipeline` and
/// `changes` are left for the caller to record.
///
/// Without traces (or none that parses) this is [`Span::none`], which costs nothing.
pub fn deliver_span(traces: &[&str]) -> Span {
    if traces.is_empty() {
        return Span::none();
    }
    let mut seen = HashSet::new();
    let mut contexts = traces
        .iter()
        .filter(|tp| seen.insert(**tp))
        .filter_map(|tp| context_from_traceparent(tp));
    let Some(parent) = contexts.next() else {
        return Span::none();
    };
    let parent_span = parent.span().span_context().clone();
    let span = tracing::info_span!("walle.deliver", pipeline = Empty, changes = Empty);
    // Fails only when no trace layer is installed, where there is nothing to parent.
    let _ = span.set_parent(parent);
    for context in contexts {
        let linked = context.span().span_context().clone();
        if linked != parent_span {
            span.add_link(linked);
        }
    }
    span
}
