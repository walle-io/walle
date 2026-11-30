//! The lazy connection: connected on the first `deliver`, connected again on the next one after a
//! failed attempt. Connection events feed `walle.nats.connection.events` and the logs.

use std::time::Duration;

use async_nats::jetstream::{self, context::ContextBuilder};
use async_nats::{Client, Event};
use opentelemetry::KeyValue;
use serde::Deserialize;
use tokio::sync::OnceCell;
use walle_core::sink::SinkError;
use walle_telemetry::NatsMetrics;

use crate::config::{NatsConfig, redact_url};

/// async-nats's own default for `max_ack_inflight`; the context never gets less than this, so
/// permit waits are rare. Every partition of a pipeline shares the context's permits, and a wait
/// for one counts toward the ack deadline, so a smaller value would turn into backpressure that
/// looks like ack timeouts.
const MIN_ACK_INFLIGHT: usize = 5_000;

/// A connected client and its JetStream context.
#[derive(Clone, Debug)]
pub struct Connected {
    pub(crate) client: Client,
    pub(crate) js: jetstream::Context,
}

/// Accessors for integration tests (feature `testing`).
#[cfg(feature = "testing")]
impl Connected {
    pub fn client(&self) -> &Client {
        &self.client
    }

    pub fn jetstream(&self) -> &jetstream::Context {
        &self.js
    }
}

/// The JetStream context for `client`. Its `timeout` bounds API requests and awaited acks; an ack
/// dropped unawaited is given up after the same time.
pub(crate) fn context(
    client: Client,
    ack_timeout: Duration,
    max_in_flight: usize,
) -> jetstream::Context {
    ContextBuilder::new()
        .timeout(ack_timeout)
        .ack_timeout(ack_timeout)
        .max_ack_inflight(max_in_flight.max(MIN_ACK_INFLIGHT))
        .build(client)
}

/// The connection of one sink, made on first use.
pub(crate) struct Conn {
    config: NatsConfig,
    metrics: NatsMetrics,
    /// The template's subject filter, looked up once after the first connect.
    pattern: String,
    cell: OnceCell<Connected>,
}

impl Conn {
    pub(crate) fn new(config: NatsConfig, metrics: NatsMetrics, pattern: String) -> Conn {
        Conn {
            config,
            metrics,
            pattern,
            cell: OnceCell::new(),
        }
    }

    /// The connection, connecting first if there is none. A failed connect leaves none, so the
    /// next call tries again. The error is `Retryable` (an outage or an auth failure) or `Fatal`
    /// (config that can never connect, such as an unreadable credentials file). What the caller
    /// does with the class differs: `NatsSink::deliver` maps every connect error to `Retryable`,
    /// so `at_least_once` and `at_most_once` retry even a `Fatal` one, while the `exactly_once`
    /// `open` propagates the class, so a `Fatal` stops the worker.
    pub(crate) async fn get(&self) -> Result<&Connected, SinkError> {
        let mut first = false;
        let connected = self
            .cell
            .get_or_try_init(|| {
                first = true;
                self.connect()
            })
            .await?;
        if first {
            // Off the delivery path: with publish-only permissions the lookups time out, and
            // their outcome never affects delivery.
            let js = connected.js.clone();
            let pattern = self.pattern.clone();
            tokio::spawn(async move { log_streams(&js, &pattern).await });
        }
        Ok(connected)
    }

    async fn connect(&self) -> Result<Connected, SinkError> {
        install_crypto_provider();
        let servers = self.config.server_list();
        let shown = servers
            .iter()
            .map(|s| redact_url(s))
            .collect::<Vec<_>>()
            .join(",");
        let metrics = self.metrics.clone();
        let options = self
            .config
            .connect_options()
            .await?
            .event_callback(move |event| {
                on_event(&metrics, &event);
                async {}
            });
        let client = options
            .connect(servers.as_slice())
            .await
            .map_err(|e| SinkError::retryable(format!("nats connect to {shown}: {e}")))?;
        let js = context(
            client.clone(),
            Duration::from_millis(self.config.ack_timeout_ms),
            self.config.max_in_flight,
        );
        tracing::info!(
            servers = %shown,
            server = %client.server_info().server_name,
            version = %client.server_info().version,
            "nats connected"
        );
        Ok(Connected { client, js })
    }
}

/// async-nats builds its TLS config from rustls's process default provider, which rustls cannot
/// pick on its own when the build enables both `aws-lc-rs` and `ring` (tests do, through
/// testcontainers). Install aws-lc-rs when none is installed, as the API server does.
pub(crate) fn install_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Fails only when another thread installed one first, which is as good.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

/// The event's `event` attribute, or `None` for events that are not counted.
fn event_name(event: &Event) -> Option<&'static str> {
    match event {
        Event::Connected => Some("connected"),
        Event::Disconnected => Some("disconnected"),
        Event::ServerError(_) => Some("server_error"),
        Event::SlowConsumer(_) => Some("slow_consumer"),
        Event::LameDuckMode => Some("lame_duck"),
        Event::ClientError(_) => Some("client_error"),
        Event::Draining | Event::Closed => None,
    }
}

fn on_event(metrics: &NatsMetrics, event: &Event) {
    if let Some(name) = event_name(event) {
        metrics
            .connection_events
            .add(1, &[KeyValue::new("event", name)]);
    }
    match event {
        Event::Connected => tracing::info!("nats connection established"),
        Event::Disconnected => tracing::warn!("nats connection lost; reconnecting"),
        // A publish permission violation reaches the client only here, with the server's text.
        Event::ServerError(e) => tracing::error!("nats server error: {e}"),
        Event::ClientError(e) => tracing::error!("nats client error: {e}"),
        Event::LameDuckMode => tracing::warn!("nats server entered lame duck mode"),
        Event::SlowConsumer(sid) => tracing::warn!("nats slow consumer on subscription {sid}"),
        Event::Draining | Event::Closed => tracing::info!("nats connection {event}"),
    }
}

/// One page of `$JS.API.STREAM.NAMES`.
#[derive(Deserialize)]
struct StreamNames {
    #[serde(default)]
    streams: Option<Vec<String>>,
}

/// The names of the streams binding `pattern` (the first page, up to 1024). async-nats 0.53 has
/// no subject filter on `stream_names()` (only `stream_by_subject`, which returns the first), so
/// this sends the `STREAM.NAMES` request with a subject itself. `Err` holds the reason.
pub(crate) async fn stream_names(
    js: &jetstream::Context,
    pattern: &str,
) -> Result<Vec<String>, String> {
    match js
        .request::<_, _, jetstream::response::Response<StreamNames>>(
            "STREAM.NAMES",
            &serde_json::json!({ "subject": pattern }),
        )
        .await
    {
        Ok(jetstream::response::Response::Ok(page)) => Ok(page.streams.unwrap_or_default()),
        Ok(jetstream::response::Response::Err { error }) => Err(error.to_string()),
        Err(e) => Err(e.to_string()),
    }
}

/// Log the streams binding `pattern`: INFO with each one's settings, WARN when none does. Never
/// fails: a stream may be created later.
async fn log_streams(js: &jetstream::Context, pattern: &str) {
    let names = match stream_names(js, pattern).await {
        Ok(names) => names,
        Err(e) => {
            tracing::warn!(subject = pattern, "nats stream lookup failed: {e}");
            return;
        }
    };
    if names.is_empty() {
        tracing::warn!(
            subject = pattern,
            "no nats stream binds the subject pattern; publishes fail until one does"
        );
        return;
    }
    for name in names {
        match js.get_stream(&name).await {
            Ok(stream) => {
                let c = &stream.cached_info().config;
                tracing::info!(
                    subject = pattern,
                    stream = %name,
                    subjects = ?c.subjects,
                    retention = ?c.retention,
                    discard = ?c.discard,
                    duplicate_window = ?c.duplicate_window,
                    max_msg_size = c.max_message_size,
                    num_replicas = c.num_replicas,
                    storage = ?c.storage,
                    allow_atomic = c.allow_atomic_publish,
                    "nats stream binds the subject pattern"
                );
            }
            Err(e) => {
                tracing::warn!(subject = pattern, stream = %name, "nats stream info failed: {e}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_nats::{ClientError, ServerError};

    #[test]
    fn event_names_follow_the_attribute_values() {
        let cases = [
            (Event::Connected, Some("connected")),
            (Event::Disconnected, Some("disconnected")),
            (
                Event::ServerError(ServerError::Other("x".into())),
                Some("server_error"),
            ),
            (Event::SlowConsumer(1), Some("slow_consumer")),
            (Event::LameDuckMode, Some("lame_duck")),
            (
                Event::ClientError(ClientError::Other("x".into())),
                Some("client_error"),
            ),
            (Event::Draining, None),
            (Event::Closed, None),
        ];
        for (event, name) in cases {
            assert_eq!(event_name(&event), name, "{event}");
        }
    }
}
