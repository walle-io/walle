//! Sink config and its translation to librdkafka client properties.

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;
use walle_core::sink::SinkError;

use crate::record::valid_topic_name;

/// `sink.config` of a `kind: kafka` sink: one record per change.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaConfig {
    /// Bootstrap brokers: `"h1:9092,h2:9092"` or a list.
    pub brokers: Brokers,
    /// Topic template, parsed by the sink at build: `{source}`, `{namespace}`, `{table}`; `{{`
    /// and `}}` are literal braces.
    pub topic: String,
    /// The Kafka client id.
    #[serde(default = "default_client_id")]
    pub client_id: String,
    /// Acknowledgement level.
    #[serde(default)]
    pub acks: Acks,
    /// Compression codec.
    #[serde(default)]
    pub compression: Compression,
    /// The codec's level; `null`: the codec's default. gzip 0 to 9, lz4 0 to 12, zstd 1 to 22.
    pub compression_level: Option<i32>,
    /// How long the producer waits to fill a batch, 0 to 900000.
    #[serde(default = "default_linger_ms")]
    pub linger_ms: u64,
    /// Bytes per batch, 1 to 2147483647.
    #[serde(default = "default_batch_size")]
    pub batch_size: u64,
    /// Records per batch, 1 to 1000000.
    #[serde(default = "default_batch_num_messages")]
    pub batch_num_messages: u64,
    /// A record waiting longer fails (retryable) and is parked. Greater than `linger_ms`.
    #[serde(default = "default_message_timeout_ms")]
    pub message_timeout_ms: u64,
    /// 1 to 900000.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// The largest record, 1000 to 1000000000; larger records go to the DLQ.
    #[serde(default = "default_message_max_bytes")]
    pub message_max_bytes: u64,
    /// In-flight requests per connection: 1 to 5 with `acks: all`; always 1 with `acks: leader`.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: u64,
    /// Records in the producer's local queue.
    #[serde(default = "default_queue_max_messages")]
    pub queue_max_messages: u64,
    /// KiB in the producer's local queue; must hold one record of `message_max_bytes`.
    #[serde(default = "default_queue_max_kbytes")]
    pub queue_max_kbytes: u64,
    /// How a record's key picks its partition.
    #[serde(default)]
    pub partitioner: Partitioner,
    /// Omitted: plaintext.
    #[serde(default)]
    pub security: Security,
    /// Settings of the transactional (exactly_once) sink; valid only with that delivery.
    #[serde(default)]
    pub transactions: Option<Transactions>,
    /// Free librdkafka properties, applied last. Keys walle sets from the fields above are
    /// rejected.
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

fn default_client_id() -> String {
    "walle".into()
}
fn default_linger_ms() -> u64 {
    5
}
fn default_batch_size() -> u64 {
    1_000_000
}
fn default_batch_num_messages() -> u64 {
    10_000
}
fn default_message_timeout_ms() -> u64 {
    30_000
}
fn default_request_timeout_ms() -> u64 {
    30_000
}
fn default_message_max_bytes() -> u64 {
    1_000_000
}
fn default_max_in_flight() -> u64 {
    5
}
fn default_queue_max_messages() -> u64 {
    100_000
}
fn default_queue_max_kbytes() -> u64 {
    1_048_576
}

/// `sink.config.transactions`: the exactly_once settings.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "KafkaTransactions")]
pub struct Transactions {
    /// `transactional.id` is `{transactional_id_prefix}{pipeline}-{partition}`.
    #[serde(default = "default_prefix")]
    pub transactional_id_prefix: String,
    /// Consumer group name prefix for the committed offsets: the group is
    /// `{group_prefix}{pipeline}-{partition}`. Both prefixes must be unique among deployments on
    /// one cluster.
    #[serde(default = "default_prefix")]
    pub group_prefix: String,
    /// The topic the pipeline's progress is committed to.
    #[serde(default = "default_offsets_topic")]
    pub offsets_topic: String,
    /// Create `offsets_topic` when missing; `false`: it must already exist.
    #[serde(default = "default_true")]
    pub create_offsets_topic: bool,
    /// `transaction.timeout.ms`, 1000 to 900000; `message_timeout_ms` must not exceed it.
    #[serde(default = "default_transaction_timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for Transactions {
    fn default() -> Self {
        Self {
            transactional_id_prefix: default_prefix(),
            group_prefix: default_prefix(),
            offsets_topic: default_offsets_topic(),
            create_offsets_topic: true,
            timeout_ms: default_transaction_timeout_ms(),
        }
    }
}

fn default_prefix() -> String {
    "walle-".into()
}
fn default_offsets_topic() -> String {
    "walle-offsets".into()
}
fn default_transaction_timeout_ms() -> u64 {
    60_000
}

/// `"h1:9092,h2:9092"` or `["h1:9092", "h2:9092"]`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum Brokers {
    One(String),
    Many(Vec<String>),
}

/// `sink.config.acks`: which replicas acknowledge a record.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Acks {
    /// Every in-sync replica, with the idempotent producer.
    #[default]
    All,
    /// The partition leader only; `max_in_flight` is then 1. Not with exactly_once.
    Leader,
}

/// `sink.config.compression`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    None,
    Gzip,
    Snappy,
    #[default]
    Lz4,
    Zstd,
}

impl Compression {
    fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }

    /// Valid `compression_level` range; `None` when the codec has no level.
    fn level_range(self) -> Option<(i32, i32)> {
        match self {
            Self::None | Self::Snappy => None,
            Self::Gzip => Some((0, 9)),
            Self::Lz4 => Some((0, 12)),
            Self::Zstd => Some((1, 22)),
        }
    }
}

/// `sink.config.partitioner`: librdkafka's partitioners.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Partitioner {
    #[default]
    Murmur2Random,
    Murmur2,
    ConsistentRandom,
    Consistent,
    Fnv1aRandom,
    Fnv1a,
}

impl Partitioner {
    fn as_str(self) -> &'static str {
        match self {
            Self::Murmur2Random => "murmur2_random",
            Self::Murmur2 => "murmur2",
            Self::ConsistentRandom => "consistent_random",
            Self::Consistent => "consistent",
            Self::Fnv1aRandom => "fnv1a_random",
            Self::Fnv1a => "fnv1a",
        }
    }
}

/// `sink.config.security.protocol`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SecurityProtocol {
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl SecurityProtocol {
    fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Ssl => "ssl",
            Self::SaslPlaintext => "sasl_plaintext",
            Self::SaslSsl => "sasl_ssl",
        }
    }

    fn uses_sasl(self) -> bool {
        matches!(self, Self::SaslPlaintext | Self::SaslSsl)
    }

    fn uses_tls(self) -> bool {
        matches!(self, Self::Ssl | Self::SaslSsl)
    }
}

/// `sink.config.security`: how the producer connects to the brokers.
#[derive(Debug, Clone, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Security {
    /// Implied when absent: `sasl_ssl` with `sasl`, `ssl` with only `tls`, else `plaintext`.
    pub protocol: Option<SecurityProtocol>,
    /// SASL authentication.
    pub sasl: Option<Sasl>,
    /// TLS settings.
    pub tls: Option<Tls>,
}

/// `sink.config.security.sasl.mechanism`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
pub enum SaslMechanism {
    #[serde(rename = "plain")]
    Plain,
    #[serde(rename = "scram_sha_256")]
    ScramSha256,
    #[serde(rename = "scram_sha_512")]
    ScramSha512,
}

impl SaslMechanism {
    fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// `sink.config.security.sasl`: SASL authentication.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Sasl {
    /// The SASL mechanism.
    pub mechanism: SaslMechanism,
    /// Must not be empty.
    pub username: String,
    /// Normally `${VAR}`.
    pub password: String,
}

impl fmt::Debug for Sasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sasl")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// `sink.config.security.tls`: TLS to the brokers.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "KafkaTls")]
pub struct Tls {
    /// The CA bundle (PEM); omitted: the system's CA store.
    pub ca_file: Option<String>,
    /// Client certificate (PEM); goes together with `key_file`.
    pub cert_file: Option<String>,
    /// Client private key (PEM); goes together with `cert_file`.
    pub key_file: Option<String>,
    /// The client key's password.
    pub key_password: Option<String>,
    /// Check the broker's certificate against its host name.
    #[serde(default = "default_true")]
    pub verify_hostname: bool,
}

fn default_true() -> bool {
    true
}

impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tls")
            .field("ca_file", &self.ca_file)
            .field("cert_file", &self.cert_file)
            .field("key_file", &self.key_file)
            .field(
                "key_password",
                &self.key_password.as_ref().map(|_| "<redacted>"),
            )
            .field("verify_hostname", &self.verify_hostname)
            .finish()
    }
}

/// Property keys walle sets from typed fields, with the field to use instead.
const OWNED: &[(&str, &str)] = &[
    ("bootstrap.servers", "brokers"),
    ("metadata.broker.list", "brokers"),
    ("client.id", "client_id"),
    ("acks", "acks"),
    ("request.required.acks", "acks"),
    ("enable.idempotence", "acks"),
    ("transactional.id", ""),
    ("transaction.timeout.ms", "transactions.timeout_ms"),
    // A consumer property: walle sets it on its own offset-reading consumer.
    ("isolation.level", ""),
    ("compression.codec", "compression"),
    ("compression.type", "compression"),
    ("compression.level", "compression_level"),
    ("linger.ms", "linger_ms"),
    ("queue.buffering.max.ms", "linger_ms"),
    ("batch.size", "batch_size"),
    ("batch.num.messages", "batch_num_messages"),
    ("message.timeout.ms", "message_timeout_ms"),
    ("delivery.timeout.ms", "message_timeout_ms"),
    ("request.timeout.ms", "request_timeout_ms"),
    ("message.max.bytes", "message_max_bytes"),
    ("max.in.flight.requests.per.connection", "max_in_flight"),
    ("max.in.flight", "max_in_flight"),
    ("queue.buffering.max.messages", "queue_max_messages"),
    ("queue.buffering.max.kbytes", "queue_max_kbytes"),
    ("partitioner", "partitioner"),
    // `lifo` reorders retried batches, so it would break per-key order.
    ("queuing.strategy", ""),
    ("security.protocol", "security.protocol"),
];

/// librdkafka property aliases (`rdkafka_conf.c`, `_RK_C_ALIAS`), alias first.
const ALIASES: &[(&str, &str)] = &[
    ("bootstrap.servers", "metadata.broker.list"),
    ("max.in.flight", "max.in.flight.requests.per.connection"),
    ("sasl.mechanism", "sasl.mechanisms"),
    ("linger.ms", "queue.buffering.max.ms"),
    ("compression.type", "compression.codec"),
    ("acks", "request.required.acks"),
    ("delivery.timeout.ms", "message.timeout.ms"),
];

/// The name librdkafka applies `k` as: a leading `topic.` is stripped (unknown global names fall
/// through to the default topic config, which strips it) and an alias resolves to its target.
fn canonical(k: &str) -> &str {
    let k = k.strip_prefix("topic.").unwrap_or(k);
    ALIASES
        .iter()
        .find(|(a, _)| *a == k)
        .map_or(k, |(_, target)| target)
}

impl KafkaConfig {
    /// Parse and deserialize a sink config; a serde error is `Fatal`.
    pub fn from_value(v: serde_json::Value) -> Result<KafkaConfig, SinkError> {
        serde_json::from_value(v)
            .map_err(|e| SinkError::fatal(format!("invalid kafka config: {e}")))
    }

    /// The resolved `transactions` block, or its defaults when absent.
    pub fn transactions(&self) -> Transactions {
        self.transactions.clone().unwrap_or_default()
    }

    /// `client_properties` plus `transactional.id = {prefix}{pipeline}-{partition}` and
    /// `transaction.timeout.ms`; checks the exactly_once constraints.
    pub fn transactional_properties(
        &self,
        pipeline: &str,
        partition: u32,
    ) -> Result<BTreeMap<String, String>, SinkError> {
        if self.acks == Acks::Leader {
            return Err(fatal(
                "acks leader cannot be used with delivery exactly_once (transactions need acks all)",
            ));
        }
        let t = self.transactions();
        if t.transactional_id_prefix.is_empty() {
            return Err(fatal(
                "transactions.transactional_id_prefix must not be empty",
            ));
        }
        if t.group_prefix.is_empty() {
            return Err(fatal("transactions.group_prefix must not be empty"));
        }
        if !valid_topic_name(&t.offsets_topic) {
            return Err(fatal(format!(
                "transactions.offsets_topic {:?} is not a valid topic name",
                t.offsets_topic
            )));
        }
        check_range("transactions.timeout_ms", t.timeout_ms, 1000, 900_000)?;
        let mut p = self.client_properties()?;
        if self.message_timeout_ms > t.timeout_ms {
            return Err(fatal(format!(
                "message_timeout_ms ({}) must not exceed transactions.timeout_ms ({}) under \
                 exactly_once",
                self.message_timeout_ms, t.timeout_ms
            )));
        }
        p.insert(
            "transactional.id".into(),
            format!("{}{pipeline}-{partition}", t.transactional_id_prefix),
        );
        p.insert("transaction.timeout.ms".into(), t.timeout_ms.to_string());
        Ok(p)
    }

    /// The full librdkafka property map, validated.
    pub fn client_properties(&self) -> Result<BTreeMap<String, String>, SinkError> {
        let mut p = BTreeMap::new();
        let mut put = |k: &str, v: String| {
            p.insert(k.to_owned(), v);
        };

        let brokers = match &self.brokers {
            Brokers::One(s) => vec![s.as_str()],
            Brokers::Many(v) => v.iter().map(String::as_str).collect(),
        };
        let brokers: Vec<&str> = brokers
            .into_iter()
            .flat_map(|s| s.split(','))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if brokers.is_empty() {
            return Err(fatal("brokers must list at least one broker"));
        }
        put("bootstrap.servers", brokers.join(","));
        put("client.id", self.client_id.clone());

        let max_in_flight = match self.acks {
            Acks::All => {
                put("acks", "all".into());
                put("enable.idempotence", "true".into());
                check_range("max_in_flight", self.max_in_flight, 1, 5)?;
                self.max_in_flight
            }
            Acks::Leader => {
                put("acks", "1".into());
                put("enable.idempotence", "false".into());
                // Retries must not reorder a partition.
                1
            }
        };
        put(
            "max.in.flight.requests.per.connection",
            max_in_flight.to_string(),
        );

        put("compression.codec", self.compression.as_str().into());
        if let Some(level) = self.compression_level {
            let Some((lo, hi)) = self.compression.level_range() else {
                return Err(fatal(format!(
                    "compression_level is not allowed with compression {}",
                    self.compression.as_str()
                )));
            };
            check_range("compression_level", level, lo, hi)?;
            put("compression.level", level.to_string());
        }

        check_range("linger_ms", self.linger_ms, 0, 900_000)?;
        put("linger.ms", self.linger_ms.to_string());
        check_range("batch_size", self.batch_size, 1, 2_147_483_647)?;
        put("batch.size", self.batch_size.to_string());
        check_range("batch_num_messages", self.batch_num_messages, 1, 1_000_000)?;
        put("batch.num.messages", self.batch_num_messages.to_string());
        check_range(
            "message_timeout_ms",
            self.message_timeout_ms,
            1,
            2_147_483_647,
        )?;
        // librdkafka refuses an explicit linger.ms that is not below message.timeout.ms.
        if self.message_timeout_ms <= self.linger_ms {
            return Err(fatal(format!(
                "message_timeout_ms ({}) must be greater than linger_ms ({})",
                self.message_timeout_ms, self.linger_ms
            )));
        }
        put("message.timeout.ms", self.message_timeout_ms.to_string());
        check_range("request_timeout_ms", self.request_timeout_ms, 1, 900_000)?;
        put("request.timeout.ms", self.request_timeout_ms.to_string());
        check_range(
            "message_max_bytes",
            self.message_max_bytes,
            1000,
            1_000_000_000,
        )?;
        put("message.max.bytes", self.message_max_bytes.to_string());
        check_range(
            "queue_max_messages",
            self.queue_max_messages,
            1,
            2_147_483_647,
        )?;
        put(
            "queue.buffering.max.messages",
            self.queue_max_messages.to_string(),
        );
        check_range("queue_max_kbytes", self.queue_max_kbytes, 1, 2_147_483_647)?;
        // librdkafka reports QUEUE_FULL for a record larger than the whole local queue, even on an
        // empty queue, so such a record could never be enqueued.
        if u128::from(self.queue_max_kbytes) * 1024 < u128::from(self.message_max_bytes) {
            return Err(fatal(format!(
                "queue_max_kbytes ({} KiB) must hold at least one message of message_max_bytes \
                 ({} bytes)",
                self.queue_max_kbytes, self.message_max_bytes
            )));
        }
        put(
            "queue.buffering.max.kbytes",
            self.queue_max_kbytes.to_string(),
        );
        put("partitioner", self.partitioner.as_str().into());

        let sec = &self.security;
        let protocol = match (sec.protocol, &sec.sasl, &sec.tls) {
            (Some(pr), sasl, tls) => {
                if sasl.is_some() && !pr.uses_sasl() {
                    return Err(fatal(format!(
                        "security.sasl contradicts security.protocol {}",
                        pr.as_str()
                    )));
                }
                if tls.is_some() && !pr.uses_tls() {
                    return Err(fatal(format!(
                        "security.tls contradicts security.protocol {}",
                        pr.as_str()
                    )));
                }
                if sasl.is_none() && pr.uses_sasl() {
                    return Err(fatal(format!(
                        "security.protocol {} requires security.sasl",
                        pr.as_str()
                    )));
                }
                pr
            }
            (None, Some(_), _) => SecurityProtocol::SaslSsl,
            (None, None, Some(_)) => SecurityProtocol::Ssl,
            (None, None, None) => SecurityProtocol::Plaintext,
        };
        put("security.protocol", protocol.as_str().into());

        if let Some(sasl) = &sec.sasl {
            if sasl.username.is_empty() {
                return Err(fatal("security.sasl.username must not be empty"));
            }
            put("sasl.mechanism", sasl.mechanism.as_str().into());
            put("sasl.username", sasl.username.clone());
            put("sasl.password", sasl.password.clone());
        }

        if protocol.uses_tls() {
            let tls = sec.tls.as_ref();
            let ca = tls.and_then(|t| t.ca_file.clone());
            put("ssl.ca.location", ca.unwrap_or_else(|| "probe".into()));
            let verify = tls.is_none_or(|t| t.verify_hostname);
            put(
                "ssl.endpoint.identification.algorithm",
                if verify { "https" } else { "none" }.into(),
            );
            if let Some(t) = tls {
                match (&t.cert_file, &t.key_file) {
                    (Some(c), Some(k)) => {
                        put("ssl.certificate.location", c.clone());
                        put("ssl.key.location", k.clone());
                    }
                    (Some(_), None) => {
                        return Err(fatal(
                            "security.tls.cert_file requires security.tls.key_file",
                        ));
                    }
                    (None, Some(_)) => {
                        return Err(fatal(
                            "security.tls.key_file requires security.tls.cert_file",
                        ));
                    }
                    (None, None) => {}
                }
                if let Some(kp) = &t.key_password {
                    put("ssl.key.password", kp.clone());
                }
            }
        }

        // Keys are canonicalised so an alias or `topic.` form cannot override what walle set; the
        // map applies in key order, so `topic.x` would otherwise win over walle's `x`.
        let set_by_walle: Vec<String> = p.keys().map(|k| canonical(k).to_owned()).collect();
        for (k, v) in &self.properties {
            if let Some(field) = self.owned_by(k, &set_by_walle) {
                let hint = if field.is_empty() {
                    "it cannot be overridden".to_owned()
                } else {
                    format!("use the typed field {field}")
                };
                return Err(fatal(format!("property {k:?} is set by walle; {hint}")));
            }
            p.insert(k.clone(), v.clone());
        }
        Ok(p)
    }

    /// The typed field that owns property `k` (empty when none), if walle owns it or set it
    /// (`set_by_walle` holds the canonical names of the keys walle put into the map).
    fn owned_by(&self, k: &str, set_by_walle: &[String]) -> Option<&'static str> {
        let stripped = k.strip_prefix("topic.").unwrap_or(k);
        let canon = canonical(k);
        let walle_set = set_by_walle.iter().any(|w| w == canon);
        let owned = |name: &str| OWNED.iter().find(|(o, _)| *o == name).map(|(_, f)| *f);
        if let Some(f) = owned(stripped).or_else(|| owned(canon)) {
            return Some(f);
        }
        if canon.starts_with("sasl.") {
            return Some("security.sasl");
        }
        if canon.starts_with("ssl.") && (self.security.tls.is_some() || walle_set) {
            return Some("security.tls");
        }
        if walle_set {
            return Some("");
        }
        None
    }
}

fn fatal(message: impl Into<String>) -> SinkError {
    SinkError::fatal(message)
}

fn check_range(
    field: &str,
    v: impl Into<i128>,
    lo: impl Into<i128>,
    hi: impl Into<i128>,
) -> Result<(), SinkError> {
    let (v, lo, hi) = (v.into(), lo.into(), hi.into());
    if (lo..=hi).contains(&v) {
        Ok(())
    } else {
        Err(fatal(format!(
            "{field} must be between {lo} and {hi}, got {v}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use walle_core::sink::ErrorClass;

    fn props(v: Value) -> BTreeMap<String, String> {
        KafkaConfig::from_value(v)
            .unwrap()
            .client_properties()
            .unwrap()
    }

    fn fatal(v: Value) -> String {
        let err = match KafkaConfig::from_value(v) {
            Err(e) => e,
            Ok(c) => c.client_properties().unwrap_err(),
        };
        assert_eq!(err.class, ErrorClass::Fatal);
        err.message
    }

    fn base() -> Value {
        json!({"brokers": "k:9092", "topic": "t"})
    }

    fn with(extra: Value) -> Value {
        let mut v = base();
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        v
    }

    fn eq(p: &BTreeMap<String, String>, k: &str, v: &str) {
        assert_eq!(p.get(k).map(String::as_str), Some(v), "property {k}");
    }

    #[test]
    fn minimal_config_defaults() {
        let p = props(base());
        eq(&p, "bootstrap.servers", "k:9092");
        eq(&p, "client.id", "walle");
        eq(&p, "acks", "all");
        eq(&p, "enable.idempotence", "true");
        eq(&p, "compression.codec", "lz4");
        eq(&p, "linger.ms", "5");
        eq(&p, "message.timeout.ms", "30000");
        eq(&p, "partitioner", "murmur2_random");
        eq(&p, "max.in.flight.requests.per.connection", "5");
        eq(&p, "security.protocol", "plaintext");
    }

    #[test]
    fn brokers_list_joins() {
        let p = props(json!({"brokers": ["a:1", "b:2"], "topic": "t"}));
        eq(&p, "bootstrap.servers", "a:1,b:2");
        assert!(fatal(json!({"brokers": "", "topic": "t"})).contains("brokers"));
        assert!(fatal(json!({"brokers": [], "topic": "t"})).contains("brokers"));
    }

    #[test]
    fn acks_leader_disables_idempotence_and_pipelining() {
        let p = props(with(json!({"acks": "leader"})));
        eq(&p, "acks", "1");
        eq(&p, "enable.idempotence", "false");
        eq(&p, "max.in.flight.requests.per.connection", "1");
    }

    #[test]
    fn local_queue_must_hold_one_max_message() {
        let msg = fatal(with(
            json!({"queue_max_kbytes": 1, "message_max_bytes": 2000}),
        ));
        assert!(
            msg.contains("queue_max_kbytes") && msg.contains("message_max_bytes"),
            "{msg}"
        );
        // Exactly one message fits.
        props(with(
            json!({"queue_max_kbytes": 1, "message_max_bytes": 1024}),
        ));
    }

    #[test]
    fn max_in_flight_over_5_with_acks_all_rejected() {
        assert!(fatal(with(json!({"max_in_flight": 6}))).contains("max_in_flight"));
    }

    #[test]
    fn compression_level_ranges() {
        props(with(
            json!({"compression": "zstd", "compression_level": 22}),
        ));
        assert!(
            fatal(with(
                json!({"compression": "zstd", "compression_level": 23})
            ))
            .contains("compression_level")
        );
        assert!(
            fatal(with(
                json!({"compression": "snappy", "compression_level": 1})
            ))
            .contains("compression_level")
        );
        assert!(
            fatal(with(json!({"compression": "none", "compression_level": 1})))
                .contains("compression_level")
        );
    }

    #[test]
    fn sasl_scram_implies_sasl_ssl() {
        let p = props(with(json!({"security": {"sasl": {
            "mechanism": "scram_sha_512", "username": "u", "password": "p"}}})));
        eq(&p, "security.protocol", "sasl_ssl");
        eq(&p, "sasl.mechanism", "SCRAM-SHA-512");
        eq(&p, "sasl.username", "u");
        eq(&p, "sasl.password", "p");
        eq(&p, "ssl.ca.location", "probe");
        eq(&p, "ssl.endpoint.identification.algorithm", "https");
    }

    #[test]
    fn sasl_plain_over_plaintext_explicit() {
        let p = props(with(
            json!({"security": {"protocol": "sasl_plaintext", "sasl": {
            "mechanism": "plain", "username": "u", "password": "p"}}}),
        ));
        eq(&p, "security.protocol", "sasl_plaintext");
        eq(&p, "sasl.mechanism", "PLAIN");
        assert!(!p.keys().any(|k| k.starts_with("ssl.")));
    }

    #[test]
    fn tls_files_and_verify_off() {
        let p = props(with(json!({"security": {"tls": {
            "ca_file": "/ca", "cert_file": "/cert", "key_file": "/key",
            "key_password": "kp", "verify_hostname": false}}})));
        eq(&p, "security.protocol", "ssl");
        eq(&p, "ssl.ca.location", "/ca");
        eq(&p, "ssl.certificate.location", "/cert");
        eq(&p, "ssl.key.location", "/key");
        eq(&p, "ssl.key.password", "kp");
        eq(&p, "ssl.endpoint.identification.algorithm", "none");
        let m = fatal(with(json!({"security": {"tls": {"cert_file": "/cert"}}})));
        assert!(m.contains("key_file"), "{m}");
        let m = fatal(with(json!({"security": {"tls": {"key_file": "/key"}}})));
        assert!(m.contains("cert_file"), "{m}");
    }

    #[test]
    fn contradictory_protocol_rejected() {
        let sasl = json!({"mechanism": "plain", "username": "u", "password": "p"});
        let m = fatal(with(
            json!({"security": {"protocol": "plaintext", "sasl": sasl}}),
        ));
        assert!(m.contains("security.sasl"), "{m}");
        let m = fatal(with(
            json!({"security": {"protocol": "sasl_plaintext", "tls": {}}}),
        ));
        assert!(m.contains("security.tls"), "{m}");
    }

    #[test]
    fn walle_owned_properties_are_rejected() {
        for k in [
            "enable.idempotence",
            "acks",
            "request.required.acks",
            "transactional.id",
            "bootstrap.servers",
            "compression.type",
            "sasl.password",
            "linger.ms",
            "metadata.broker.list",
            "delivery.timeout.ms",
            "queue.buffering.max.ms",
            "max.in.flight",
            "sasl.mechanisms",
            "topic.partitioner",
            "topic.acks",
            "topic.request.required.acks",
            "topic.message.timeout.ms",
            "topic.compression.level",
            "queuing.strategy",
            "topic.queuing.strategy",
        ] {
            let m = fatal(with(json!({"properties": {k: "x"}})));
            assert!(
                m.contains(&format!("property \"{k}\" is set by walle")),
                "{m}"
            );
        }
    }

    #[test]
    fn walle_set_tls_properties_are_rejected_without_tls_block() {
        // protocol ssl with no tls block: walle still sets the CA and hostname verification.
        for k in [
            "ssl.endpoint.identification.algorithm",
            "topic.ssl.endpoint.identification.algorithm",
            "ssl.ca.location",
        ] {
            let m = fatal(with(json!({
                "security": {"protocol": "ssl"}, "properties": {k: "none"}})));
            assert!(
                m.contains(&format!("property \"{k}\" is set by walle")),
                "{m}"
            );
        }
        // Without TLS walle sets no ssl.* key, so they stay free.
        let p = props(with(
            json!({"properties": {"ssl.endpoint.identification.algorithm": "none"}}),
        ));
        eq(&p, "ssl.endpoint.identification.algorithm", "none");
    }

    #[test]
    fn message_timeout_must_exceed_linger() {
        for (timeout, linger) in [(5, 5), (4, 5)] {
            let m = fatal(with(
                json!({"message_timeout_ms": timeout, "linger_ms": linger}),
            ));
            assert!(
                m.contains("message_timeout_ms") && m.contains("linger_ms"),
                "{m}"
            );
        }
        props(with(json!({"message_timeout_ms": 6, "linger_ms": 5})));
    }

    #[test]
    fn free_properties_pass_through() {
        let p = props(with(json!({"properties": {
            "socket.keepalive.enable": "true", "statistics.interval.ms": "0",
            "topic.metadata.refresh.interval.ms": "1000"}})));
        eq(&p, "socket.keepalive.enable", "true");
        eq(&p, "topic.metadata.refresh.interval.ms", "1000");
        eq(&p, "statistics.interval.ms", "0");
    }

    #[test]
    fn unknown_field_rejected() {
        assert!(fatal(with(json!({"lingr_ms": 5}))).contains("lingr_ms"));
    }

    fn txn_props(v: Value, pipeline: &str, partition: u32) -> BTreeMap<String, String> {
        KafkaConfig::from_value(v)
            .unwrap()
            .transactional_properties(pipeline, partition)
            .unwrap()
    }

    fn txn_fatal(v: Value) -> String {
        let err = match KafkaConfig::from_value(v) {
            Err(e) => e,
            Ok(c) => c.transactional_properties("p1", 0).unwrap_err(),
        };
        assert_eq!(err.class, ErrorClass::Fatal);
        err.message
    }

    #[test]
    fn transactions_defaults() {
        let p = txn_props(base(), "p1", 3);
        eq(&p, "transactional.id", "walle-p1-3");
        eq(&p, "transaction.timeout.ms", "60000");
        eq(&p, "enable.idempotence", "true");
        eq(&p, "acks", "all");
        let t = KafkaConfig::from_value(base()).unwrap().transactions();
        assert_eq!(t.group_prefix, "walle-");
        assert_eq!(t.offsets_topic, "walle-offsets");
        assert!(t.create_offsets_topic);
    }

    #[test]
    fn transactions_prefixes_apply() {
        let p = txn_props(
            with(json!({"transactions": {
                "transactional_id_prefix": "acme-", "group_prefix": "g-",
                "timeout_ms": 120000}})),
            "orders",
            7,
        );
        eq(&p, "transactional.id", "acme-orders-7");
        eq(&p, "transaction.timeout.ms", "120000");
        let c =
            KafkaConfig::from_value(with(json!({"transactions": {"group_prefix": "g-"}}))).unwrap();
        assert_eq!(c.transactions().group_prefix, "g-");
        assert_eq!(c.transactions().transactional_id_prefix, "walle-");
        for f in ["transactional_id_prefix", "group_prefix"] {
            let m = txn_fatal(with(json!({"transactions": {f: ""}})));
            assert!(m.contains(f), "{m}");
        }
    }

    #[test]
    fn acks_leader_rejected_for_exactly_once() {
        let m = txn_fatal(with(json!({"acks": "leader"})));
        assert_eq!(
            m,
            "acks leader cannot be used with delivery exactly_once (transactions need acks all)"
        );
    }

    #[test]
    fn message_timeout_over_transaction_timeout_rejected() {
        let m = txn_fatal(with(json!({
            "message_timeout_ms": 5000, "transactions": {"timeout_ms": 4000}})));
        assert_eq!(
            m,
            "message_timeout_ms (5000) must not exceed transactions.timeout_ms (4000) under \
             exactly_once"
        );
        txn_props(
            with(json!({"message_timeout_ms": 4000, "transactions": {"timeout_ms": 4000}})),
            "p",
            0,
        );
    }

    #[test]
    fn transaction_timeout_range_checked() {
        for t in [999, 900_001] {
            let m = txn_fatal(with(json!({"transactions": {"timeout_ms": t}})));
            assert!(m.contains("transactions.timeout_ms"), "{m}");
        }
        txn_props(
            with(json!({"message_timeout_ms": 1000, "linger_ms": 5,
                "transactions": {"timeout_ms": 1000}})),
            "p",
            0,
        );
        txn_props(
            with(json!({"transactions": {"timeout_ms": 900_000}})),
            "p",
            0,
        );
    }

    #[test]
    fn illegal_offsets_topic_rejected() {
        let m = txn_fatal(with(json!({"transactions": {"offsets_topic": "a b"}})));
        assert!(m.contains("offsets_topic"), "{m}");
    }

    #[test]
    fn transactional_properties_include_plain_validation() {
        let m = txn_fatal(with(json!({"properties": {"acks": "1"}})));
        assert!(m.contains("is set by walle"), "{m}");
        let m = txn_fatal(with(json!({"linger_ms": 0, "message_timeout_ms": 0})));
        assert!(m.contains("message_timeout_ms"), "{m}");
    }

    #[test]
    fn transaction_properties_are_owned() {
        for k in [
            "transaction.timeout.ms",
            "isolation.level",
            "transactional.id",
        ] {
            let m = fatal(with(json!({"properties": {k: "x"}})));
            assert!(
                m.contains(&format!("property \"{k}\" is set by walle")),
                "{m}"
            );
            let m = txn_fatal(with(json!({"properties": {k: "x"}})));
            assert!(
                m.contains(&format!("property \"{k}\" is set by walle")),
                "{m}"
            );
        }
    }

    #[test]
    fn unknown_transactions_field_rejected() {
        assert!(fatal(with(json!({"transactions": {"bogus": 1}}))).contains("bogus"));
    }

    #[test]
    fn secrets_not_in_debug() {
        let c = KafkaConfig::from_value(with(json!({"security": {
            "sasl": {"mechanism": "plain", "username": "u", "password": "s3cret-pw"},
            "tls": {"cert_file": "/c", "key_file": "/k", "key_password": "s3cret-kp"}}})))
        .unwrap();
        let d = format!("{c:?}");
        assert!(!d.contains("s3cret-pw") && !d.contains("s3cret-kp"), "{d}");
    }
}
