//! The status bodies of `/api/v1/sources` and `/api/v1/pipelines` (D14, D15, D16), and the
//! bodies of the `/auth` routes (outside the OpenAPI document).
//!
//! Built from the redacted catalog (`walle describe`'s offline output) and the system DB, so
//! none of them holds a secret: a connection URL has lost its password and a sink is its kind
//! and delivery only.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

/// Who manages a resource. Sources and pipelines come from the YAML config, so the API only
/// reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ManagedBy {
    Yaml,
}

/// One configured source and what its readers report.
#[derive(Debug, Serialize, ToSchema)]
pub struct SourceStatus {
    pub id: String,
    pub managed_by: ManagedBy,
    pub publication: String,
    /// The replication slot's name.
    pub slot: String,
    /// The connection URL without its password.
    pub connection: String,
    pub initial_snapshot: bool,
    /// Every non-stale instance's reader of this source.
    pub readers: Vec<ComponentState>,
    /// The replication slot as the freshest non-stale reader last sampled it; `null` while no
    /// reader runs.
    #[schema(required = true)]
    pub slot_stats: Option<SlotStats>,
    pub rates: SourceRates,
}

/// A replication slot, as its reader sampled it (D15). The API never connects to a source.
#[derive(Debug, Serialize, ToSchema)]
pub struct SlotStats {
    /// The instance whose reader sampled it.
    #[schema(value_type = String, format = "uuid")]
    pub instance: Uuid,
    /// WAL bytes behind the current position; `null` when the last sample failed or the slot
    /// does not exist yet.
    #[schema(required = true)]
    pub lag_bytes: Option<u64>,
    /// `reserved`, `extended`, `unreserved` or `lost`.
    #[schema(required = true)]
    pub wal_status: Option<String>,
    /// A walsender holds the slot.
    pub active: bool,
}

/// Per-second rates over the last 60 s, summed across non-stale instances; `null` until every
/// instance has two heartbeats in that window.
#[derive(Debug, Serialize, ToSchema)]
pub struct SourceRates {
    /// Changes read from the source.
    #[schema(required = true)]
    pub changes_per_sec: Option<f64>,
}

/// One configured pipeline and its state.
#[derive(Debug, Serialize, ToSchema)]
pub struct PipelineStatus {
    pub id: String,
    pub managed_by: ManagedBy,
    /// The source id.
    pub source: String,
    pub sink: SinkView,
    pub tables: TablesView,
    /// The ops that pass.
    pub ops: Vec<String>,
    #[schema(required = true)]
    pub filter: Option<String>,
    /// The route rules, by target.
    pub route: BTreeMap<String, String>,
    /// One human line per column rule.
    pub columns: Vec<String>,
    /// The failure policy, in one line.
    pub on_failure: String,
    pub state: PipelineState,
    /// Every non-stale instance's worker of this pipeline.
    pub workers: Vec<ComponentState>,
    pub lag: LogLag,
    pub parked: ParkedSummary,
    pub rates: PipelineRates,
    pub paused: PauseView,
}

/// A pipeline's sink (D16): its kind and delivery, never its config.
#[derive(Debug, Serialize, ToSchema)]
pub struct SinkView {
    pub kind: String,
    /// `at_most_once`, `at_least_once` or `exactly_once`.
    pub delivery: String,
}

/// The tables a pipeline selects.
#[derive(Debug, Serialize, ToSchema)]
pub struct TablesView {
    /// `schema.table` patterns; `null` selects every published table.
    #[schema(required = true)]
    pub include: Option<Vec<String>>,
    pub exclude: Vec<String>,
}

/// What a pipeline is doing, from its workers' readiness and pause state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PipelineState {
    /// Every worker is ready.
    Running,
    /// Paused by an operator, and every worker reports it paused. Until every worker has
    /// observed a requested pause, the state stays `running` or `degraded`.
    Paused,
    /// A worker is not ready.
    Degraded,
    /// No non-stale instance runs a worker.
    Stopped,
}

/// One reader or worker in one instance.
#[derive(Debug, Serialize, ToSchema)]
pub struct ComponentState {
    #[schema(value_type = String, format = "uuid")]
    pub instance: Uuid,
    pub hostname: String,
    pub ready: bool,
}

/// Changes in the log the pipeline has not committed yet (D15), cached for 2 s.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct LogLag {
    /// The sum over partitions of `end - committed`.
    pub changes: u64,
    pub partitions: Vec<PartitionLag>,
}

/// One log partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct PartitionLag {
    pub partition: u32,
    /// The next offset to be written.
    pub end: u64,
    /// The next offset the pipeline will process; 0 before its first commit.
    pub committed: u64,
}

/// The pipeline's parked changes, by status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct ParkedSummary {
    /// Waiting for a redelivery.
    pub retrying: Usage,
    /// In the dead-letter queue.
    pub dead: Usage,
}

/// A count of parked changes and their size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
pub struct Usage {
    pub messages: u64,
    /// The changes encoded as JSON.
    pub bytes: u64,
}

/// Per-second rates over the last 60 s, summed across non-stale instances; `null` until every
/// instance has two heartbeats in that window.
#[derive(Debug, Serialize, ToSchema)]
pub struct PipelineRates {
    /// Changes the sink took.
    #[schema(required = true)]
    pub delivered_per_sec: Option<f64>,
    /// Failed delivery attempts.
    #[schema(required = true)]
    pub failed_per_sec: Option<f64>,
    /// Changes the transform dropped.
    #[schema(required = true)]
    pub filtered_per_sec: Option<f64>,
    /// Changes parked for a retry or as dead.
    #[schema(required = true)]
    pub parked_per_sec: Option<f64>,
}

/// The text of the warning a paused pipeline carries (D19).
pub const PAUSE_GROWTH_WARNING: &str = "the log has no size limit: while paused it grows in the \
     system DB by the source's change rate, and the backlog is delivered on resume";

/// Whether the pipeline is paused: what was asked, and what each worker observes (D19).
///
/// A pause stops the pipeline's workers only: its reader keeps streaming into the log, so the
/// replication slot keeps advancing and the source is unaffected. The log has no size limit and
/// `on_failure.limits` bounds parked changes only, which a paused worker never creates, so what
/// a long pause costs is log growth in the system DB and a backlog to deliver on resume.
#[derive(Debug, Serialize, ToSchema)]
pub struct PauseView {
    /// An operator asked for a pause.
    pub requested: bool,
    /// Why, as the operator gave it; `null` when none was given or the pipeline is not paused.
    #[schema(required = true)]
    pub reason: Option<String>,
    /// Who last paused or resumed it; `null` if nobody ever did.
    #[schema(required = true)]
    pub changed_by: Option<String>,
    /// When (RFC 3339, UTC); `null` if nobody ever did.
    #[schema(required = true)]
    pub changed_at: Option<String>,
    /// Every non-stale instance whose worker reports a pause state for this pipeline.
    pub observed: Vec<ObservedPause>,
    /// What is waiting to be delivered, and how fast it grows.
    pub backlog: Backlog,
    /// While paused: that the log grows without a limit until the resume.
    pub warnings: Vec<String>,
}

/// A pipeline's undelivered changes and the rate new ones arrive.
#[derive(Debug, Serialize, ToSchema)]
pub struct Backlog {
    /// The pipeline's log lag: changes in the log it has not committed yet.
    pub changes: u64,
    /// The pipeline source's change rate (`rates.changes_per_sec` of the source), which is how
    /// fast the backlog grows while paused; `null` while unknown.
    #[schema(required = true)]
    pub ingest_per_sec: Option<f64>,
}

/// The pause state one instance's worker observes.
#[derive(Debug, Serialize, ToSchema)]
pub struct ObservedPause {
    #[schema(value_type = String, format = "uuid")]
    pub instance: Uuid,
    pub hostname: String,
    pub paused: bool,
}

/// `GET /auth/options`: how a browser can sign in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuthOptions {
    /// `api.auth.methods`, in order: `none`, `tokens`, `proxy` or `oidc`.
    pub methods: Vec<&'static str>,
    /// The OIDC button, when `oidc` is configured.
    pub oidc: Option<OidcOptions>,
    /// Whether `POST /auth/token` takes a token: `tokens` is on, `api.session` is set and
    /// `api.ui.token_sign_in` is true.
    pub token_sign_in: bool,
    /// Why there is no token sign-in although the `tokens` method is on: `no_session` without
    /// an `api.session` section, `disabled` when `api.ui.token_sign_in` is false; else `null`.
    pub token_sign_in_unavailable: Option<&'static str>,
    /// `api.ui.proxy_logout_url`.
    pub proxy_logout_url: Option<String>,
}

/// The OIDC part of [`AuthOptions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OidcOptions {
    pub display_name: String,
}

/// `POST /auth/token`: the static token to exchange for a session (D8).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenSignIn {
    pub token: String,
}

impl std::fmt::Debug for TokenSignIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TokenSignIn(..)")
    }
}

/// `POST /auth/logout`: where the browser goes next (D15).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Logout {
    pub redirect: String,
}
