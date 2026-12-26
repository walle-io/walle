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
use walle_core::replay::{ReplayState, WaitReason};
use walle_core::retention::{BacklogDiscard, BacklogLimits};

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
    /// The reader leader (D11); `null` in `single` mode and while nobody holds the lease.
    #[schema(required = true)]
    pub leader: Option<LeaderView>,
    /// The members that can lead this source and do not; `null` in `single` mode.
    #[schema(required = true)]
    pub standbys: Option<Vec<StandbyView>>,
    pub rates: SourceRates,
    /// Why its readers' appends are held, while they are (D7): this source's own entry of its
    /// readers' block (decision N7), the pipelines reading it whose backlog is full under
    /// `discard: block`; `null` otherwise.
    #[schema(required = true)]
    pub blocked: Option<BlockedView>,
    /// How the reader leader throttles this source's backfill reads, as it last recorded it;
    /// `null` until a reader leader first recorded it.
    #[schema(required = true)]
    pub backfill_throttle: Option<BackfillThrottleView>,
}

/// How a source's backfill reads are throttled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BackfillThrottleState {
    /// Reads run at the source's `max_connections`.
    Running,
    /// Fewer reads run at once than `max_connections`.
    Throttled,
    /// No new read starts.
    Paused,
}

/// The throttle of one source's backfill reads (decision B3): the reader leader slows or pauses
/// them from the slot's lag, the source's load and walle's own backlog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct BackfillThrottleView {
    pub state: BackfillThrottleState,
    /// The signals that throttled or paused the reads, such as `slot_lag` or `log_blocked`;
    /// empty while running.
    pub reasons: Vec<String>,
    /// Chunk reads allowed at once now.
    pub limit: u32,
    /// The source's `backfill.max_connections`: the limit while running.
    pub max: u32,
    /// When the state last changed (RFC 3339, UTC).
    pub updated_at: String,
}

/// Why appends are held: the pipelines whose backlog is full, the limits reached and the
/// sources held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct BlockedView {
    /// Pipeline ids, sorted. Empty for a source no pipeline reads, held at the default
    /// `log.backlog` (decision N8).
    pub pipelines: Vec<String>,
    /// `max_messages`, `max_bytes` or `max_age`, sorted.
    pub reasons: Vec<String>,
    /// The ids of the sources whose appends are held, sorted.
    pub sources: Vec<String>,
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
    /// The sinks a replay can deliver to besides the pipeline's own (`replay.targets`), by
    /// name.
    pub replay_targets: Vec<ReplayTargetView>,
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
    /// Why the pipeline works degraded while its workers stay ready, over every worker, each
    /// reason once: a Python function stuck past its timeout, loaded unchecked (no schema yet)
    /// or failing its type check after a schema change (with ty's first diagnostic). Empty
    /// otherwise.
    pub degraded_reasons: Vec<String>,
    pub lag: LogLag,
    /// The pipeline's backlog in the log against its limits (D12).
    pub backlog: BacklogView,
    pub parked: ParkedSummary,
    pub rates: PipelineRates,
    pub paused: PauseView,
    /// Which instance holds each partition of the log (D11), by partition; `null` in `single`
    /// mode.
    #[schema(required = true)]
    pub assignment: Option<Vec<PartitionAssignment>>,
}

/// The holder of a source's reader lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct LeaderView {
    #[schema(value_type = String, format = "uuid")]
    pub instance: Uuid,
    /// `null` when the instance has no heartbeat row.
    #[schema(required = true)]
    pub hostname: Option<String>,
    /// When it acquired the lease (RFC 3339, UTC).
    pub since: String,
    pub epoch: u64,
    /// The error that halted its reader (it keeps the lease and restarts with backoff); `null`
    /// while it runs.
    #[schema(required = true)]
    pub halted: Option<String>,
}

/// A member that can lead a source and does not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct StandbyView {
    #[schema(value_type = String, format = "uuid")]
    pub instance: Uuid,
    #[schema(required = true)]
    pub hostname: Option<String>,
}

/// Who holds one partition of a pipeline's log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct PartitionAssignment {
    pub partition: u32,
    /// The holder; `null` when nobody holds it (released, expired or never taken).
    #[schema(value_type = Option<String>, format = "uuid", required = true)]
    pub instance: Option<Uuid>,
    #[schema(required = true)]
    pub hostname: Option<String>,
    /// The holder's lease epoch.
    #[schema(required = true)]
    pub epoch: Option<u64>,
    /// The error that halted the partition on its holder; `null` while it runs.
    #[schema(required = true)]
    pub halted: Option<String>,
}

/// `GET /api/v1/cluster` (D11).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct ClusterViewBody {
    /// `single` or `distributed`; `single` has no members or leases.
    pub mode: String,
    /// Every membership row, by scope then instance, expired ones not yet cleaned up included.
    pub members: Vec<ClusterMember>,
    /// Every lease row, by name.
    pub leases: Vec<ClusterLease>,
}

/// One instance's membership in one scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct ClusterMember {
    /// `readers` or `workers:<pipeline>`.
    pub scope: String,
    #[schema(value_type = String, format = "uuid")]
    pub instance: Uuid,
    /// `null` when the instance has no heartbeat row.
    #[schema(required = true)]
    pub hostname: Option<String>,
    /// `reader`, `worker`, `api`.
    pub roles: Vec<String>,
    /// RFC 3339, UTC.
    pub joined_at: String,
    /// Until the membership expires, on the store's clock; negative once expired.
    pub expires_in_ms: i64,
    /// The digest of the config it runs this scope with.
    pub digest: String,
}

/// One lease row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct ClusterLease {
    /// `reader:<source>`, `partition:<pipeline>:<n>` or `replay:<replay id>`.
    pub name: String,
    /// `reader`, `partition` or `replay`.
    pub kind: String,
    #[schema(required = true)]
    pub source: Option<String>,
    #[schema(required = true)]
    pub pipeline: Option<String>,
    #[schema(required = true)]
    pub partition: Option<u32>,
    /// `null` once released.
    #[schema(value_type = Option<String>, format = "uuid", required = true)]
    pub holder: Option<Uuid>,
    #[schema(required = true)]
    pub hostname: Option<String>,
    pub epoch: u64,
    /// RFC 3339, UTC.
    pub acquired_at: String,
    /// Until the lease expires, on the store's clock; zero or negative once expired (then
    /// nobody holds it, whatever `holder` says).
    pub expires_in_ms: i64,
}

/// A pipeline's sink (D16): its kind and delivery, never its config.
#[derive(Debug, Serialize, ToSchema)]
pub struct SinkView {
    pub kind: String,
    /// `at_most_once`, `at_least_once` or `exactly_once`.
    pub delivery: String,
}

/// A replay target of a pipeline: its name, kind and delivery, never its config.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayTargetView {
    pub name: String,
    pub kind: String,
    /// `at_most_once`, `at_least_once` or `exactly_once`.
    pub delivery: String,
    /// The fields of the pipeline's `route` that decide where its changes go, instead of the
    /// target's own address. Empty when they go where the target's config says.
    pub routed_by: Vec<String>,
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
    /// A worker is not ready, or works degraded (`degraded_reasons`).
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
    /// Why it works degraded while it stays ready; empty when it does not.
    pub degraded: Vec<String>,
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

/// A pipeline's backlog in the log (what it has not consumed and the log still holds), against
/// its limits.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct BacklogView {
    /// Entries from its position to the end, over the partitions.
    pub changes: u64,
    /// The payload bytes of the batches holding them.
    pub bytes: u64,
    /// The age of the oldest, by the system DB's clock; `null` when the backlog is empty.
    #[schema(required = true)]
    pub oldest_age_secs: Option<f64>,
    pub limits: LimitsView,
    pub state: BacklogState,
    /// Entries this pipeline has skipped under `discard: old`, all time.
    pub discarded: u64,
    /// The part of `changes` written before the upgrade to log namespaces (the shared range),
    /// which drains as the pipeline reads it and never holds its source (decision N7); 0 once
    /// drained.
    pub shared_changes: u64,
}

/// A pipeline's effective backlog limits; `null` is no limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct LimitsView {
    #[schema(required = true)]
    pub max_messages: Option<u64>,
    #[schema(required = true)]
    pub max_bytes: Option<u64>,
    #[schema(required = true)]
    pub max_age_secs: Option<u64>,
    /// `block` or `old`.
    pub discard: String,
}

/// Where a backlog stands against its limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BacklogState {
    /// Under every limit.
    Ok,
    /// At a limit under `discard: block`: its source stops reading.
    Blocking,
    /// At a limit under `discard: old`: the oldest changes are being discarded.
    Discarding,
}

/// `GET /api/v1/log`: the internal log as a whole (D12).
#[derive(Debug, Serialize, ToSchema)]
pub struct LogStatus {
    /// Every namespace's partitions, in namespace order (as in `namespaces`).
    pub partitions: Vec<PartitionUsageView>,
    /// Each namespace of the log (decision N12): the shared range written before namespaces
    /// (`shared`), then one per source, in creation order.
    pub namespaces: Vec<NamespaceView>,
    /// Payload bytes of the retained batches, over the partitions.
    pub bytes: u64,
    /// Retained entries, over the partitions.
    pub entries: u64,
    /// The age of the oldest retained batch; `null` when nothing is retained.
    #[schema(required = true)]
    pub oldest_age_secs: Option<f64>,
    /// What `walle.log_batches` takes in the system DB, indexes and TOAST included.
    pub physical_bytes: u64,
    /// Why readers' appends are held anywhere, while they are: every source's block merged.
    #[schema(required = true)]
    pub blocked: Option<BlockedView>,
    /// Consumer groups whose pipeline no running instance has.
    pub orphans: Vec<OrphanView>,
    /// Every consumer group in the log with its backlog, by group id, whether or not its
    /// pipeline is configured anywhere. A replay's group has `replay` set.
    pub groups: Vec<GroupBacklogView>,
    pub retention: RetentionView,
}

/// One consumer group's backlog over every partition.
#[derive(Debug, Serialize, ToSchema)]
pub struct GroupBacklogView {
    pub group: String,
    /// Entries past the group's position (`max(committed, floor)`), over the partitions.
    pub entries: u64,
    /// Payload bytes of those entries' batches.
    pub bytes: u64,
    /// The age of the oldest of those batches; `null` when the group is caught up.
    #[schema(required = true)]
    pub oldest_age_secs: Option<f64>,
    /// Whether a running instance's config has this pipeline (for `walle log status`, the
    /// local config counts too). An unconfigured group holds retention until it is forgotten
    /// (after `log.orphan_grace`, or by `walle log forget-group`), and never blocks a reader.
    /// For a replay's group: whether one has the pipeline it replays.
    pub configured: bool,
    /// Set when this is not a pipeline's group but a replay's: it holds the log until the replay
    /// ends, has no backlog limits, never blocks a reader and is never orphaned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay: Option<ReplayGroupView>,
}

/// The replay a consumer group belongs to, and what it alone holds in the log: changes every
/// pipeline is past and that are older than `log.retention.keep`. Above
/// `log.replay.max_backlog` the replay fails.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayGroupView {
    /// The replay's id.
    pub id: String,
    /// The pipeline it replays to.
    pub pipeline: String,
    /// Entries only it holds; those that other replays hold too count. Entries that are just
    /// turning `log.retention.keep` old may be counted slightly early or late when they were not
    /// appended in time order.
    pub held_entries: u64,
    /// Payload bytes of those entries.
    pub held_bytes: u64,
}

/// One namespace of the log: the source's own partitions, or the shared range.
#[derive(Debug, Serialize, ToSchema)]
pub struct NamespaceView {
    /// The source id, or `shared` for the range written before namespaces.
    pub id: String,
    pub partitions: Vec<PartitionUsageView>,
    /// Payload bytes of its retained batches.
    pub size: u64,
    /// Its retained entries.
    pub entries: u64,
    /// The age in seconds of its oldest retained batch; `null` when it retains nothing.
    #[schema(required = true)]
    pub oldest: Option<f64>,
    /// Why its source's appends are held, while they are; always `null` for `shared`.
    #[schema(required = true)]
    pub blocked: Option<BlockedView>,
    /// Set while no consumer group reads it (decision N8): a source with no pipeline, or whose
    /// pipeline has not joined yet. It is held to the default `log.backlog`, measured from its
    /// log start: under `discard: old` it is trimmed from the front to the limit, under
    /// `discard: block` its reader waits at the limit. `null` while a group reads it, and
    /// for `shared`.
    #[schema(required = true)]
    pub unconsumed: Option<UnconsumedView>,
}

/// A namespace no consumer group reads, against the default `log.backlog`.
#[derive(Debug, Serialize, ToSchema)]
pub struct UnconsumedView {
    /// `log.backlog`.
    pub limits: LimitsView,
    /// `blocking` (its reader waits) or `discarding` (it is trimmed) at a limit.
    pub state: BacklogState,
}

/// One log partition.
#[derive(Debug, Serialize, ToSchema)]
pub struct PartitionUsageView {
    /// Its namespace: the source id, or `shared`.
    pub namespace: String,
    /// Its index in the namespace, `0..log.partitions`: the partition its pipelines report.
    pub partition: u32,
    /// Its number in the system DB's tables, distinct across namespaces.
    pub physical: u32,
    /// The first retained offset.
    pub start: u64,
    /// The next offset to be written.
    pub end: u64,
    pub entries: u64,
    pub bytes: u64,
    #[schema(required = true)]
    pub oldest_age_secs: Option<f64>,
}

/// A consumer group whose pipeline is not configured on any running instance (D4).
#[derive(Debug, Serialize, ToSchema)]
pub struct OrphanView {
    pub group: String,
    /// When it was first seen orphaned (RFC 3339, UTC).
    pub first_seen: String,
    /// When it is forgotten (RFC 3339, UTC); `null` when `log.orphan_grace` is `null`.
    #[schema(required = true)]
    pub forget_at: Option<String>,
    /// Entries it still holds in the log.
    pub entries: u64,
    pub bytes: u64,
}

/// `log.retention`.
#[derive(Debug, Serialize, ToSchema)]
pub struct RetentionView {
    pub keep_secs: u64,
    pub interval_secs: u64,
}

/// One range of entries a pipeline gave up (D10).
#[derive(Debug, Serialize, ToSchema)]
pub struct DiscardView {
    /// Pass the last one as `after` for the next page.
    pub seq: i64,
    pub partition: u32,
    /// The first discarded offset.
    pub from: u64,
    /// One past the last discarded offset.
    pub to: u64,
    pub entries: u64,
    /// `floor_raised` (the janitor) or `skipped` (the worker).
    pub kind: String,
    /// The limit reached: `max_messages`, `max_bytes` or `max_age`.
    pub reason: String,
    /// When it was recorded (RFC 3339, UTC).
    pub at: String,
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

/// The warning a paused pipeline carries (D19, D12), from its effective `limits`: what the
/// growing backlog does when it reaches them.
pub fn pause_growth_warning(limits: &BacklogLimits) -> String {
    let mut reached = Vec::new();
    if let Some(bytes) = limits.max_bytes {
        reached.push(format!("{} (backlog.max_bytes)", format_bytes(bytes)));
    }
    if let Some(messages) = limits.max_messages {
        reached.push(format!("{messages} messages (backlog.max_messages)"));
    }
    if let Some(age) = limits.max_age {
        reached.push(format!(
            "{} (backlog.max_age)",
            humantime::format_duration(age)
        ));
    }
    let head = "while paused the backlog grows by the source's change rate";
    if reached.is_empty() {
        return format!(
            "{head}; it has no limit (backlog.max_messages, backlog.max_bytes and \
             backlog.max_age are all null), so the log keeps growing in the system DB"
        );
    }
    let reached = reached.join(" or ");
    match limits.discard {
        BacklogDiscard::Block => format!(
            "{head}; at {reached} its source stops reading and the WAL is retained on it (discard: block)"
        ),
        BacklogDiscard::Old => format!(
            "{head}; past {reached} the oldest changes are discarded and recorded (discard: old)"
        ),
    }
}

/// `bytes` in binary units: whole units without decimals (`10 GiB`), else one decimal.
fn format_bytes(bytes: u64) -> String {
    const UNITS: [(&str, u64); 4] = [
        ("TiB", 1 << 40),
        ("GiB", 1 << 30),
        ("MiB", 1 << 20),
        ("KiB", 1 << 10),
    ];
    for (name, unit) in UNITS {
        if bytes >= unit {
            return match bytes % unit {
                0 => format!("{} {name}", bytes / unit),
                _ => format!("{:.1} {name}", bytes as f64 / unit as f64),
            };
        }
    }
    format!("{bytes} B")
}

/// Whether the pipeline is paused: what was asked, and what each worker observes (D19).
///
/// A pause stops the pipeline's workers only: its reader keeps streaming into the log, so the
/// replication slot keeps advancing until the pipeline's backlog reaches its limits
/// (`backlog.*`, D6): then `discard: block` stops its source, and `discard: old` discards the
/// oldest changes (`warnings` says which and at what size).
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
    /// While paused: what the backlog reaching its limits does ([`pause_growth_warning`]).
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

/// Where a replay is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = ReplayState)]
pub enum ReplayStateDto {
    /// Waiting for a runner.
    Pending,
    /// A runner is delivering it.
    Running,
    /// Every selected change was delivered, filtered or skipped.
    Completed,
    /// Stopped by an operator; changes already delivered stay delivered.
    Cancelled,
    /// Stopped by an error, in `error`.
    Failed,
}

impl From<ReplayState> for ReplayStateDto {
    fn from(state: ReplayState) -> Self {
        match state {
            ReplayState::Pending => Self::Pending,
            ReplayState::Running => Self::Running,
            ReplayState::Completed => Self::Completed,
            ReplayState::Cancelled => Self::Cancelled,
            ReplayState::Failed => Self::Failed,
        }
    }
}

/// How a replay's ranges were chosen.
#[derive(Debug, Serialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReplaySelectionView {
    /// By append time, `since` inclusive and `until` exclusive (RFC 3339, UTC).
    Time { since: String, until: String },
    /// By the offset ranges given.
    Offsets,
}

/// One partition's range of a replay, `[from, to)`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayRangeView {
    pub partition: u32,
    pub from: u64,
    pub to: u64,
    /// The next offset to deliver; `null` when none was recorded.
    #[schema(required = true)]
    pub cursor: Option<u64>,
}

/// Changes of one partition, all in `[from, to)`, that a replay may not have delivered although it
/// is past them.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayUndeliveredView {
    pub partition: u32,
    pub from: u64,
    pub to: u64,
    /// How many of the changes in the range.
    pub changes: u64,
}

/// What a replay that does not move waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = ReplayWaitReason)]
pub enum ReplayWaitReasonDto {
    /// Its pipeline is paused.
    Paused,
    /// The sink fails, or does not answer.
    Sink,
    /// An enrichment lookup fails, or does not answer.
    Lookup,
    /// A Python call does not finish.
    Python,
    /// The log cannot be read or written.
    Log,
    /// Something that is needed to prepare its run is away.
    Setup,
    /// As many replays of its pipeline run as may at once (`log.replay.max_running`).
    MaxRunning,
    /// No live instance can run it.
    NoInstance,
}

impl From<WaitReason> for ReplayWaitReasonDto {
    fn from(reason: WaitReason) -> Self {
        match reason {
            WaitReason::Paused => Self::Paused,
            WaitReason::Sink => Self::Sink,
            WaitReason::Lookup => Self::Lookup,
            WaitReason::Python => Self::Python,
            WaitReason::Log => Self::Log,
            WaitReason::Setup => Self::Setup,
            WaitReason::MaxRunning => Self::MaxRunning,
            WaitReason::NoInstance => Self::NoInstance,
        }
    }
}

/// Why an open replay does not move.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayWaitingView {
    pub reason: ReplayWaitReasonDto,
    /// The reason in full. It never quotes an error's own message, which can hold row data and is
    /// in walle's log.
    pub message: String,
    /// Since when, as far as is known (RFC 3339, UTC).
    pub since: String,
    /// How often in a row it was tried in vain; `null` when nothing was tried again.
    #[schema(required = true)]
    pub attempts: Option<u32>,
}

/// Why a replay failed.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayErrorView {
    /// What went wrong. Why a change failed is said in walle's own words: what a sink, a transform
    /// or a function said of it can hold row values, and is only in walle's log. A run that cannot
    /// start can quote the error of a function's import or of the sink's setup; that run has read
    /// no change.
    pub message: String,
    /// Where the refused change is; absent when the failure was not one change's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
}

/// One replay of the log.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayView {
    /// `rp-<n>-<random>`.
    pub id: String,
    pub pipeline: String,
    /// The source whose log it reads.
    pub source: String,
    /// The replay target; `null` for the pipeline's own sink.
    #[schema(required = true)]
    pub target: Option<String>,
    /// The delivery guarantee of that sink as this instance is configured; `null` when its
    /// config no longer has the pipeline or the target.
    #[schema(required = true)]
    pub delivery: Option<String>,
    /// The fields of the pipeline's `route` that decide where the changes go, instead of the named
    /// target's own address: they may go to the same place as live ones. Empty when they go where
    /// the target's config says, and without a target.
    pub routed_by: Vec<String>,
    pub state: ReplayStateDto,
    pub selection: ReplaySelectionView,
    pub ranges: Vec<ReplayRangeView>,
    /// The selected tables, as `schema.table`; empty for every table.
    pub tables: Vec<String>,
    /// The selected keys, an array of key objects: row data, so only with `data:read`. A string
    /// that says so when the stored keys do not decode.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = serde_json::Value)]
    pub keys: Option<serde_json::Value>,
    /// How many keys are selected (0: every key); `null` when the stored keys do not decode.
    #[schema(required = true)]
    pub key_count: Option<u64>,
    /// Changes per second; `null` for no limit.
    #[schema(required = true)]
    pub rate: Option<u32>,
    /// Changes the target took and walle committed. After a cancel or a failure, up to one batch per
    /// partition past the cursor may have arrived besides.
    pub delivered: u64,
    /// Changes the selection or the pipeline's current config left out.
    pub filtered: u64,
    /// Changes dropped by a transform failure under `on_transform_error: skip`.
    pub skipped: u64,
    /// Whether the three counts are all there will be. False while it is open; and after a cancel
    /// or a failure until its last run has told what it counted, usually about a second. If that
    /// run's process died, it stays false: at least that many.
    pub counts_final: bool,
    /// Changes an `at_most_once` replay is past and that may not have reached the target, because
    /// it commits a change before it sends it. Always 0 under the other guarantees.
    pub undelivered: u64,
    /// Where they are. The ranges can hold changes that did arrive.
    pub undelivered_ranges: Vec<ReplayUndeliveredView>,
    /// Log entries from the cursors to the ends of the ranges: an upper bound of what is left.
    /// `null` when a cursor is not known.
    #[schema(required = true)]
    pub entries_left: Option<u64>,
    /// Log entries that only this replay keeps from being trimmed; `null` when not read.
    #[schema(required = true)]
    pub held_entries: Option<u64>,
    /// Their payload bytes.
    #[schema(required = true)]
    pub held_bytes: Option<u64>,
    /// Why it does not move; `null` when it does, when it has ended, or when it is not known.
    #[schema(required = true)]
    pub waiting: Option<ReplayWaitingView>,
    #[schema(required = true)]
    pub error: Option<ReplayErrorView>,
    /// Something to tell the operator: a replay that may not have done what was asked (changes
    /// that may not have reached the target, keys that matched nothing), or why its progress is
    /// not shown.
    #[schema(required = true)]
    pub warning: Option<String>,
    /// How to have the rest sent, for a replay that ended before it had delivered everything: which
    /// offsets a new replay takes, and what to know before. `null` when nothing is left, and
    /// until it has ended.
    #[schema(required = true)]
    pub next_step: Option<String>,
    /// The epoch of the latest runner; 0 before the first.
    pub epoch: u64,
    /// Who started it.
    #[schema(required = true)]
    pub created_by: Option<String>,
    /// RFC 3339, UTC.
    pub created_at: String,
    /// RFC 3339, UTC.
    pub updated_at: String,
    /// When it completed, was cancelled or failed (RFC 3339, UTC); `null` until then.
    #[schema(required = true)]
    pub finished_at: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn limits(discard: BacklogDiscard) -> BacklogLimits {
        BacklogLimits {
            max_messages: None,
            max_bytes: Some(10 << 30),
            max_age: None,
            discard,
        }
    }

    #[test]
    fn pause_warning_names_the_limit_and_policy() {
        assert_eq!(
            pause_growth_warning(&limits(BacklogDiscard::Block)),
            "while paused the backlog grows by the source's change rate; at 10 GiB \
             (backlog.max_bytes) its source stops reading and the WAL is retained on it (discard: block)"
        );
        let old = BacklogLimits {
            max_bytes: Some(1 << 30),
            ..limits(BacklogDiscard::Old)
        };
        assert_eq!(
            pause_growth_warning(&old),
            "while paused the backlog grows by the source's change rate; past 1 GiB \
             (backlog.max_bytes) the oldest changes are discarded and recorded (discard: old)"
        );
    }

    #[test]
    fn pause_warning_lists_every_limit_and_handles_none() {
        let all = BacklogLimits {
            max_messages: Some(1000),
            max_bytes: Some(1536 << 20),
            max_age: Some(Duration::from_secs(3600)),
            discard: BacklogDiscard::Block,
        };
        assert_eq!(
            pause_growth_warning(&all),
            "while paused the backlog grows by the source's change rate; at 1.5 GiB \
             (backlog.max_bytes) or 1000 messages (backlog.max_messages) or 1h \
             (backlog.max_age) its source stops reading and the WAL is retained on it (discard: block)"
        );
        let none = BacklogLimits::default();
        let text = pause_growth_warning(&none);
        assert!(text.contains("has no limit"), "{text}");
        assert!(!text.contains("discard:"), "{text}");
    }
}
