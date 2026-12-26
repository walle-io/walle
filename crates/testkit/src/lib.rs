//! Shared test fixtures and conformance suites. Every `LogStore`, `LogNamespaces`, `LogRetention`,
//! `ParkingStore`, `BackfillStore`, `ReplayStore`, `AuditStore`, `InstanceRegistry`, `LeaseStore`,
//! `ControlStore`, `SchemaRegistry` and `Sink` backend runs these.

pub mod audit_conformance;
pub mod backfill_conformance;
pub mod controls_conformance;
#[cfg(feature = "dex")]
pub mod dex;
mod fake_python;
mod gated_leases;
pub mod instances_conformance;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(any(
    feature = "pg",
    feature = "kafka",
    feature = "dex",
    feature = "nats",
    feature = "moto",
    feature = "redis"
))]
pub(crate) mod labelled;
pub mod lease_conformance;
pub mod log_conformance;
pub mod logs;
mod memory_audit;
mod memory_backfills;
mod memory_controls;
mod memory_enricher;
mod memory_instances;
mod memory_leases;
mod memory_log;
mod memory_parking;
mod memory_replays;
mod memory_schemas;
mod memory_txn_sink;
#[cfg(feature = "moto")]
pub mod moto;
pub mod namespace_conformance;
#[cfg(feature = "nats")]
pub mod nats;
pub mod parking_conformance;
#[cfg(feature = "pg")]
pub mod pg;
#[cfg(any(
    feature = "pg",
    feature = "kafka",
    feature = "dex",
    feature = "nats",
    feature = "moto",
    feature = "redis"
))]
pub mod ports;
mod recording_sink;
#[cfg(feature = "redis")]
pub mod redis;
pub mod replay_conformance;
pub mod resolve_conformance;
pub mod retention_conformance;
pub mod schema_conformance;
pub mod sink_conformance;
#[cfg(any(feature = "kafka", feature = "nats", feature = "redis"))]
pub(crate) mod supervised;
pub mod txn_sink_conformance;

pub use fake_python::{BatchResult, FakePython, python_out};
pub use gated_leases::GatedLeases;
pub use memory_audit::MemoryAudit;
pub use memory_backfills::MemoryBackfills;
pub use memory_controls::MemoryControls;
pub use memory_enricher::MemoryEnricher;
pub use memory_instances::MemoryInstances;
pub use memory_leases::MemoryLeases;
pub use memory_log::MemoryLog;
pub use memory_parking::MemoryParking;
pub use memory_replays::MemoryReplays;
pub use memory_schemas::MemorySchemaRegistry;
pub use memory_txn_sink::{MemoryTxnSink, TxnScript};
pub use recording_sink::{RecordedDelivery, RecordingSink};

use walle_core::{Change, Op, Origin, Position, Row, SourceId, Value};

/// A minimal insert change for `source` at Postgres position `(lsn, 0)` with integer key `key`.
pub fn change(source: &str, lsn: u64, key: i64) -> Change {
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from(source),
        namespace: "public".into(),
        table: "t".into(),
        op: Op::Insert,
        key: Row(vec![Value::Int(key)]),
        before: None,
        after: Some(Row(vec![Value::Int(key)])),
        changed_cols: None,
        schema_version: 1,
        position: Position::postgres(lsn, 0),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
    }
}
