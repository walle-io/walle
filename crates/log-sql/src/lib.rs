//! SQL-backed implementations of walle's durable internal log (`walle_core::log::LogNamespaces`
//! and its views, `walle_core::log::LogStore`) and
//! its retention (`walle_core::retention::LogRetention`),
//! parking store (`walle_core::parking::ParkingStore`), schema registry
//! (`walle_core::schema::SchemaRegistry`), backfill store (`walle_core::backfill::BackfillStore`),
//! replay store (`walle_core::replay::ReplayStore`),
//! audit log (`walle_core::audit::AuditStore`), instance registry
//! (`walle_core::instances::InstanceRegistry`), epoch-fenced leases and membership
//! (`walle_core::cluster::LeaseStore`), pipeline controls
//! (`walle_core::control::ControlStore`) and the web UI's sessions (`PgSessions`).

mod audit;
mod backfills;
mod cluster;
mod controls;
mod instances;
pub mod migrations;
mod namespace;
mod parking;
mod postgres;
pub mod preflight;
mod replays;
mod retention;
mod schemas;
mod sessions;
#[cfg(feature = "testing")]
pub mod testing;

pub use audit::PgAudit;
pub use backfills::PgBackfills;
pub use cluster::{CLUSTER_CHANNEL, PgLeases, cluster_view};
pub use controls::{CONTROL_CHANNEL, ControlWatcher, LISTENER_APPLICATION, PgControls};
pub use instances::{CLUSTER_MODE_LOCK, PgInstances, max_recorded_epoch};
pub use namespace::PgNamespace;
pub use parking::PgParking;
#[doc(hidden)]
pub use postgres::VACUUM_LOCK_CLASS;
pub use postgres::{PgLog, PgLogPools};
pub use replays::PgReplays;
pub use schemas::PgSchemaRegistry;
pub use sessions::PgSessions;
