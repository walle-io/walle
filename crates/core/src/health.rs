//! Readiness registry: components (readers, workers) each hold a [`ReadyFlag`]; the registry
//! reports them all. Probes are advisory, so relaxed atomics are enough; a component's role and
//! readiness share one atomic, so a report never pairs one's new value with the other's old one.
//!
//! In `cluster.mode: distributed` a reader also has a [`RoleState`] (D6): a `standby` (it holds
//! no lease) is ready, a `leader` is ready once its source streams. The role is reported per
//! component as `role_state`; a component that never sets one (every component in single mode)
//! reports none, and its JSON has no `role_state` field.
//!
//! A component may also be degraded while it stays ready ([`ReadyFlag::watch_degraded`]): it
//! keeps working, but something needs an operator's attention (a Python function stuck past its
//! timeout, R2, or failing its type check after a schema change, P6). The reasons are reported
//! per component as `degraded`; they never change `ready`, so a degraded process stays in
//! service.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::emit::{AppendGate, BlockMap, Blocked};

type Components = Vec<(String, Arc<Flag>)>;

/// A reader's role in distributed mode (D6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoleState {
    /// It holds its source's lease and runs the source.
    Leader,
    /// It holds no lease for its source; it waits to take over.
    Standby,
}

/// The readiness bit of [`Flag::state`].
const READY: u8 = 1;
/// The role bits of [`Flag::state`]: none, [`LEADER`] or [`STANDBY`].
const ROLE: u8 = 0b110;
const LEADER: u8 = 0b010;
const STANDBY: u8 = 0b100;

/// Why a component works degraded right now (see [`ReadyFlag::watch_degraded`]).
pub trait DegradedReasons: Send + Sync {
    /// The current reasons, one human line each; empty while it is not degraded. Called on every
    /// report, so it must be cheap and must not block.
    fn degraded_reasons(&self) -> Vec<String>;
}

/// One component's state, shared by its [`ReadyFlag`] and the registry.
///
/// The role and the readiness live in one atomic: a role change and its readiness are one
/// store, and a report reads both with one load. A reader that becomes leader is therefore never
/// reported as a ready leader on the strength of its readiness as a standby.
#[derive(Default)]
struct Flag {
    /// [`READY`] or-ed with a role.
    state: AtomicU8,
    /// Where the component's degraded reasons come from, if it has any.
    degraded: Mutex<Vec<Arc<dyn DegradedReasons>>>,
}

impl std::fmt::Debug for Flag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Flag")
            .field("state", &self.state)
            // The providers' count only: their reasons may take their own locks.
            .field(
                "degraded_sources",
                &self
                    .degraded
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .len(),
            )
            .finish()
    }
}

impl Flag {
    fn load(&self) -> (bool, Option<RoleState>) {
        let state = self.state.load(Ordering::Relaxed);
        let role = match state & ROLE {
            LEADER => Some(RoleState::Leader),
            STANDBY => Some(RoleState::Standby),
            _ => None,
        };
        (state & READY != 0, role)
    }

    fn degraded_reasons(&self) -> Vec<String> {
        self.degraded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .flat_map(|d| d.degraded_reasons())
            .collect()
    }

    fn set_ready(&self, ready: bool) {
        if ready {
            self.state.fetch_or(READY, Ordering::Relaxed);
        } else {
            self.state.fetch_and(!READY, Ordering::Relaxed);
        }
    }
}

/// The set of registered components and the process-wide shutting-down mark.
#[derive(Clone, Debug, Default)]
pub struct Readiness {
    components: Arc<Mutex<Components>>,
    shutting_down: Arc<AtomicBool>,
    /// Set by [`Readiness::set_started`]; until then nothing is ready.
    started: Arc<AtomicBool>,
    /// The gate this process's readers append through, reported as `blocked` (D8).
    gate: Arc<Mutex<AppendGate>>,
}

impl Readiness {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `component`, initially not ready. Registration order is kept in reports.
    pub fn register(&self, component: impl Into<String>) -> ReadyFlag {
        let flag = Arc::new(Flag::default());
        self.components
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((component.into(), Arc::clone(&flag)));
        ReadyFlag(flag)
    }

    /// Marks every component as registered; before this the report is "starting" and not ready.
    pub fn set_started(&self) {
        self.started.store(true, Ordering::Relaxed);
    }

    /// Report the sources `gate` holds, with why, as `blocked` (the whole map for an unscoped
    /// gate). Being blocked never makes the process not ready (D8): its workers must keep
    /// draining the backlog.
    pub fn watch_blocked(&self, gate: AppendGate) {
        *self.gate.lock().unwrap_or_else(PoisonError::into_inner) = gate;
    }

    /// From now on the report is not ready, whatever the components say.
    pub fn set_shutting_down(&self) {
        self.shutting_down.store(true, Ordering::Relaxed);
    }

    pub fn report(&self) -> ReadinessReport {
        let components: Vec<ComponentStatus> = self
            .components
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(name, flag)| {
                let (ready, role_state) = flag.load();
                ComponentStatus {
                    name: name.clone(),
                    ready,
                    role_state,
                    degraded: flag.degraded_reasons(),
                }
            })
            .collect();
        let shutting_down = self.shutting_down.load(Ordering::Relaxed);
        let starting = !self.started.load(Ordering::Relaxed);
        ReadinessReport {
            ready: !starting && !shutting_down && components.iter().all(|c| c.ready),
            starting,
            shutting_down,
            components,
            blocked: self
                .gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .blocked_map(),
        }
    }
}

/// One component's readiness, shared with the registry it was registered in.
#[derive(Clone, Debug)]
pub struct ReadyFlag(Arc<Flag>);

impl ReadyFlag {
    pub fn set(&self, ready: bool) {
        self.0.set_ready(ready);
    }

    pub fn is_ready(&self) -> bool {
        self.0.load().0
    }

    /// A flag registered nowhere: the default for components built without a registry.
    pub fn detached() -> Self {
        Self(Arc::default())
    }

    /// Report `source`'s reasons as this component's `degraded` from now on (beside any watched
    /// before). They never change its readiness.
    pub fn watch_degraded(&self, source: Arc<dyn DegradedReasons>) {
        self.0
            .degraded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(source);
    }

    /// The reasons the component works degraded now (see [`Self::watch_degraded`]).
    pub fn degraded_reasons(&self) -> Vec<String> {
        self.0.degraded_reasons()
    }

    /// The reader's role, if one was set (distributed mode only).
    pub fn role(&self) -> Option<RoleState> {
        self.0.load().1
    }

    /// Distributed mode: the reader holds no lease, and is ready as a standby (one store).
    pub fn set_standby(&self) {
        self.0.state.store(STANDBY | READY, Ordering::Relaxed);
    }

    /// Distributed mode: the reader leads its source and is not ready until the source sets this
    /// flag (its existing readiness, the slot checks). Role and readiness change in one store.
    pub fn set_leader(&self) {
        self.0.state.store(LEADER, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadinessReport {
    pub ready: bool,
    /// `run` has not registered every component yet.
    pub starting: bool,
    pub shutting_down: bool,
    pub components: Vec<ComponentStatus>,
    /// The sources whose appends this process holds, with why; it does not change `ready`.
    /// Written as `null` while empty, as before per-source blocking. A report from a walle before
    /// it (`null` or one reason for every source) parses as empty: its instance report's
    /// `blocked` still says why.
    #[serde(
        default,
        serialize_with = "block_map_or_null",
        deserialize_with = "block_map_or_legacy"
    )]
    pub blocked: BlockMap,
}

/// A [`ReadinessReport::blocked`]: `null` when empty, else the map.
fn block_map_or_null<S: serde::Serializer>(map: &BlockMap, s: S) -> Result<S::Ok, S::Error> {
    if map.is_empty() {
        s.serialize_none()
    } else {
        s.serialize_some(map)
    }
}

/// A [`ReadinessReport::blocked`] as written by this walle (a map) or an older one (`null` or a
/// [`Blocked`]).
fn block_map_or_legacy<'de, D: serde::Deserializer<'de>>(d: D) -> Result<BlockMap, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Written {
        Map(BlockMap),
        Legacy(#[allow(dead_code)] Blocked),
    }
    Ok(match Option::<Written>::deserialize(d)? {
        Some(Written::Map(map)) => map,
        Some(Written::Legacy(_)) | None => BlockMap::new(),
    })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComponentStatus {
    pub name: String,
    pub ready: bool,
    /// A reader's role in distributed mode; absent (and not serialized) otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_state: Option<RoleState>,
    /// Why it works degraded while it stays ready (a stuck Python call, a function failing its
    /// type check); absent (and not serialized) while it is not degraded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub degraded: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(name: &str, ready: bool) -> ComponentStatus {
        ComponentStatus {
            name: name.into(),
            ready,
            role_state: None,
            degraded: Vec::new(),
        }
    }

    #[test]
    fn blocked_is_reported_and_stays_ready() {
        let readiness = Readiness::new();
        readiness.set_started();
        assert!(readiness.report().blocked.is_empty());
        let (tx, gate) = AppendGate::channel();
        readiness.watch_blocked(gate);
        let blocked = Blocked {
            pipelines: vec!["p".into()],
            reasons: vec![crate::retention::LimitKind::Bytes],
        };
        let map = BlockMap::from([
            (crate::SourceId::from("a"), blocked.clone()),
            (crate::SourceId::from("b"), blocked),
        ]);
        tx.send_replace(map.clone());
        let report = readiness.report();
        assert!(report.ready, "blocked is still ready (D8)");
        assert_eq!(report.blocked, map, "the whole map");
        tx.send_replace(BlockMap::new());
        assert!(readiness.report().blocked.is_empty());
    }

    /// The map round-trips; reports of older walles (`null`, one reason, or no field) parse as
    /// empty; an empty map is written as `null`.
    #[test]
    fn blocked_parses_older_reports() {
        let blocked = Blocked {
            pipelines: vec!["p".into()],
            reasons: vec![crate::retention::LimitKind::Age],
        };
        let report = |blocked: serde_json::Value| {
            serde_json::json!({
                "ready": true, "starting": false, "shutting_down": false,
                "components": [], "blocked": blocked,
            })
        };
        let parse = |v| {
            serde_json::from_value::<ReadinessReport>(v)
                .unwrap()
                .blocked
        };
        let map = BlockMap::from([(crate::SourceId::from("a"), blocked.clone())]);
        assert_eq!(parse(report(serde_json::to_value(&map).unwrap())), map);
        assert!(parse(report(serde_json::Value::Null)).is_empty());
        assert!(parse(report(serde_json::to_value(&blocked).unwrap())).is_empty());
        let mut none = report(serde_json::Value::Null);
        none.as_object_mut().unwrap().remove("blocked");
        assert!(parse(none.clone()).is_empty());
        let empty = ReadinessReport {
            blocked: BlockMap::new(),
            ..serde_json::from_value(none).unwrap()
        };
        let written = serde_json::to_value(&empty).unwrap();
        assert_eq!(written["blocked"], serde_json::Value::Null);
        assert!(parse(written).is_empty());
    }

    #[test]
    fn empty_registry_is_ready_after_set_started() {
        let readiness = Readiness::new();
        readiness.set_started();
        let report = readiness.report();
        assert!(report.ready && !report.starting && !report.shutting_down);
        assert!(report.components.is_empty());
    }

    #[test]
    fn not_ready_while_starting() {
        let readiness = Readiness::new();
        assert!(!readiness.report().ready && readiness.report().starting);
        readiness.register("a").set(true);
        assert!(
            !readiness.report().ready,
            "components alone do not make it ready"
        );
        readiness.set_started();
        assert!(readiness.report().ready);
    }

    #[test]
    fn new_component_is_not_ready() {
        let readiness = Readiness::new();
        readiness.set_started();
        let _flag = readiness.register("a");
        let report = readiness.report();
        assert!(!report.ready);
        assert_eq!(report.components, vec![status("a", false)]);
    }

    #[test]
    fn all_set_is_ready() {
        let readiness = Readiness::new();
        readiness.set_started();
        let a = readiness.register("a");
        let b = readiness.register("b");
        a.set(true);
        assert!(!readiness.report().ready);
        b.set(true);
        assert!(a.is_ready() && b.is_ready());
        assert!(readiness.report().ready);
        a.set(false);
        assert!(!readiness.report().ready);
    }

    #[test]
    fn shutting_down_overrides() {
        let readiness = Readiness::new();
        readiness.set_started();
        readiness.register("a").set(true);
        readiness.set_shutting_down();
        let report = readiness.report();
        assert!(!report.ready && report.shutting_down);
        assert_eq!(report.components, vec![status("a", true)]);
    }

    #[test]
    fn detached_flag_reports_nowhere() {
        let readiness = Readiness::new();
        let flag = ReadyFlag::detached();
        flag.set(true);
        assert!(flag.is_ready());
        assert!(readiness.report().components.is_empty());
    }

    /// `cluster.mode: single` sets no role: the JSON body is unchanged (no `role_state`).
    #[test]
    fn component_without_a_role_has_no_role_state_in_json() {
        let readiness = Readiness::new();
        readiness.set_started();
        readiness.register("reader:main").set(true);
        let json = serde_json::to_value(readiness.report()).unwrap();
        assert_eq!(
            json["components"],
            serde_json::json!([{ "name": "reader:main", "ready": true }])
        );
        assert_eq!(readiness.report().components[0].role_state, None);
    }

    /// Distributed mode: a standby is ready and says so; a leader follows its source.
    #[test]
    fn reader_role_is_reported_per_component() {
        let readiness = Readiness::new();
        readiness.set_started();
        let reader = readiness.register("reader:main");
        reader.set_standby();
        assert_eq!(reader.role(), Some(RoleState::Standby));
        let report = readiness.report();
        assert!(report.ready, "a standby is ready");
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(
            json["components"],
            serde_json::json!([{ "name": "reader:main", "ready": true, "role_state": "standby" }])
        );
        reader.set_leader();
        assert_eq!(reader.role(), Some(RoleState::Leader));
        let report = readiness.report();
        assert!(!report.ready, "a leader is ready once its source is");
        assert_eq!(report.components[0].role_state, Some(RoleState::Leader));
        reader.set(true);
        assert!(readiness.report().ready);
        // Older reports (heartbeats) without the field still parse.
        let parsed: ComponentStatus =
            serde_json::from_value(serde_json::json!({ "name": "a", "ready": true })).unwrap();
        assert_eq!(parsed.role_state, None);
    }

    /// The role and the readiness are read together: a report never pairs the leader role with
    /// the readiness the reader had as a standby.
    #[test]
    fn role_and_readiness_change_together() {
        let readiness = Readiness::new();
        readiness.set_started();
        let reader = readiness.register("reader:main");
        reader.set_standby();
        let done = Arc::new(AtomicBool::new(false));
        let writer = {
            let (reader, done) = (reader.clone(), done.clone());
            std::thread::spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    reader.set_leader();
                    reader.set_standby();
                }
            })
        };
        let until = std::time::Instant::now() + std::time::Duration::from_millis(500);
        while std::time::Instant::now() < until {
            let c = &readiness.report().components[0];
            assert!(
                !(c.role_state == Some(RoleState::Leader) && c.ready),
                "a new leader reported ready before its source set it"
            );
        }
        done.store(true, Ordering::Relaxed);
        writer.join().unwrap();
    }

    struct Reasons(Mutex<Vec<String>>);

    impl DegradedReasons for Reasons {
        fn degraded_reasons(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    /// A degraded component reports its watched reasons, in order, and stays ready; without
    /// reasons its JSON has no `degraded` field.
    #[test]
    fn degraded_reasons_are_reported_and_keep_readiness() {
        let readiness = Readiness::new();
        readiness.set_started();
        let worker = readiness.register("worker:p");
        worker.set(true);
        let a = Arc::new(Reasons(Mutex::new(Vec::new())));
        let b = Arc::new(Reasons(Mutex::new(vec!["b".to_owned()])));
        worker.watch_degraded(a.clone());
        worker.watch_degraded(b.clone());
        *a.0.lock().unwrap() = vec!["a".to_owned()];
        let report = readiness.report();
        assert!(report.ready, "degraded is still ready");
        assert_eq!(report.components[0].degraded, ["a", "b"]);
        assert_eq!(worker.degraded_reasons(), ["a", "b"]);
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(
            json["components"][0]["degraded"],
            serde_json::json!(["a", "b"])
        );
        a.0.lock().unwrap().clear();
        b.0.lock().unwrap().clear();
        let json = serde_json::to_value(readiness.report()).unwrap();
        assert_eq!(
            json["components"],
            serde_json::json!([{ "name": "worker:p", "ready": true }])
        );
    }

    #[test]
    fn report_keeps_registration_order() {
        let readiness = Readiness::new();
        let _z = readiness.register("z");
        let _a = readiness.register("a");
        let _m = readiness.register("m");
        let names: Vec<_> = readiness
            .report()
            .components
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(names, ["z", "a", "m"]);
    }
}
