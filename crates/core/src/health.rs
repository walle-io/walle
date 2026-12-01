//! Readiness registry: components (readers, workers) each hold a [`ReadyFlag`]; the registry
//! reports them all. Probes are advisory, so relaxed atomics are enough; a component's role and
//! readiness share one atomic, so a report never pairs one's new value with the other's old one.
//!
//! In `cluster.mode: distributed` a reader also has a [`RoleState`] (D6): a `standby` (it holds
//! no lease) is ready, a `leader` is ready once its source streams. The role is reported per
//! component as `role_state`; a component that never sets one (every component in single mode)
//! reports none, and its JSON has no `role_state` field.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::emit::{AppendGate, Blocked};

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

/// One component's state, shared by its [`ReadyFlag`] and the registry.
///
/// The role and the readiness live in one atomic: a role change and its readiness are one
/// store, and a report reads both with one load. A reader that becomes leader is therefore never
/// reported as a ready leader on the strength of its readiness as a standby.
#[derive(Debug, Default)]
struct Flag {
    /// [`READY`] or-ed with a role.
    state: AtomicU8,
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

    /// Report why `gate` holds appends as `blocked`. Being blocked never makes the process not
    /// ready (D8): its workers must keep draining the backlog.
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
                .blocked(),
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
    /// Why this process's readers' appends are held, while they are; it does not change `ready`.
    #[serde(default)]
    pub blocked: Option<Blocked>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComponentStatus {
    pub name: String,
    pub ready: bool,
    /// A reader's role in distributed mode; absent (and not serialized) otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_state: Option<RoleState>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(name: &str, ready: bool) -> ComponentStatus {
        ComponentStatus {
            name: name.into(),
            ready,
            role_state: None,
        }
    }

    #[test]
    fn blocked_is_reported_and_stays_ready() {
        let readiness = Readiness::new();
        readiness.set_started();
        assert_eq!(readiness.report().blocked, None);
        let (tx, gate) = AppendGate::channel();
        readiness.watch_blocked(gate);
        let blocked = Blocked {
            pipelines: vec!["p".into()],
            reasons: vec![crate::retention::LimitKind::Bytes],
        };
        tx.send_replace(Some(blocked.clone()));
        let report = readiness.report();
        assert!(report.ready, "blocked is still ready (D8)");
        assert_eq!(report.blocked, Some(blocked));
        tx.send_replace(None);
        assert_eq!(readiness.report().blocked, None);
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
