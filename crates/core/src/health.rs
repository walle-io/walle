//! Readiness registry: components (readers, workers) each hold a [`ReadyFlag`]; the registry
//! reports them all. Probes are advisory, so relaxed atomics are enough.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::emit::{AppendGate, Blocked};

type Components = Vec<(String, Arc<AtomicBool>)>;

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
        let flag = Arc::new(AtomicBool::new(false));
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
            .map(|(name, flag)| ComponentStatus {
                name: name.clone(),
                ready: flag.load(Ordering::Relaxed),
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
pub struct ReadyFlag(Arc<AtomicBool>);

impl ReadyFlag {
    pub fn set(&self, ready: bool) {
        self.0.store(ready, Ordering::Relaxed);
    }

    pub fn is_ready(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// A flag registered nowhere: the default for components built without a registry.
    pub fn detached() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(name: &str, ready: bool) -> ComponentStatus {
        ComponentStatus {
            name: name.into(),
            ready,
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
