use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::audit::{
    AuditError, AuditEvent, AuditFilter, AuditResult, AuditStore, NewAuditEvent,
};

/// In-memory `AuditStore` for tests. Not durable.
pub struct MemoryAudit {
    state: Mutex<State>,
}

struct State {
    next: i64,
    /// Keyed by id, so iteration is in id order.
    rows: BTreeMap<i64, AuditEvent>,
}

impl MemoryAudit {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                next: 1,
                rows: BTreeMap::new(),
            }),
        }
    }
}

impl Default for MemoryAudit {
    fn default() -> Self {
        Self::new()
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn insert(state: &mut State, e: NewAuditEvent, result: AuditResult, detail: Option<&str>) -> i64 {
    let id = state.next;
    state.next += 1;
    state.rows.insert(
        id,
        AuditEvent {
            id,
            at: now(),
            finished_at: None,
            actor: e.actor,
            actor_kind: e.actor_kind,
            action: e.action,
            resource: e.resource,
            request_id: e.request_id,
            source_addr: e.source_addr,
            params: e.params,
            result,
            status: (result == AuditResult::Denied).then_some(403),
            detail: detail.map(Into::into),
        },
    );
    id
}

#[async_trait]
impl AuditStore for MemoryAudit {
    async fn begin(&self, e: NewAuditEvent) -> Result<i64, AuditError> {
        Ok(insert(
            &mut *self.state.lock().await,
            e,
            AuditResult::Started,
            None,
        ))
    }

    async fn finish(
        &self,
        id: i64,
        result: AuditResult,
        status: u16,
        detail: Option<&str>,
    ) -> Result<(), AuditError> {
        let mut state = self.state.lock().await;
        match state.rows.get_mut(&id) {
            Some(event) if event.result == AuditResult::Started => {
                event.result = result;
                event.status = Some(status);
                event.detail = detail.map(Into::into);
                event.finished_at = Some(now().max(event.at));
                Ok(())
            }
            _ => Err(AuditError::NotFound(id)),
        }
    }

    async fn record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError> {
        Ok(insert(
            &mut *self.state.lock().await,
            e,
            AuditResult::Denied,
            Some(detail),
        ))
    }

    async fn list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, AuditError> {
        let state = self.state.lock().await;
        Ok(state
            .rows
            .values()
            .rev()
            .filter(|e| f.after.is_none_or(|after| e.id < after))
            .filter(|e| f.actor.as_ref().is_none_or(|actor| &e.actor == actor))
            .filter(|e| f.action.as_ref().is_none_or(|action| &e.action == action))
            .take(f.limit)
            .cloned()
            .collect())
    }

    async fn prune(&self, before: i64) -> Result<u64, AuditError> {
        let mut state = self.state.lock().await;
        let len = state.rows.len();
        state.rows.retain(|_, e| e.at >= before);
        Ok((len - state.rows.len()) as u64)
    }
}
