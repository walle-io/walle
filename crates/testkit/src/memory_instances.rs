use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::Mutex;
use uuid::Uuid;
use walle_core::instances::{Instance, InstanceError, InstanceListing, InstanceRegistry};

/// In-memory `InstanceRegistry` for tests. Not durable.
#[derive(Default)]
pub struct MemoryInstances {
    /// Keyed by id, so iteration is in id order.
    rows: Mutex<BTreeMap<Uuid, Instance>>,
}

impl MemoryInstances {
    pub fn new() -> Self {
        Self::default()
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

#[async_trait]
impl InstanceRegistry for MemoryInstances {
    async fn heartbeat(&self, i: &Instance) -> Result<(), InstanceError> {
        let mut stored = i.clone();
        stored.last_seen = now();
        self.rows.lock().await.insert(i.id, stored);
        Ok(())
    }

    async fn remove(&self, id: Uuid) -> Result<(), InstanceError> {
        self.rows.lock().await.remove(&id);
        Ok(())
    }

    async fn list(&self) -> Result<InstanceListing, InstanceError> {
        Ok(InstanceListing {
            now: now(),
            instances: self.rows.lock().await.values().cloned().collect(),
        })
    }

    async fn prune(&self, stale_for: Duration) -> Result<u64, InstanceError> {
        let cutoff = now().saturating_sub(i64::try_from(stale_for.as_micros()).unwrap_or(i64::MAX));
        let mut rows = self.rows.lock().await;
        let len = rows.len();
        rows.retain(|_, i| i.last_seen >= cutoff);
        Ok((len - rows.len()) as u64)
    }
}
