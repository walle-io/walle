use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::control::{ControlError, ControlStore, PipelineControl};

/// In-memory `ControlStore` for tests. Not durable; nothing is notified.
#[derive(Default)]
pub struct MemoryControls {
    /// Keyed by pipeline, so iteration is in pipeline order.
    rows: Mutex<BTreeMap<String, PipelineControl>>,
}

impl MemoryControls {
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
impl ControlStore for MemoryControls {
    async fn set_paused(
        &self,
        pipeline: &str,
        paused: bool,
        reason: Option<&str>,
        by: &str,
    ) -> Result<PipelineControl, ControlError> {
        let row = PipelineControl {
            pipeline: pipeline.to_owned(),
            paused,
            reason: reason.map(str::to_owned),
            changed_by: by.to_owned(),
            changed_at: now(),
        };
        self.rows
            .lock()
            .await
            .insert(pipeline.to_owned(), row.clone());
        Ok(row)
    }

    async fn get(&self, pipeline: &str) -> Result<Option<PipelineControl>, ControlError> {
        Ok(self.rows.lock().await.get(pipeline).cloned())
    }

    async fn all(&self) -> Result<Vec<PipelineControl>, ControlError> {
        Ok(self.rows.lock().await.values().cloned().collect())
    }
}
