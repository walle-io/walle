//! Sources: readers that produce changes (Postgres today, others later).

use std::sync::Arc;

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::emit::Emitter;
use crate::log::LogError;

#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error(transparent)]
    Emit(#[from] LogError),
    #[error("{0}")]
    Other(String),
}

#[async_trait]
pub trait Source: Send + Sync {
    fn kind(&self) -> &'static str;

    /// Stream changes into `emitter` until `shutdown` fires or an error occurs. Acknowledge a
    /// source position only after the emit covering it, and every one dispatched before it,
    /// resolved `Ok`.
    async fn run(
        &self,
        emitter: Arc<dyn Emitter>,
        shutdown: CancellationToken,
    ) -> Result<(), SourceError>;
}
