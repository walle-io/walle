//! Operator actions on a pipeline's parked changes (D17): retry, skip and discard. `walle dlq`
//! and the `/api/v1/pipelines/{pipeline}/dlq` routes both call these.
//!
//! `now` is unix microseconds, as every [`ParkingStore`] time is.

use walle_core::parking::{ParkError, ParkedId, ParkedStatus, ParkingStore};

/// The tombstone reason of a skipped entry.
pub const SKIPPED_REASON: &str = "skipped_by_operator";

/// The tombstone reason of a discarded entry.
pub const DISCARDED_REASON: &str = "discarded_by_operator";

/// What the actions need to know about a configured pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineInfo {
    pub id: String,
    /// The pipeline's `on_failure.exhausted` is `skip`.
    pub exhausted_skip: bool,
}

/// The entries an action applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// These entries of the pipeline; ids of other pipelines, or of no entry, are ignored.
    Ids(Vec<ParkedId>),
    /// Every dead entry of the pipeline.
    AllDead,
    /// Every entry of the pipeline, retrying ones included. Callers confirm this first.
    All,
}

/// What [`retry`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryOutcome {
    /// Entries made due now.
    pub retried: u64,
    /// What the operator should know, e.g. that retried changes arrive out of order.
    pub warnings: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum OpError {
    #[error("retry applies to ids or to every dead entry, not to every entry")]
    RetryAll,
    #[error(transparent)]
    Park(#[from] ParkError),
}

/// The warning of a retry on a pipeline whose dead entries do not block their key.
pub fn exhausted_skip_warning(pipeline: &str) -> String {
    format!(
        "pipeline {pipeline} uses exhausted: skip \u{2014} retried dead changes will be \
         delivered after later changes of the same key (out of order)"
    )
}

/// Make the target entries due now, with their attempts reset. [`Target::All`] is refused.
pub async fn retry(
    store: &dyn ParkingStore,
    pipeline: &PipelineInfo,
    target: Target,
    now: i64,
) -> Result<RetryOutcome, OpError> {
    let retried = match &target {
        Target::Ids(ids) => store.retry_now(&pipeline.id, Some(ids), now).await?,
        Target::AllDead => store.retry_now(&pipeline.id, None, now).await?,
        Target::All => return Err(OpError::RetryAll),
    };
    let warnings = match pipeline.exhausted_skip {
        true => vec![exhausted_skip_warning(&pipeline.id)],
        false => Vec::new(),
    };
    Ok(RetryOutcome { retried, warnings })
}

/// Drop the entries `ids` without delivering them, each leaving a `skipped_by_operator`
/// tombstone. Returns the number removed.
pub async fn skip(
    store: &dyn ParkingStore,
    pipeline: &PipelineInfo,
    ids: &[ParkedId],
    now: i64,
) -> Result<u64, OpError> {
    Ok(store
        .remove(&pipeline.id, ids, SKIPPED_REASON, now, None)
        .await?)
}

/// Delete the target entries, each leaving a `discarded_by_operator` tombstone. Returns the
/// number removed.
pub async fn discard(
    store: &dyn ParkingStore,
    pipeline: &PipelineInfo,
    target: Target,
    now: i64,
) -> Result<u64, OpError> {
    let id = pipeline.id.as_str();
    // The whole-pipeline targets delete in the store: no entry, and no payload, is read.
    let removed = match target {
        Target::Ids(ids) => store.remove(id, &ids, DISCARDED_REASON, now, None).await?,
        Target::AllDead => {
            let dead = Some(ParkedStatus::Dead);
            store.remove_where(id, dead, DISCARDED_REASON, now).await?
        }
        Target::All => store.remove_where(id, None, DISCARDED_REASON, now).await?,
    };
    Ok(removed)
}
