//! The parking store of a replay's partitions: there is none. Nothing of a replay is ever parked or
//! tombstoned and live's blocked keys are not consulted, so its loop makes no call here; one made
//! by mistake fails instead of touching the pipeline's store.

use async_trait::async_trait;
use bytes::Bytes;
use walle_core::parking::{
    Blocking, ErrorInfo, NewParked, OwnerFence, ParkError, Parked, ParkedFilter, ParkedId,
    ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
};

pub(crate) struct NoParking;

fn refused<T>() -> Result<T, ParkError> {
    Err(ParkError::Backend("a replay parks nothing".into()))
}

#[async_trait]
impl ParkingStore for NoParking {
    async fn park(
        &self,
        _: &str,
        _: Vec<NewParked>,
        _: i64,
        _: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        refused()
    }
    async fn any_parked(&self, _: &str, _: u32) -> Result<bool, ParkError> {
        refused()
    }
    async fn blocked_keys(
        &self,
        _: &str,
        _: u32,
        _: &[Bytes],
        _: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        refused()
    }
    #[allow(clippy::too_many_arguments)]
    async fn due(
        &self,
        _: &str,
        _: u32,
        _: i64,
        _: Blocking,
        _: usize,
        _: usize,
        _: usize,
    ) -> Result<Vec<Vec<Parked>>, ParkError> {
        refused()
    }
    async fn delivered(&self, _: ParkedId, _: Option<&OwnerFence>) -> Result<(), ParkError> {
        refused()
    }
    #[allow(clippy::too_many_arguments)]
    async fn failed(
        &self,
        _: ParkedId,
        _: ParkedStatus,
        _: u32,
        _: Option<i64>,
        _: String,
        _: ErrorInfo,
        _: i64,
        _: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        refused()
    }
    async fn usage(&self, _: &str) -> Result<ParkedUsage, ParkError> {
        refused()
    }
    async fn stats(&self, _: &str) -> Result<ParkedStats, ParkError> {
        refused()
    }
    async fn purge_oldest(
        &self,
        _: &str,
        _: u64,
        _: u64,
        _: &str,
        _: i64,
    ) -> Result<u64, ParkError> {
        refused()
    }
    async fn expire_dead(&self, _: &str, _: i64, _: i64) -> Result<u64, ParkError> {
        refused()
    }
    async fn list(&self, _: &str, _: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        refused()
    }
    async fn get(&self, _: &str, _: ParkedId) -> Result<Option<Parked>, ParkError> {
        refused()
    }
    async fn retry_now(&self, _: &str, _: Option<&[ParkedId]>, _: i64) -> Result<u64, ParkError> {
        refused()
    }
    async fn remove(
        &self,
        _: &str,
        _: &[ParkedId],
        _: &str,
        _: i64,
        _: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        refused()
    }
    async fn remove_where(
        &self,
        _: &str,
        _: Option<ParkedStatus>,
        _: &str,
        _: i64,
    ) -> Result<u64, ParkError> {
        refused()
    }
    async fn tombstone(&self, _: Vec<Tombstone>, _: Option<&OwnerFence>) -> Result<(), ParkError> {
        refused()
    }
    async fn tombstones(&self, _: &str, _: usize) -> Result<Vec<Tombstone>, ParkError> {
        refused()
    }
    async fn begin_redelivery(
        &self,
        _: &str,
        _: u32,
        _: u64,
        _: u64,
        _: &[ParkedId],
        _: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        refused()
    }
    async fn pending_redelivery(
        &self,
        _: &str,
        _: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        refused()
    }
    async fn finish_redelivery(
        &self,
        _: &str,
        _: u32,
        _: u64,
        _: u64,
        _: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        refused()
    }
    async fn abandon_redelivery(
        &self,
        _: &str,
        _: u32,
        _: u64,
        _: u64,
        _: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        refused()
    }
}
