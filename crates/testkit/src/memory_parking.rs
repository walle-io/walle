use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex;
use walle_core::parking::{
    Blocking, ErrorInfo, NewParked, OwnerFence, ParkError, Parked, ParkedFilter, ParkedId,
    ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
    change_bytes,
};

use crate::MemoryLog;
use crate::memory_log::FenceGuard;

/// In-memory `ParkingStore` for tests. Not durable.
pub struct MemoryParking {
    state: Mutex<State>,
    /// Whose consumer epochs owner-fenced writes check; `None` fences nothing.
    log: Option<Arc<MemoryLog>>,
}

struct State {
    next_id: ParkedId,
    /// Keyed by id, so iteration is in ascending id order.
    entries: BTreeMap<ParkedId, Parked>,
    /// In write order.
    tombstones: Vec<Tombstone>,
    redeliveries: BTreeMap<(String, u32), PendingRedelivery>,
}

impl MemoryParking {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                next_id: 1,
                entries: BTreeMap::new(),
                tombstones: Vec::new(),
                redeliveries: BTreeMap::new(),
            }),
            log: None,
        }
    }

    /// With a `fence` and a log: hold the log's consumer epochs after checking the fence
    /// against them; `Fenced` when a newer epoch is recorded.
    async fn check_fence(
        &self,
        fence: Option<&OwnerFence>,
    ) -> Result<Option<FenceGuard<'_>>, ParkError> {
        let (Some(fence), Some(log)) = (fence, &self.log) else {
            return Ok(None);
        };
        log.hold_fence(fence)
            .await
            .map(Some)
            .map_err(|current| ParkError::Fenced {
                group: fence.group.0.clone(),
                partition: fence.partition,
                epoch: fence.epoch,
                current,
            })
    }
}

impl MemoryParking {
    /// A store whose owner-fenced writes check the consumer epochs `log` records, as a SQL
    /// store checks the ones in its system DB. [`MemoryParking::new`] fences nothing (it has no
    /// record of any epoch).
    pub fn fenced_by(log: Arc<MemoryLog>) -> Self {
        Self {
            log: Some(log),
            ..Self::new()
        }
    }
}

impl Default for MemoryParking {
    fn default() -> Self {
        Self::new()
    }
}

fn tombstone_for(entry: &Parked, reason: &str, at: i64) -> Tombstone {
    Tombstone {
        pipeline: entry.pipeline.clone(),
        partition: entry.partition,
        log_offset: entry.log_offset,
        group_key: entry.group_key.clone(),
        reason: reason.into(),
        at,
    }
}

impl State {
    fn usage(&self, pipeline: &str) -> ParkedUsage {
        self.entries
            .values()
            .filter(|e| e.pipeline == pipeline)
            .fold(ParkedUsage::default(), |u, e| ParkedUsage {
                messages: u.messages + 1,
                bytes: u.bytes + e.bytes,
            })
    }

    fn stats(&self, pipeline: &str) -> ParkedStats {
        let mut stats = ParkedStats::default();
        for e in self.entries.values().filter(|e| e.pipeline == pipeline) {
            let usage = match e.status {
                ParkedStatus::Retrying => &mut stats.retrying,
                ParkedStatus::Dead => &mut stats.dead,
            };
            usage.messages += 1;
            usage.bytes += e.bytes;
        }
        stats
    }

    /// The entries of each key in `partition` that count under `blocking` (see
    /// `walle_core::parking`), each key's in `log_offset` order; the first is the key's head.
    fn by_key(&self, pipeline: &str, partition: u32, blocking: Blocking) -> Vec<Vec<&Parked>> {
        let mut keys: BTreeMap<&Bytes, Vec<&Parked>> = BTreeMap::new();
        let candidates = self.entries.values().filter(|e| {
            e.pipeline == pipeline
                && e.partition == partition
                && (blocking == Blocking::DeadBlocks || e.status == ParkedStatus::Retrying)
        });
        for e in candidates {
            keys.entry(&e.group_key).or_default().push(e);
        }
        let mut keys: Vec<Vec<&Parked>> = keys.into_values().collect();
        for entries in &mut keys {
            entries.sort_by_key(|e| e.log_offset);
        }
        keys
    }

    /// Remove the given ids, tombstoning each with `reason` at `at`. Returns the count removed.
    fn delete(&mut self, ids: Vec<ParkedId>, reason: &str, at: i64) -> u64 {
        let mut n = 0;
        for id in ids {
            if let Some(e) = self.entries.remove(&id) {
                self.tombstones.push(tombstone_for(&e, reason, at));
                n += 1;
            }
        }
        n
    }

    fn get_mut(&mut self, id: ParkedId) -> Result<&mut Parked, ParkError> {
        self.entries.get_mut(&id).ok_or(ParkError::NotFound(id))
    }
}

#[async_trait]
impl ParkingStore for MemoryParking {
    async fn park(
        &self,
        pipeline: &str,
        entries: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        debug_assert!(
            fence.is_none_or(|f| entries.iter().all(|e| e.partition == f.partition)),
            "an owner-fenced write holds entries of another partition"
        );
        let mut state = self.state.lock().await;
        let mut seen: HashSet<_> = state
            .entries
            .values()
            .filter(|e| e.pipeline == pipeline)
            .map(|e| (e.partition, e.log_offset))
            .collect();
        for n in entries {
            if !seen.insert((n.partition, n.log_offset)) {
                continue;
            }
            let id = state.next_id;
            state.next_id += 1;
            let bytes = change_bytes(&n.change);
            state.entries.insert(
                id,
                Parked {
                    id,
                    pipeline: pipeline.into(),
                    partition: n.partition,
                    log_offset: n.log_offset,
                    group_key: n.group_key,
                    change: n.change,
                    status: n.status,
                    attempts: n.attempts,
                    next_attempt_at: n.next_attempt_at,
                    last_error: n.last_error,
                    error_info: n.error_info,
                    created_at: now,
                    dead_since: (n.status == ParkedStatus::Dead).then_some(now),
                    bytes,
                },
            );
        }
        Ok(())
    }

    async fn any_parked(&self, pipeline: &str, partition: u32) -> Result<bool, ParkError> {
        let state = self.state.lock().await;
        Ok(state
            .entries
            .values()
            .any(|e| e.pipeline == pipeline && e.partition == partition))
    }

    async fn blocked_keys(
        &self,
        pipeline: &str,
        partition: u32,
        keys: &[Bytes],
        blocking: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        let state = self.state.lock().await;
        let blocked: HashSet<&Bytes> = state
            .by_key(pipeline, partition, blocking)
            .into_iter()
            .map(|entries| &entries[0].group_key)
            .collect();
        Ok(keys
            .iter()
            .filter(|k| blocked.contains(k))
            .cloned()
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    async fn due(
        &self,
        pipeline: &str,
        partition: u32,
        now: i64,
        blocking: Blocking,
        max_keys: usize,
        run_len: usize,
        max_total: usize,
    ) -> Result<Vec<Vec<Parked>>, ParkError> {
        let state = self.state.lock().await;
        let mut runs: Vec<Vec<Parked>> = state
            .by_key(pipeline, partition, blocking)
            .into_iter()
            .map(|entries| {
                entries
                    .into_iter()
                    .take_while(|e| {
                        e.status == ParkedStatus::Retrying
                            && e.next_attempt_at.is_none_or(|t| t <= now)
                    })
                    .take(run_len)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .filter(|run| !run.is_empty())
            .collect();
        runs.sort_by_key(|run| run[0].log_offset);
        runs.truncate(max_keys);
        let mut budget = max_total;
        runs.retain_mut(|run| {
            run.truncate(budget);
            budget -= run.len();
            !run.is_empty()
        });
        Ok(runs)
    }

    async fn delivered(&self, id: ParkedId, fence: Option<&OwnerFence>) -> Result<(), ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        let mut state = self.state.lock().await;
        state
            .entries
            .remove(&id)
            .map(drop)
            .ok_or(ParkError::NotFound(id))
    }

    async fn failed(
        &self,
        id: ParkedId,
        status: ParkedStatus,
        attempts: u32,
        next_attempt_at: Option<i64>,
        error: String,
        info: ErrorInfo,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        let mut state = self.state.lock().await;
        let e = state.get_mut(id)?;
        e.dead_since = match status {
            ParkedStatus::Retrying => None,
            ParkedStatus::Dead => e
                .dead_since
                .filter(|_| e.status == ParkedStatus::Dead)
                .or(Some(now)),
        };
        e.status = status;
        e.attempts = attempts;
        e.next_attempt_at = next_attempt_at;
        e.last_error = Some(error);
        e.error_info = info;
        Ok(())
    }

    async fn usage(&self, pipeline: &str) -> Result<ParkedUsage, ParkError> {
        Ok(self.state.lock().await.usage(pipeline))
    }

    async fn stats(&self, pipeline: &str) -> Result<ParkedStats, ParkError> {
        Ok(self.state.lock().await.stats(pipeline))
    }

    async fn purge_oldest(
        &self,
        pipeline: &str,
        max_messages: u64,
        max_bytes: u64,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        let mut state = self.state.lock().await;
        let mut usage = state.usage(pipeline);
        let mut victims = Vec::new();
        for e in state.entries.values().filter(|e| e.pipeline == pipeline) {
            if usage.messages <= max_messages && usage.bytes <= max_bytes {
                break;
            }
            usage.messages -= 1;
            usage.bytes -= e.bytes;
            victims.push(e.id);
        }
        Ok(state.delete(victims, reason, now))
    }

    async fn expire_dead(&self, pipeline: &str, before: i64, now: i64) -> Result<u64, ParkError> {
        let mut state = self.state.lock().await;
        let victims = state
            .entries
            .values()
            .filter(|e| {
                e.pipeline == pipeline
                    && e.status == ParkedStatus::Dead
                    && e.dead_since.is_some_and(|t| t < before)
            })
            .map(|e| e.id)
            .collect();
        Ok(state.delete(victims, "expired", now))
    }

    async fn list(&self, pipeline: &str, filter: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        let state = self.state.lock().await;
        Ok(state
            .entries
            .range((
                filter.after.map_or(Bound::Unbounded, Bound::Excluded),
                Bound::Unbounded,
            ))
            .map(|(_, e)| e)
            .filter(|e| {
                e.pipeline == pipeline
                    && filter.status.is_none_or(|s| e.status == s)
                    && filter.partition.is_none_or(|p| e.partition == p)
            })
            .take(filter.limit)
            .cloned()
            .collect())
    }

    async fn get(&self, pipeline: &str, id: ParkedId) -> Result<Option<Parked>, ParkError> {
        let state = self.state.lock().await;
        Ok(state
            .entries
            .get(&id)
            .filter(|e| e.pipeline == pipeline)
            .cloned())
    }

    async fn retry_now(
        &self,
        pipeline: &str,
        ids: Option<&[ParkedId]>,
        now: i64,
    ) -> Result<u64, ParkError> {
        let mut state = self.state.lock().await;
        let mut n = 0;
        for e in state.entries.values_mut() {
            let targeted = e.pipeline == pipeline
                && match ids {
                    Some(ids) => ids.contains(&e.id),
                    None => e.status == ParkedStatus::Dead,
                };
            if targeted {
                e.status = ParkedStatus::Retrying;
                e.attempts = 0;
                e.next_attempt_at = Some(now);
                e.dead_since = None;
                n += 1;
            }
        }
        Ok(n)
    }

    async fn remove(
        &self,
        pipeline: &str,
        ids: &[ParkedId],
        reason: &str,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        let mut state = self.state.lock().await;
        let victims = state
            .entries
            .values()
            .filter(|e| e.pipeline == pipeline && ids.contains(&e.id))
            .map(|e| e.id)
            .collect();
        Ok(state.delete(victims, reason, now))
    }

    async fn remove_where(
        &self,
        pipeline: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        let mut state = self.state.lock().await;
        let victims = state
            .entries
            .values()
            .filter(|e| e.pipeline == pipeline && status.is_none_or(|s| e.status == s))
            .map(|e| e.id)
            .collect();
        Ok(state.delete(victims, reason, now))
    }

    async fn tombstone(
        &self,
        entries: Vec<Tombstone>,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        debug_assert!(
            fence.is_none_or(|f| entries.iter().all(|t| t.partition == f.partition)),
            "an owner-fenced write holds entries of another partition"
        );
        self.state.lock().await.tombstones.extend(entries);
        Ok(())
    }

    async fn tombstones(&self, pipeline: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError> {
        let state = self.state.lock().await;
        Ok(state
            .tombstones
            .iter()
            .rev()
            .filter(|t| t.pipeline == pipeline)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn begin_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        ids: &[ParkedId],
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        let mut state = self.state.lock().await;
        if let Some(existing) = state.redeliveries.get(&(pipeline.to_owned(), partition)) {
            return Err(ParkError::RedeliveryPending {
                pipeline: pipeline.into(),
                partition,
                seq: existing.seq,
            });
        }
        state.redeliveries.insert(
            (pipeline.to_owned(), partition),
            PendingRedelivery {
                partition,
                seq,
                epoch,
                ids: ids.to_vec(),
            },
        );
        Ok(())
    }

    async fn pending_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        let state = self.state.lock().await;
        Ok(state
            .redeliveries
            .get(&(pipeline.to_owned(), partition))
            .cloned())
    }

    async fn finish_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        let mut state = self.state.lock().await;
        let key = (pipeline.to_owned(), partition);
        if state
            .redeliveries
            .get(&key)
            .is_none_or(|r| r.seq != seq || r.epoch != epoch)
        {
            return Ok(0);
        }
        let record = state.redeliveries.remove(&key).expect("checked above");
        let mut deleted = 0;
        for id in record.ids {
            // Entries of another pipeline or partition are never this record's.
            let ours = state
                .entries
                .get(&id)
                .is_some_and(|e| e.pipeline == pipeline && e.partition == partition);
            if ours && state.entries.remove(&id).is_some() {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    async fn abandon_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        // Held until the write is done: checked and written atomically (lock order: log, then
        // parking).
        let _fenced = self.check_fence(fence).await?;
        let mut state = self.state.lock().await;
        let key = (pipeline.to_owned(), partition);
        if state
            .redeliveries
            .get(&key)
            .is_some_and(|r| r.seq == seq && r.epoch == epoch)
        {
            state.redeliveries.remove(&key);
        }
        Ok(())
    }
}
