//! What the worker does when a sink fails: retry schedule, dead-letter behaviour, parked-store
//! limits. Also the worker's clock and jitter source.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use walle_core::parking::Blocking;

/// How a pipeline handles changes its sink failed to take.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct FailurePolicy {
    pub retry: RetryPolicy,
    pub exhausted: Exhausted,
    pub limits: ParkLimits,
    pub discard: Discard,
}

/// Retry schedule of a parked change (sink delivery retries only; infrastructure errors use
/// [`INFRA_RETRY`]). See [`backoff`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RetryPolicy {
    pub initial: Duration,
    pub max: Duration,
    /// Delivery attempts (the first one included) after which a retrying change goes dead.
    /// `None` retries forever.
    pub max_attempts: Option<u32>,
    /// Relative jitter: each delay is scaled by a uniform factor in `[1 - jitter, 1 + jitter]`.
    pub jitter: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(600),
            max_attempts: None,
            jitter: 0.15,
        }
    }
}

/// Backoff for transient infrastructure errors (log or parking-store backend errors), independent
/// of the sink's [`FailurePolicy::retry`]: 100 ms doubling to 30 s, ±15 % jitter.
pub const INFRA_RETRY: RetryPolicy = RetryPolicy {
    initial: Duration::from_millis(100),
    max: Duration::from_secs(30),
    max_attempts: None,
    jitter: 0.15,
};

/// What a dead change (retries exhausted, or a fatal sink error) means for its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Exhausted {
    /// The dead change keeps blocking its key until an operator retries or removes it.
    #[default]
    Block,
    /// Later changes of the key flow past the dead change.
    Skip,
}

impl Exhausted {
    pub fn blocking(self) -> Blocking {
        match self {
            Self::Block => Blocking::DeadBlocks,
            Self::Skip => Blocking::DeadSkips,
        }
    }
}

/// Bounds on a pipeline's parked store (both statuses together).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParkLimits {
    pub max_messages: u64,
    pub max_bytes: u64,
    /// Changes dead for longer than this are deleted (tombstoned with reason `expired`).
    pub max_age: Option<Duration>,
}

impl Default for ParkLimits {
    fn default() -> Self {
        Self {
            max_messages: 100_000,
            max_bytes: 256 * 1024 * 1024,
            max_age: None,
        }
    }
}

/// What happens when parking would exceed [`ParkLimits`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Discard {
    /// Park nothing more and stop advancing the partition until there is room (backpressure).
    #[default]
    Block,
    /// Delete the pipeline's oldest parked changes to make room (tombstoned `discarded_old`).
    Old,
}

/// Delay before retry `attempt` (≥ 1; 0 counts as 1): `min(max, initial · 2^(attempt-1))`,
/// scaled by `1 + jitter · (2 · unit_random - 1)`. `unit_random` is a uniform draw from `[0, 1)`;
/// `0.5` gives the unjittered delay.
pub fn backoff(policy: &RetryPolicy, attempt: u32, unit_random: f64) -> Duration {
    let doublings = attempt.max(1) - 1;
    let base = 1u32
        .checked_shl(doublings)
        .and_then(|factor| policy.initial.checked_mul(factor))
        .map_or(policy.max, |d| d.min(policy.max));
    let jitter = policy.jitter.clamp(0.0, 1.0);
    if jitter == 0.0 {
        return base;
    }
    let u = unit_random.clamp(0.0, 1.0);
    // Never panics: an unrepresentable product saturates.
    Duration::try_from_secs_f64(base.as_secs_f64() * (1.0 + jitter * (2.0 * u - 1.0)))
        .unwrap_or(Duration::MAX)
}

/// The worker's notion of now, in unix microseconds (what the parking store is given).
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Wall-clock time in unix microseconds.
pub fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_micros()).ok())
            .unwrap_or(0)
    })
}

/// `d` in microseconds, saturating.
pub(crate) fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// Deterministic uniform draws for backoff jitter (SplitMix64).
pub(crate) struct Jitter(u64);

impl Jitter {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// A uniform draw from `[0, 1)`.
    pub(crate) fn next_unit(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        (z >> 11) as f64 / (1u64 << 53) as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_draws_are_in_unit_range_and_seeded() {
        let mut a = Jitter::new(42);
        let mut b = Jitter::new(42);
        for _ in 0..1000 {
            let x = a.next_unit();
            assert!((0.0..1.0).contains(&x));
            assert_eq!(x.to_bits(), b.next_unit().to_bits());
        }
    }

    #[test]
    fn backoff_never_panics_on_extreme_policies() {
        let policy = RetryPolicy {
            initial: Duration::MAX,
            max: Duration::MAX,
            max_attempts: None,
            jitter: 0.15,
        };
        for attempt in [0, 1, 2, 31, 32, 33, u32::MAX] {
            for u in [0.0, 0.5, 0.999_999] {
                let _ = backoff(&policy, attempt, u);
            }
        }
        let tiny = RetryPolicy {
            initial: Duration::from_nanos(1),
            max: Duration::MAX,
            ..policy
        };
        let _ = backoff(&tiny, u32::MAX, 1.0);
    }

    #[test]
    fn exhausted_maps_to_blocking() {
        assert_eq!(Exhausted::Block.blocking(), Blocking::DeadBlocks);
        assert_eq!(Exhausted::Skip.blocking(), Blocking::DeadSkips);
    }
}
