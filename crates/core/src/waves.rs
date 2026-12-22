//! Batch delivery in waves, for sinks with a batch API (SQS `SendMessageBatch`, SNS
//! `PublishBatch`, a Redis pipeline) and no per-key order of their own across requests.
//!
//! Wave *n* holds, for each group key ([`Change::group_key`]) in batch order, its *n*-th change,
//! unless an earlier change of the key failed. Its changes are packed into requests, the requests
//! go out concurrently, and wave *n + 1* starts once every request of wave *n* has settled. Two
//! changes of one key are never in flight together, so a partial failure can never leave a later
//! change stored ahead of an earlier one. The cost: a key with *k* changes in a batch takes *k*
//! rounds, as with the Kafka and NATS sinks.

use std::collections::{HashMap, HashSet};
use std::future::Future;

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;

use crate::Change;
use crate::sink::{BatchOutcome, Delivery, DeliveryFence, EARLIER_KEY_FAILED, Fencing, SinkError};

/// Reported for changes not sent because the delivery fence became invalid first.
pub const FENCE_LOST_NOT_SENT: &str =
    "not sent: the delivery fence is no longer valid (the partition lease was lost)";

/// Reported for a change its request's `send` returned no result for (a sink bug).
const MISSING_RESULT: &str = "not delivered: the sink returned no result for this change (a bug)";

/// How the changes of one wave are packed and sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaveLimits {
    /// The most entries in one request (0 counts as 1).
    pub max_entries: usize,
    /// The most bytes in one request, by [`WaveSender::entry_bytes`]. One entry above it is a
    /// request of its own.
    pub max_request_bytes: usize,
    /// The most requests outstanding at once (0 counts as 1).
    pub max_in_flight: usize,
}

/// A sink's half of [`deliver_in_waves`]: how one change becomes an entry and how one request of
/// entries is sent.
pub trait WaveSender: Sync {
    /// One change, ready to send.
    type Entry: Send;

    /// The entry for the change at `index` of the batch, with `fencing` for a fenced delivery.
    /// An error fails that change alone and stops its key; it is also how a sink rejects a change
    /// that can never fit in a request.
    fn entry(
        &self,
        index: usize,
        change: &Change,
        fencing: Option<Fencing<'_>>,
    ) -> Result<Self::Entry, SinkError>;

    /// The size `e` adds to a request, in the unit of [`WaveLimits::max_request_bytes`].
    fn entry_bytes(&self, e: &Self::Entry) -> usize;

    /// Send one request. Returns one result per entry it was given, by index, in any order; a
    /// whole-request failure is that error for every entry. `fence` is the delivery's fence, for
    /// re-checking between attempts of an in-sink retry; it was valid when the request was handed
    /// over.
    fn send(
        &self,
        request: Vec<(usize, Self::Entry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> impl Future<Output = Vec<(usize, Result<(), SinkError>)>> + Send;
}

/// Deliver `batch` through `sender` in waves (see the module docs). One outcome per change, in
/// batch order.
///
/// - Wave *n* takes, for each key in batch order, its next change not decided yet, unless the key
///   failed. A change whose entry or send fails stops its key: its later changes are not sent and
///   are `Retryable` ([`EARLIER_KEY_FAILED`]).
/// - Entries are packed greedily in batch order into requests of at most `max_entries` entries
///   and `max_request_bytes` bytes, and at most `max_in_flight` requests are outstanding.
/// - **Fencing.** With `delivery`, each entry gets its change's [`Fencing`], and the fence is
///   checked immediately before each request is handed to `send`. The first invalid answer marks
///   that request, every request of the wave not sent yet and every later wave `Retryable`
///   ([`FENCE_LOST_NOT_SENT`]); requests already sent keep their real results. Once the fence is
///   lost, every change not sent yet gets [`FENCE_LOST_NOT_SENT`], even one whose key had already
///   failed.
pub async fn deliver_in_waves<S: WaveSender>(
    sender: &S,
    batch: &[Change],
    limits: WaveLimits,
    delivery: Option<Delivery<'_>>,
) -> BatchOutcome {
    let mut run = Run {
        keys: batch.iter().map(Change::group_key).collect(),
        outcomes: vec![None; batch.len()],
        failed: HashSet::new(),
        fence_lost: false,
    };
    let fence = delivery.map(|d| d.fence);
    for wave in waves(&run.keys) {
        if run.fence_lost {
            for index in wave {
                run.outcomes[index] = Some(Err(SinkError::retryable(FENCE_LOST_NOT_SENT)));
            }
            continue;
        }
        let mut entries = Vec::with_capacity(wave.len());
        for index in wave {
            if run.failed.contains(&run.keys[index]) {
                run.outcomes[index] = Some(Err(SinkError::retryable(EARLIER_KEY_FAILED)));
                continue;
            }
            let fencing = delivery.map(|d| d.fencing(index, &batch[index]));
            match sender.entry(index, &batch[index], fencing) {
                Ok(entry) => entries.push((index, entry)),
                Err(e) => run.record(index, Err(e)),
            }
        }
        let requests = pack(sender, entries, limits);
        run.send_wave(sender, requests, limits.max_in_flight.max(1), fence)
            .await;
    }
    run.outcomes
        .into_iter()
        .map(|o| o.expect("every change has an outcome"))
        .collect()
}

/// The indexes of each wave, each in batch order: wave *n* holds the *n*-th change of every key.
fn waves(keys: &[Bytes]) -> Vec<Vec<usize>> {
    let mut seen: HashMap<&Bytes, usize> = HashMap::new();
    let mut waves: Vec<Vec<usize>> = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let round = seen.entry(key).or_insert(0);
        if *round == waves.len() {
            waves.push(Vec::new());
        }
        waves[*round].push(index);
        *round += 1;
    }
    waves
}

/// Pack `entries` greedily, in order, into requests within `limits`.
fn pack<S: WaveSender>(
    sender: &S,
    entries: Vec<(usize, S::Entry)>,
    limits: WaveLimits,
) -> Vec<Vec<(usize, S::Entry)>> {
    let max_entries = limits.max_entries.max(1);
    let mut requests = Vec::new();
    let mut current: Vec<(usize, S::Entry)> = Vec::new();
    let mut current_bytes: usize = 0;
    for (index, entry) in entries {
        let bytes = sender.entry_bytes(&entry);
        if !current.is_empty()
            && (current.len() >= max_entries
                || current_bytes.saturating_add(bytes) > limits.max_request_bytes)
        {
            requests.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current.push((index, entry));
        current_bytes = current_bytes.saturating_add(bytes);
    }
    if !current.is_empty() {
        requests.push(current);
    }
    requests
}

/// What [`WaveSender::send`] returns: a result per entry, by index.
type RequestResults = Vec<(usize, Result<(), SinkError>)>;

/// The outcome of each index of a sent request, in `sent` order, from what `send` returned. An
/// index without a result is `Retryable` ([`MISSING_RESULT`]). The flag is `false` when the
/// results were not exactly one per sent index.
fn request_outcomes(sent: &[usize], results: RequestResults) -> (RequestResults, bool) {
    let mut complete = results.len() == sent.len();
    let mut by_index = HashMap::with_capacity(results.len());
    for (index, result) in results {
        by_index.entry(index).or_insert(result);
    }
    let outcomes = sent
        .iter()
        .map(|&index| {
            let result = by_index.remove(&index).unwrap_or_else(|| {
                complete = false;
                Err(SinkError::retryable(MISSING_RESULT))
            });
            (index, result)
        })
        .collect();
    (outcomes, complete && by_index.is_empty())
}

/// The state of one [`deliver_in_waves`].
struct Run {
    /// `group_key()` of each change.
    keys: Vec<Bytes>,
    outcomes: Vec<Option<Result<(), SinkError>>>,
    /// Keys with a failed change: nothing more of them is sent.
    failed: HashSet<Bytes>,
    /// The delivery fence was found invalid: nothing more of the batch is sent.
    fence_lost: bool,
}

impl Run {
    fn record(&mut self, index: usize, result: Result<(), SinkError>) {
        if result.is_err() {
            self.failed.insert(self.keys[index].clone());
        }
        self.outcomes[index] = Some(result);
    }

    fn settle(&mut self, sent: &[usize], results: RequestResults) {
        let (outcomes, complete) = request_outcomes(sent, results);
        debug_assert!(
            complete,
            "WaveSender::send must return exactly one result per entry it was given"
        );
        for (index, result) in outcomes {
            self.record(index, result);
        }
    }

    /// Send the requests of one wave, at most `max_in_flight` at once, and wait for all of them.
    async fn send_wave<S: WaveSender>(
        &mut self,
        sender: &S,
        requests: Vec<Vec<(usize, S::Entry)>>,
        max_in_flight: usize,
        fence: Option<&dyn DeliveryFence>,
    ) {
        let mut in_flight = FuturesUnordered::new();
        let mut pending = requests.into_iter();
        while let Some(request) = pending.next() {
            while in_flight.len() >= max_in_flight {
                let (sent, results): (Vec<usize>, _) =
                    in_flight.next().await.expect("window is not empty");
                self.settle(&sent, results);
            }
            if fence.is_some_and(|f| !f.is_valid()) {
                self.fence_lost = true;
                for (index, _) in request.into_iter().chain(pending.by_ref().flatten()) {
                    self.outcomes[index] = Some(Err(SinkError::retryable(FENCE_LOST_NOT_SENT)));
                }
                break;
            }
            let sent: Vec<usize> = request.iter().map(|(index, _)| *index).collect();
            let response = sender.send(request, fence);
            in_flight.push(async move { (sent, response.await) });
        }
        while let Some((sent, results)) = in_flight.next().await {
            self.settle(&sent, results);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;
    use crate::group_key::test_change;
    use crate::sink::{AlwaysValid, ErrorClass};

    /// A change of group key `key`; `lsn` tells the changes of one key apart.
    fn ch(key: i64, lsn: u64) -> Change {
        test_change("main", lsn, key)
    }

    /// A batch with one change per key in `keys`, in that order.
    fn batch_of(keys: &[i64]) -> Vec<Change> {
        keys.iter()
            .zip(1..)
            .map(|(&key, lsn)| ch(key, lsn))
            .collect()
    }

    fn limits(max_entries: usize, max_request_bytes: usize, max_in_flight: usize) -> WaveLimits {
        WaveLimits {
            max_entries,
            max_request_bytes,
            max_in_flight,
        }
    }

    const ROOMY: WaveLimits = WaveLimits {
        max_entries: 100,
        max_request_bytes: 1 << 20,
        max_in_flight: 4,
    };

    /// A fence the test (or the fake sender) can turn invalid.
    struct Flag(AtomicBool);

    impl Flag {
        fn valid() -> Arc<Flag> {
            Arc::new(Flag(AtomicBool::new(true)))
        }
    }

    impl DeliveryFence for Flag {
        fn is_valid(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }

    /// What a `Fencing` held, owned.
    type SeenFencing = (String, u32, u64, Option<u64>);

    /// A scripted sender: results per index (default `Ok`), returned in reverse order.
    #[derive(Default)]
    struct Fake {
        results: HashMap<usize, SinkError>,
        entry_errors: HashMap<usize, SinkError>,
        /// Entry sizes in bytes (default 1).
        sizes: HashMap<usize, usize>,
        /// A whole-request error by request number (1-based, in `send` order).
        request_errors: HashMap<usize, SinkError>,
        /// Indexes `send` returns no result for (a sink bug).
        dropped: HashSet<usize>,
        delay: Option<Duration>,
        /// Turn the fence invalid when request number `n` is handed to `send`.
        invalidate_after: Option<(usize, Arc<Flag>)>,
        /// The indexes of each request, in `send` order.
        requests: Mutex<Vec<Vec<usize>>>,
        /// Each `entry` call: its index and fencing.
        entries: Mutex<Vec<(usize, Option<SeenFencing>)>>,
        /// The address of the fence each `send` got.
        fences: Mutex<Vec<Option<usize>>>,
        active: Arc<AtomicUsize>,
        peak: AtomicUsize,
        /// The sends outstanding when each request was handed over, in `send` order.
        active_at_handover: Mutex<Vec<usize>>,
    }

    struct Entry {
        index: usize,
        bytes: usize,
    }

    impl Fake {
        fn requests(&self) -> Vec<Vec<usize>> {
            self.requests.lock().unwrap().clone()
        }

        fn entry_indexes(&self) -> Vec<usize> {
            self.entries.lock().unwrap().iter().map(|e| e.0).collect()
        }
    }

    impl WaveSender for Fake {
        type Entry = Entry;

        fn entry(
            &self,
            index: usize,
            _change: &Change,
            fencing: Option<Fencing<'_>>,
        ) -> Result<Entry, SinkError> {
            let seen = fencing.map(|f| (f.pipeline.to_owned(), f.partition, f.epoch, f.offset));
            self.entries.lock().unwrap().push((index, seen));
            if let Some(e) = self.entry_errors.get(&index) {
                return Err(e.clone());
            }
            Ok(Entry {
                index,
                bytes: self.sizes.get(&index).copied().unwrap_or(1),
            })
        }

        fn entry_bytes(&self, e: &Entry) -> usize {
            e.bytes
        }

        fn send(
            &self,
            request: Vec<(usize, Entry)>,
            fence: Option<&dyn DeliveryFence>,
        ) -> impl Future<Output = Vec<(usize, Result<(), SinkError>)>> + Send {
            // Everything but the wait happens when the request is handed over, so the order of
            // requests and fence changes is deterministic.
            let number = {
                let mut requests = self.requests.lock().unwrap();
                requests.push(
                    request
                        .iter()
                        .map(|(i, e)| {
                            assert_eq!(*i, e.index);
                            *i
                        })
                        .collect(),
                );
                requests.len()
            };
            self.fences.lock().unwrap().push(fence.map(address));
            if let Some((n, flag)) = &self.invalidate_after
                && *n == number
            {
                flag.0.store(false, Ordering::SeqCst);
            }
            let before = self.active.fetch_add(1, Ordering::SeqCst);
            self.active_at_handover.lock().unwrap().push(before);
            let now = before + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            let mut results: Vec<_> = request
                .iter()
                .filter(|(i, _)| !self.dropped.contains(i))
                .map(|(i, _)| {
                    let result = match (self.request_errors.get(&number), self.results.get(i)) {
                        (Some(e), _) | (None, Some(e)) => Err(e.clone()),
                        (None, None) => Ok(()),
                    };
                    (*i, result)
                })
                .collect();
            results.reverse();
            let delay = self.delay;
            let active = self.active.clone();
            async move {
                if let Some(d) = delay {
                    tokio::time::sleep(d).await;
                }
                active.fetch_sub(1, Ordering::SeqCst);
                results
            }
        }
    }

    fn address(fence: &dyn DeliveryFence) -> usize {
        std::ptr::from_ref(fence).cast::<()>() as usize
    }

    fn earlier_key_failed() -> Result<(), SinkError> {
        Err(SinkError::retryable(EARLIER_KEY_FAILED))
    }

    fn fence_lost() -> Result<(), SinkError> {
        Err(SinkError::retryable(FENCE_LOST_NOT_SENT))
    }

    #[tokio::test]
    async fn outcomes_in_batch_order_one_per_change() {
        let fake = Fake {
            results: HashMap::from([(1, SinkError::fatal("e1")), (3, SinkError::retryable("e3"))]),
            ..Fake::default()
        };
        let batch = batch_of(&[1, 2, 3, 4, 5]);
        let got = deliver_in_waves(&fake, &batch, limits(2, 1 << 20, 4), None).await;
        assert_eq!(
            got,
            vec![
                Ok(()),
                Err(SinkError::fatal("e1")),
                Ok(()),
                Err(SinkError::retryable("e3")),
                Ok(()),
            ]
        );
        assert_eq!(fake.requests(), vec![vec![0, 1], vec![2, 3], vec![4]]);
    }

    #[tokio::test]
    async fn one_change_per_key_per_wave() {
        let fake = Fake::default();
        // a1 b1 a2 a3 b2
        let batch = vec![ch(1, 1), ch(2, 2), ch(1, 3), ch(1, 4), ch(2, 5)];
        let got = deliver_in_waves(&fake, &batch, ROOMY, None).await;
        assert_eq!(got, vec![Ok(()); 5]);
        assert_eq!(fake.requests(), vec![vec![0, 1], vec![2, 4], vec![3]]);
    }

    #[tokio::test]
    async fn failed_key_stops() {
        let fake = Fake {
            results: HashMap::from([(0, SinkError::fatal("a1"))]),
            ..Fake::default()
        };
        // a1 b1 a2 b2 a3 b3
        let batch = batch_of(&[1, 2, 1, 2, 1, 2]);
        let got = deliver_in_waves(&fake, &batch, ROOMY, None).await;
        assert_eq!(
            got,
            vec![
                Err(SinkError::fatal("a1")),
                Ok(()),
                earlier_key_failed(),
                Ok(()),
                earlier_key_failed(),
                Ok(()),
            ]
        );
        assert_eq!(fake.requests(), vec![vec![0, 1], vec![3], vec![5]]);
    }

    #[tokio::test]
    async fn entry_error_fails_alone_and_stops_key() {
        let fake = Fake {
            entry_errors: HashMap::from([(0, SinkError::fatal("too large"))]),
            ..Fake::default()
        };
        // a1 b1 a2
        let batch = batch_of(&[1, 2, 1]);
        let got = deliver_in_waves(&fake, &batch, ROOMY, None).await;
        assert_eq!(
            got,
            vec![
                Err(SinkError::fatal("too large")),
                Ok(()),
                earlier_key_failed(),
            ]
        );
        assert_eq!(fake.requests(), vec![vec![1]]);
        assert_eq!(fake.entry_indexes(), vec![0, 1]);
    }

    #[tokio::test]
    async fn packing_respects_entries_and_bytes() {
        let sizes = |requests: Vec<Vec<usize>>| requests.iter().map(Vec::len).collect::<Vec<_>>();

        let fake = Fake::default();
        let keys: Vec<i64> = (0..25).collect();
        let got = deliver_in_waves(&fake, &batch_of(&keys), limits(10, 1 << 20, 4), None).await;
        assert_eq!(got.len(), 25);
        assert_eq!(sizes(fake.requests()), vec![10, 10, 5]);

        // 4 + 4 fits in 10 bytes, a third 4 does not.
        let fake = Fake {
            sizes: (0..5).map(|i| (i, 4)).collect(),
            ..Fake::default()
        };
        deliver_in_waves(&fake, &batch_of(&[0, 1, 2, 3, 4]), limits(10, 10, 4), None).await;
        assert_eq!(fake.requests(), vec![vec![0, 1], vec![2, 3], vec![4]]);

        // An entry above the byte limit is a request of its own.
        let fake = Fake {
            sizes: HashMap::from([(0, 3), (1, 20), (2, 3), (3, 3)]),
            ..Fake::default()
        };
        let got = deliver_in_waves(&fake, &batch_of(&[0, 1, 2, 3]), limits(10, 10, 4), None).await;
        assert_eq!(got, vec![Ok(()); 4]);
        assert_eq!(fake.requests(), vec![vec![0], vec![1], vec![2, 3]]);
    }

    #[tokio::test(start_paused = true)]
    async fn in_flight_bounded() {
        let fake = Fake {
            delay: Some(Duration::from_millis(10)),
            ..Fake::default()
        };
        let keys: Vec<i64> = (0..20).collect();
        let got = deliver_in_waves(&fake, &batch_of(&keys), limits(1, 1 << 20, 3), None).await;
        assert_eq!(got, vec![Ok(()); 20]);
        assert_eq!(fake.requests().len(), 20);
        assert_eq!(fake.peak.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn next_wave_waits_for_the_previous_one() {
        let fake = Fake {
            delay: Some(Duration::from_millis(10)),
            ..Fake::default()
        };
        // Keys 0..4 twice: two waves of four one-entry requests, all four of a wave in flight.
        let batch = batch_of(&[0, 1, 2, 3, 0, 1, 2, 3]);
        let got = deliver_in_waves(&fake, &batch, limits(1, 1 << 20, 4), None).await;
        assert_eq!(got, vec![Ok(()); 8]);
        assert_eq!(fake.requests(), (0..8).map(|i| vec![i]).collect::<Vec<_>>());
        // Wave 0 runs its requests concurrently; wave 1's first request goes out only once
        // every wave 0 send has settled.
        assert_eq!(
            *fake.active_at_handover.lock().unwrap(),
            vec![0, 1, 2, 3, 0, 1, 2, 3]
        );
    }

    #[tokio::test]
    async fn fence_checked_before_each_request() {
        let flag = Flag::valid();
        let fake = Fake {
            results: HashMap::from([(1, SinkError::fatal("kept"))]),
            invalidate_after: Some((2, flag.clone())),
            ..Fake::default()
        };
        // Keys 1..=4 twice: two waves of four one-entry requests.
        let batch = batch_of(&[1, 2, 3, 4, 1, 2, 3, 4]);
        let offsets: Vec<u64> = (0..8).collect();
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &offsets,
            fence: &*flag,
        };
        let got = deliver_in_waves(&fake, &batch, limits(1, 1 << 20, 8), Some(delivery)).await;
        let mut want = vec![Ok(()), Err(SinkError::fatal("kept"))];
        want.extend(std::iter::repeat_n(fence_lost(), 6));
        assert_eq!(got, want);
        assert_eq!(fake.requests(), vec![vec![0], vec![1]]);
        // The later wave is skipped without building its entries.
        assert_eq!(fake.entry_indexes(), vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn whole_request_error_applies_to_its_entries() {
        let fake = Fake {
            request_errors: HashMap::from([(1, SinkError::retryable("connection reset"))]),
            ..Fake::default()
        };
        // a b c a: the first request [a b] fails as a whole.
        let batch = batch_of(&[1, 2, 3, 1]);
        let got = deliver_in_waves(&fake, &batch, limits(2, 1 << 20, 4), None).await;
        assert_eq!(
            got,
            vec![
                Err(SinkError::retryable("connection reset")),
                Err(SinkError::retryable("connection reset")),
                Ok(()),
                earlier_key_failed(),
            ]
        );
        assert_eq!(fake.requests(), vec![vec![0, 1], vec![2]]);
    }

    #[test]
    fn missing_result_for_an_entry_is_retryable() {
        let (outcomes, complete) = request_outcomes(&[3, 5], vec![(5, Ok(()))]);
        assert!(!complete);
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0].0, 3);
        let e = outcomes[0].1.clone().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("no result"), "{}", e.message);
        assert_eq!(outcomes[1], (5, Ok(())));

        // An extra or duplicate result is a sink bug too.
        let (_, complete) = request_outcomes(&[3], vec![(3, Ok(())), (4, Ok(()))]);
        assert!(!complete);
        let (_, complete) = request_outcomes(&[3], vec![(3, Ok(())), (3, Ok(()))]);
        assert!(!complete);
        let (_, complete) = request_outcomes(&[3, 5], vec![(5, Ok(())), (3, Ok(()))]);
        assert!(complete);
    }

    /// In a debug build the missing result trips the `debug_assert`; in a release build the
    /// change is `Retryable`.
    #[tokio::test]
    #[cfg_attr(
        debug_assertions,
        should_panic(expected = "exactly one result per entry")
    )]
    async fn missing_result_from_send_is_retryable_in_release() {
        let fake = Fake {
            dropped: HashSet::from([1]),
            ..Fake::default()
        };
        let got = deliver_in_waves(&fake, &batch_of(&[1, 2]), ROOMY, None).await;
        assert_eq!(got[0], Ok(()));
        assert_eq!(got[1].as_ref().unwrap_err().class, ErrorClass::Retryable);
    }

    #[tokio::test]
    async fn empty_batch_sends_nothing() {
        let fake = Fake::default();
        let got = deliver_in_waves(&fake, &[], ROOMY, None).await;
        assert!(got.is_empty());
        assert!(fake.requests().is_empty());
        assert!(fake.entry_indexes().is_empty());
    }

    #[tokio::test]
    async fn fencing_passed_per_index() {
        let fake = Fake::default();
        let batch = batch_of(&[1, 2, 1]);
        let offsets = [10, 11, 12];
        let delivery = Delivery {
            pipeline: "orders",
            partition: 3,
            epoch: 7,
            offsets: &offsets,
            fence: &AlwaysValid,
        };
        deliver_in_waves(&fake, &batch, ROOMY, Some(delivery)).await;
        let seen = |i: usize| Some(("orders".to_owned(), 3, 7, Some(10 + i as u64)));
        assert_eq!(
            *fake.entries.lock().unwrap(),
            vec![(0, seen(0)), (1, seen(1)), (2, seen(2))]
        );

        let fake = Fake::default();
        deliver_in_waves(&fake, &batch, ROOMY, None).await;
        assert_eq!(
            *fake.entries.lock().unwrap(),
            vec![(0, None), (1, None), (2, None)]
        );
    }

    #[tokio::test]
    async fn send_receives_the_fence() {
        let flag = Flag::valid();
        let fake = Fake::default();
        let batch = batch_of(&[1, 1]);
        let offsets = [0, 1];
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &offsets,
            fence: &*flag,
        };
        deliver_in_waves(&fake, &batch, ROOMY, Some(delivery)).await;
        // Two waves, two requests, each handed the delivery's own fence.
        let own = Some(address(&*flag));
        assert_eq!(*fake.fences.lock().unwrap(), vec![own, own]);

        let fake = Fake::default();
        deliver_in_waves(&fake, &batch, ROOMY, None).await;
        assert_eq!(*fake.fences.lock().unwrap(), vec![None, None]);
    }

    /// Sinks deliver from `async_trait` methods, which need a `Send` future.
    #[test]
    fn deliver_in_waves_is_send() {
        fn assert_send<T: Send>(_: &T) {}
        let fake = Fake::default();
        let batch = batch_of(&[1]);
        let future = deliver_in_waves(&fake, &batch, ROOMY, None);
        assert_send(&future);
    }
}
