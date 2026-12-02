//! A request body that stops when its delivery's fence turns invalid.
//!
//! hyper writes a request on its connection task, not in the caller's future, so dropping
//! `send()` once the write has started does not stop it, and the body hyper polls must be
//! `'static` while the fence is borrowed from the caller. So the body owns the serialized bytes
//! and, before yielding each [`CHUNK`] (the last included), asks the caller's future, which holds
//! the fence, through a rendezvous channel; the caller answers with
//! [`DeliveryFence::is_valid`] at that moment. An invalid fence, or a caller that is gone (its
//! future dropped, e.g. by the worker's lease race), makes the body fail, and hyper aborts the
//! request mid-body. The request carries an exact `content-length`, so the receiver sees a body
//! shorter than announced and never a complete request.

use std::fmt;

use bytes::Bytes;
use futures::channel::{mpsc, oneshot};
use futures::{SinkExt, StreamExt};
use walle_core::sink::DeliveryFence;

/// Body bytes released per fence check.
pub(crate) const CHUNK: usize = 64 * 1024;

/// The body failed because its delivery may no longer write.
#[derive(Debug)]
pub(crate) struct FenceLost;

impl fmt::Display for FenceLost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the delivery fence is no longer valid")
    }
}

impl std::error::Error for FenceLost {}

/// The caller's end: answers the body's requests for the next chunk.
pub(crate) struct Approvals(mpsc::Receiver<oneshot::Sender<bool>>);

impl Approvals {
    /// Answers every request with `fence.is_valid()`; ends when the body is gone.
    pub(crate) async fn answer(mut self, fence: &dyn DeliveryFence) {
        while let Some(reply) = self.0.next().await {
            let _ = reply.send(fence.is_valid());
        }
    }
}

/// A body yielding `bytes` in [`CHUNK`]s, each only once [`Approvals::answer`] approved it.
pub(crate) fn body(bytes: Bytes) -> (reqwest::Body, Approvals) {
    let (chunks, approvals) = chunks(bytes);
    (reqwest::Body::wrap_stream(chunks), approvals)
}

/// The chunk stream of [`body`]: after an unapproved chunk it yields [`FenceLost`] and ends.
fn chunks(
    bytes: Bytes,
) -> (
    impl futures::Stream<Item = Result<Bytes, FenceLost>> + Send + 'static,
    Approvals,
) {
    // Capacity 0: one request in flight at a time, made when hyper polls for the next chunk.
    let (ask, approvals) = mpsc::channel::<oneshot::Sender<bool>>(0);
    let chunks = futures::stream::unfold(Some((bytes, ask)), |state| async move {
        let (mut rest, mut ask) = state?;
        if rest.is_empty() {
            return None;
        }
        let (reply, approval) = oneshot::channel();
        // A send or receive error means the caller is gone: treat it as a lost fence.
        let approved = ask.send(reply).await.is_ok() && approval.await.unwrap_or(false);
        if !approved {
            return Some((Err(FenceLost), None));
        }
        let chunk = rest.split_to(CHUNK.min(rest.len()));
        Some((Ok(chunk), Some((rest, ask))))
    });
    (chunks, Approvals(approvals))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Valid for the first `n` checks, invalid after; counts the checks.
    struct ValidFor(usize, AtomicUsize);

    impl ValidFor {
        fn new(n: usize) -> Self {
            Self(n, AtomicUsize::new(0))
        }

        fn checks(&self) -> usize {
            self.1.load(Ordering::SeqCst)
        }
    }

    impl DeliveryFence for ValidFor {
        fn is_valid(&self) -> bool {
            self.1.fetch_add(1, Ordering::SeqCst) < self.0
        }
    }

    /// Every item of the chunk stream of `bytes`, answered by `fence`.
    async fn drain(bytes: Bytes, fence: &ValidFor) -> Vec<Result<usize, String>> {
        let (stream, approvals) = chunks(bytes);
        let (items, ()) = futures::join!(
            stream
                .map(|r| r.map(|c| c.len()).map_err(|e| e.to_string()))
                .collect::<Vec<_>>(),
            approvals.answer(fence)
        );
        items
    }

    #[tokio::test]
    async fn every_chunk_is_checked_the_last_included() {
        let bytes = Bytes::from(vec![7u8; 2 * CHUNK + 1]);
        let fence = ValidFor::new(usize::MAX);
        let items = drain(bytes.clone(), &fence).await;
        assert_eq!(items, [Ok(CHUNK), Ok(CHUNK), Ok(1)]);
        assert_eq!(fence.checks(), 3, "one check per chunk");

        // Invalid at the last chunk: the chunks before it, then the error, then the end.
        let fence = ValidFor::new(2);
        let items = drain(bytes, &fence).await;
        assert_eq!(
            items,
            [
                Ok(CHUNK),
                Ok(CHUNK),
                Err("the delivery fence is no longer valid".into())
            ]
        );
        assert_eq!(fence.checks(), 3);
    }

    #[tokio::test]
    async fn invalid_at_the_first_chunk_yields_nothing() {
        let fence = ValidFor::new(0);
        let items = drain(Bytes::from_static(b"{}"), &fence).await;
        assert_eq!(items, [Err("the delivery fence is no longer valid".into())]);
    }

    #[tokio::test]
    async fn a_gone_caller_fails_the_stream() {
        let (stream, approvals) = chunks(Bytes::from_static(b"{}"));
        drop(approvals);
        let items: Vec<_> = stream.map(|r| r.is_ok()).collect().await;
        assert_eq!(items, [false]);
    }
}
