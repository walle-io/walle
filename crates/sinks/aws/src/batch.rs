//! The mechanics both sinks share: one wave-sender request is split by target, sent with the
//! in-sink retry, and its response is mapped back to one result per change.

use std::collections::HashMap;
use std::future::Future;

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use tokio::sync::Semaphore;
use walle_core::Change;
use walle_core::group_key::key_token;
use walle_core::sink::waves::FENCE_LOST_NOT_SENT;
use walle_core::sink::{DeliveryFence, SinkError};
use walle_telemetry::SinkRequestMetrics;

use crate::body::valid_group_id;
use crate::classify::{classify_entry, index_of_entry_id};
use crate::logging::ErrorLog;
use crate::retry::{RequestError, with_retries};

/// The result of each change of a request, by batch index.
pub(crate) type EntryResults = Vec<(usize, Result<(), SinkError>)>;

/// One entry of a response's `Failed` list.
pub(crate) struct EntryFailure<'a> {
    pub id: &'a str,
    pub code: &'a str,
    pub message: Option<&'a str>,
    pub sender_fault: bool,
}

/// Everything one batch request needs besides the SDK call.
pub(crate) struct RequestContext<'a> {
    pub kind: &'static str,
    pub metrics: &'a SinkRequestMetrics,
    pub log: &'a ErrorLog,
    /// Attempts per request (`max_attempts`).
    pub attempts: u32,
    /// One permit per request in flight.
    pub in_flight: &'a Semaphore,
    pub fence: Option<&'a dyn DeliveryFence>,
    /// The number of changes in the whole delivery (bounds the entry ids).
    pub batch_len: usize,
}

impl RequestContext<'_> {
    /// Send one batch request for the changes at `indexes`: wait for a permit, run `call` with the
    /// in-sink retry (the fence is checked before each retry), log what an operator must fix, and
    /// map the outcome. `on_response` maps a response to one result per index.
    pub(crate) async fn send<T, E, F, Fut>(
        &self,
        indexes: &[usize],
        mut call: F,
        on_response: impl FnOnce(&Self, &[usize], &T) -> EntryResults,
    ) -> EntryResults
    where
        E: ProvideErrorMetadata + std::error::Error + 'static,
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, SdkError<E, HttpResponse>>>,
    {
        let _permit = self.in_flight.acquire().await.expect("never closed");
        // The wave checked the fence before handing this request over, but this sub-request may
        // have waited for a permit since: `with_retries` only checks before a retry.
        if self.fence.is_some_and(|f| !f.is_valid()) {
            return indexes
                .iter()
                .map(|&i| (i, Err(SinkError::retryable(FENCE_LOST_NOT_SENT))))
                .collect();
        }
        let result = with_retries(self.attempts, self.fence, self.metrics, self.kind, || {
            let attempt = call();
            async move {
                let result = attempt.await;
                if let Err(e) = &result {
                    self.log.request_error(e);
                }
                result
            }
        })
        .await;
        match result {
            Ok(response) => on_response(self, indexes, &response),
            Err(RequestError::Fenced) => indexes
                .iter()
                .map(|&i| (i, Err(SinkError::retryable(FENCE_LOST_NOT_SENT))))
                .collect(),
            Err(RequestError::Failed(e)) => indexes.iter().map(|&i| (i, Err(e.clone()))).collect(),
        }
    }

    /// One result per index of the request, from the response's `Successful` ids and `Failed`
    /// entries. An entry in neither is `Retryable`.
    pub(crate) fn entry_results<'a>(
        &self,
        indexes: &[usize],
        successful: impl IntoIterator<Item = &'a str>,
        failed: impl IntoIterator<Item = EntryFailure<'a>>,
    ) -> EntryResults {
        let kind = self.kind;
        let mut results: HashMap<usize, Result<(), SinkError>> = HashMap::new();
        for id in successful {
            if let Some(i) = index_of_entry_id(id, self.batch_len) {
                results.insert(i, Ok(()));
            }
        }
        for f in failed {
            let Some(i) = index_of_entry_id(f.id, self.batch_len) else {
                continue;
            };
            let message = format!(
                "{kind}: {}: {}",
                f.code,
                f.message.unwrap_or("the entry was refused")
            );
            self.log.entry_failure(f.code, &message);
            results.insert(
                i,
                Err(SinkError {
                    class: classify_entry(f.code, f.sender_fault),
                    message,
                    status: None,
                }),
            );
        }
        indexes
            .iter()
            .map(|&i| {
                let result = results.remove(&i).unwrap_or_else(|| {
                    Err(SinkError::retryable(format!(
                        "{kind}: the response has no result for this entry"
                    )))
                });
                (i, result)
            })
            .collect()
    }
}

/// The entries of one target, with their batch indexes.
pub(crate) type TargetEntries<T, E> = (T, Vec<(usize, E)>);

/// Group a request's `(index, target, entry)` triples by target, in order of first appearance, so
/// that no request mixes targets.
pub(crate) fn split_by_target<T: PartialEq, E>(
    request: impl IntoIterator<Item = (usize, T, E)>,
) -> Vec<TargetEntries<T, E>> {
    let mut by_target: Vec<TargetEntries<T, E>> = Vec::new();
    for (index, target, entry) in request {
        match by_target.iter_mut().find(|(t, _)| *t == target) {
            Some((_, entries)) => entries.push((index, entry)),
            None => by_target.push((target, vec![(index, entry)])),
        }
    }
    by_target
}

/// `MessageGroupId` of a change: the route's `message_group_id` (checked), else on a FIFO target
/// the change's key token, else none.
pub(crate) fn group_id(
    c: &Change,
    route_group: Option<&str>,
    fifo: bool,
) -> Result<Option<String>, SinkError> {
    match route_group {
        Some(g) if !valid_group_id(g) => Err(SinkError::fatal(format!(
            "route message_group_id {g:?} must be 1 to 128 characters of letters, digits and \
             punctuation"
        ))),
        Some(g) => Ok(Some(g.to_owned())),
        None => Ok(fifo.then(|| key_token(c))),
    }
}

/// A message over `max` bytes (body and attributes) can never be accepted: `Fatal`.
pub(crate) fn check_size(bytes: usize, max: usize) -> Result<(), SinkError> {
    if bytes > max {
        return Err(SinkError::fatal(format!(
            "the message is {bytes} bytes (body and attributes), over max_message_bytes ({max})"
        )));
    }
    Ok(())
}

/// A routed `target` (queue URL or topic ARN) in a region other than the client's is `Fatal`: the
/// one regional client cannot reach it, and it would fail as a missing target forever. `routed`
/// is the target's region, `None` when it has none (a custom endpoint): not checked.
pub(crate) fn check_same_region(
    routed: Option<&str>,
    client: Option<&str>,
    what: &str,
) -> Result<(), SinkError> {
    if let (Some(routed), Some(client)) = (routed, client)
        && routed != client
    {
        return Err(SinkError::fatal(format!(
            "route {what} is in region {routed}, but the sink's client is in {client}; one sink \
             sends to one region"
        )));
    }
    Ok(())
}

/// Helpers for the size tests of both sinks.
#[cfg(test)]
pub(crate) mod test_support {
    use walle_core::sink::Fencing;
    use walle_core::{Change, Row, Value};
    use walle_testkit::change;

    use crate::attrs::{attributes_bytes, walle_attributes};
    use crate::body::json_body;

    fn with_text(n: usize) -> Change {
        let mut c = change("src", 1, 1);
        c.after = Some(Row(vec![Value::Int(1), Value::Text("x".repeat(n))]));
        c
    }

    /// What the message of `c` counts as, as the sinks count it (no fencing, no route).
    pub(crate) fn message_size(c: &Change) -> usize {
        let fencing: Option<Fencing<'_>> = None;
        json_body(c, None).unwrap().len() + attributes_bytes(&walle_attributes(c, fencing, None))
    }

    /// Two changes of key 1: one whose message is exactly `limit` bytes, one a byte more. The
    /// body alone of the larger fits the limit, so only the attributes push it over.
    pub(crate) fn at_and_over(limit: usize) -> (Change, Change) {
        let base = message_size(&with_text(0));
        let exact = with_text(limit - base);
        let over = with_text(limit - base + 1);
        assert_eq!(message_size(&exact), limit);
        assert_eq!(message_size(&over), limit + 1);
        assert!(json_body(&over, None).unwrap().len() < limit);
        (exact, over)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_keeps_order_and_separates_targets() {
        let split = split_by_target([(0, "a", 'x'), (1, "b", 'y'), (2, "a", 'z'), (3, "c", 'w')]);
        assert_eq!(
            split,
            vec![
                ("a", vec![(0, 'x'), (2, 'z')]),
                ("b", vec![(1, 'y')]),
                ("c", vec![(3, 'w')]),
            ]
        );
    }

    #[test]
    fn size_and_region_checks_name_both_sides() {
        assert!(check_size(1024, 1024).is_ok());
        let e = check_size(1025, 1024).unwrap_err().message;
        assert!(e.contains("1025") && e.contains("1024"), "{e}");
        assert!(check_same_region(None, Some("us-east-1"), "x").is_ok());
        assert!(check_same_region(Some("a-b-1"), Some("a-b-1"), "x").is_ok());
        let e = check_same_region(Some("eu-west-1"), Some("us-east-1"), "topic_arn")
            .unwrap_err()
            .message;
        assert!(e.contains("eu-west-1") && e.contains("us-east-1"), "{e}");
    }
}
