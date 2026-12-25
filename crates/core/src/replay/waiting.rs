//! Why a replay that has not ended does not move.
//!
//! Its runner stores the reasons that only it knows ([`WaitReason::is_stored`]), when they change,
//! and clears them when work goes on and when its run ends; a claim and an end clear them too. One
//! that outlived its runner, which died, is recognised by whoever shows it: nobody runs the replay
//! at that epoch any more. The other reasons are not stored but read from what causes them (the
//! pipeline's control row, the other replays, the live instances), so they cannot be stale.

use std::fmt;

use serde::{Deserialize, Serialize};

/// What a replay waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    /// Its pipeline is paused.
    Paused,
    /// The sink fails, or does not answer.
    Sink,
    /// An enrichment lookup fails, or does not answer.
    Lookup,
    /// A Python call does not finish.
    Python,
    /// The log cannot be read or written.
    Log,
    /// Something that is needed to prepare its run is away.
    Setup,
    /// As many replays of its pipeline run as may at once.
    MaxRunning,
    /// No live instance can run it.
    NoInstance,
}

impl WaitReason {
    /// Whether the runner stores it.
    pub fn is_stored(self) -> bool {
        match self {
            Self::Sink | Self::Lookup | Self::Python | Self::Log | Self::Setup => true,
            Self::Paused | Self::MaxRunning | Self::NoInstance => false,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Paused => "paused",
            Self::Sink => "sink",
            Self::Lookup => "lookup",
            Self::Python => "python",
            Self::Log => "log",
            Self::Setup => "setup",
            Self::MaxRunning => "max_running",
            Self::NoInstance => "no_instance",
        }
    }
}

impl fmt::Display for WaitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a replay waits, and since when. It holds no message of a sink, a lookup or a function:
/// those can quote row data, and are in walle's log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Waiting {
    pub reason: WaitReason,
    /// Unix microseconds.
    pub since: i64,
    /// How often in a row it was tried in vain; `None` when nothing was, or while a first call has
    /// not returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u32>,
    /// The partition that waits, when it is one's: the one that has waited longest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<u32>,
    /// The sink's kind and the class and status of the error, in walle's words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl Waiting {
    /// The reason in full: the API, the CLI and the UI all show this text.
    pub fn message(&self) -> String {
        let failing = self.attempts.is_some();
        let text = match (self.reason, failing) {
            (WaitReason::Paused, _) => {
                "its pipeline is paused: it goes on when the pipeline is resumed"
            }
            (WaitReason::Sink, true) => {
                "the sink does not take its changes: they are sent again until it does"
            }
            (WaitReason::Sink, false) => "the sink has not answered yet",
            (WaitReason::Lookup, true) => {
                "an enrichment lookup fails: it is repeated until it succeeds"
            }
            (WaitReason::Lookup, false) => "an enrichment lookup has not answered yet",
            (WaitReason::Python, true) => "a Python call does not finish in time: it is repeated",
            (WaitReason::Python, false) => "a Python call has not returned yet",
            (WaitReason::Log, _) => "walle's log cannot be read or written: it is tried again",
            (WaitReason::Setup, _) => {
                "its run cannot be prepared, because something it needs is away: it is tried again"
            }
            (WaitReason::MaxRunning, _) => {
                "as many replays of its pipeline run as may at once (log.replay.max_running): it \
                 starts when one of them ends"
            }
            (WaitReason::NoInstance, _) => {
                "no running instance can deliver it: that takes the worker role, and its pipeline \
                 and target in the config"
            }
        };
        let mut about = Vec::new();
        about.extend(self.partition.map(|p| format!("partition {p}")));
        about.extend(self.detail.clone());
        match about.is_empty() {
            true => text.to_owned(),
            false => format!("{text} ({})", about.join(", ")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_says_what_waits_and_whether_it_is_tried_again() {
        let mut waiting = Waiting {
            reason: WaitReason::Sink,
            since: 0,
            attempts: Some(3),
            partition: Some(2),
            detail: Some("webhook, retryable, status 503".into()),
        };
        assert_eq!(
            waiting.message(),
            "the sink does not take its changes: they are sent again until it does (partition 2, \
             webhook, retryable, status 503)"
        );
        waiting.attempts = None;
        waiting.detail = None;
        assert_eq!(
            waiting.message(),
            "the sink has not answered yet (partition 2)"
        );
    }

    #[test]
    fn it_is_stored_by_its_names() {
        let paused = Waiting {
            reason: WaitReason::NoInstance,
            since: 7,
            attempts: None,
            partition: None,
            detail: None,
        };
        let stored = serde_json::to_value(&paused).unwrap();
        assert_eq!(
            stored,
            serde_json::json!({ "reason": "no_instance", "since": 7 })
        );
        assert_eq!(serde_json::from_value::<Waiting>(stored).unwrap(), paused);
        assert_eq!(paused.reason.as_str(), "no_instance");
    }
}
