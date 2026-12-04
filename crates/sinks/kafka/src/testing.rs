//! Test helpers (feature `testing`): create topics, read them back, inspect open transactions and
//! plant group offsets. They panic on errors.

use std::collections::BTreeSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::{Offset, TopicPartitionList};

/// One record read back from a topic.
#[derive(Debug, Clone, PartialEq)]
pub struct Received {
    pub partition: i32,
    pub offset: i64,
    pub key: Vec<u8>,
    pub value: serde_json::Value,
    pub headers: Vec<(String, Vec<u8>)>,
}

impl Received {
    /// The value of header `name`, if present.
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_slice())
    }
}

/// Create `topic` with `partitions` partitions and replication factor 1.
///
/// # Panics
/// If the topic cannot be created.
pub async fn create_topic(bootstrap: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("kafka admin client");
    let results = admin
        .create_topics(
            &[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(10))),
        )
        .await
        .unwrap_or_else(|e| panic!("create topic {topic}: {e}"));
    for result in results {
        if let Err((name, code)) = result {
            panic!("create topic {name}: {code}");
        }
    }
}

/// Read `topic` from the earliest offset of every partition (`read_committed`) until `expect`
/// records are read or `timeout` passes, and return what was read in arrival order (per
/// partition in offset order).
///
/// # Panics
/// If the consumer cannot be created or the topic's metadata never appears.
pub async fn read_topic(
    bootstrap: &str,
    topic: &str,
    expect: usize,
    timeout: Duration,
) -> Vec<Received> {
    let bootstrap = bootstrap.to_owned();
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        read_blocking(&bootstrap, &topic, expect, timeout, READ_COMMITTED)
    })
    .await
    .expect("read_topic task")
}

/// Like [`read_topic`], with `read_uncommitted`: also returns records of open and aborted
/// transactions.
///
/// # Panics
/// If the consumer cannot be created or the topic's metadata never appears.
pub async fn read_topic_uncommitted(
    bootstrap: &str,
    topic: &str,
    expect: usize,
    timeout: Duration,
) -> Vec<Received> {
    let bootstrap = bootstrap.to_owned();
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        read_blocking(&bootstrap, &topic, expect, timeout, READ_UNCOMMITTED)
    })
    .await
    .expect("read_topic_uncommitted task")
}

/// Every committed record of `topic`, read until each partition reports its end (its last
/// stable offset, with `read_committed`). Unlike [`read_topic`] with `usize::MAX`, which returns
/// whatever it read when `timeout` ends, this read is complete or it panics. Use it once nothing
/// writes to the topic any more.
///
/// # Panics
/// If the consumer cannot be created, the topic's metadata never appears, or some partition has
/// not reached its end within `timeout`.
pub async fn read_topic_to_end(bootstrap: &str, topic: &str, timeout: Duration) -> Vec<Received> {
    let bootstrap = bootstrap.to_owned();
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || read_to_end_blocking(&bootstrap, &topic, timeout))
        .await
        .expect("read_topic_to_end task")
}

const READ_COMMITTED: &str = "read_committed";
const READ_UNCOMMITTED: &str = "read_uncommitted";

/// A consumer of a fresh, unique group with `isolation.level = isolation`.
fn consumer(bootstrap: &str, isolation: &str) -> BaseConsumer {
    consumer_with(bootstrap, isolation, false)
}

/// [`consumer`], reporting the end of each partition when `eof` (`enable.partition.eof`).
fn consumer_with(bootstrap: &str, isolation: &str, eof: bool) -> BaseConsumer {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", format!("walle-test-{nanos}"))
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", isolation)
        .set("enable.partition.eof", eof.to_string())
        .create()
        .expect("kafka consumer")
}

/// The partition ids of `topic`, waiting for its metadata until `deadline`.
fn partitions(consumer: &BaseConsumer, topic: &str, deadline: Instant) -> Vec<i32> {
    loop {
        let metadata = consumer.fetch_metadata(Some(topic), Duration::from_secs(5));
        let found = metadata.ok().and_then(|m| {
            m.topics()
                .iter()
                .find(|t| t.name() == topic && t.error().is_none())
                .map(|t| t.partitions().iter().map(|p| p.id()).collect::<Vec<_>>())
        });
        match found {
            Some(ids) if !ids.is_empty() => break ids,
            _ if Instant::now() >= deadline => panic!("topic {topic} has no metadata"),
            _ => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

/// Assign every partition of `topic` to `consumer` from the beginning (no group rebalance to
/// wait for); returns their ids.
fn assign_all(consumer: &BaseConsumer, topic: &str, deadline: Instant) -> Vec<i32> {
    let partitions = partitions(consumer, topic, deadline);
    let mut assignment = TopicPartitionList::new();
    for &p in &partitions {
        assignment
            .add_partition_offset(topic, p, Offset::Beginning)
            .expect("assignment offset");
    }
    consumer.assign(&assignment).expect("assign partitions");
    partitions
}

fn received(m: &BorrowedMessage<'_>) -> Received {
    Received {
        partition: m.partition(),
        offset: m.offset(),
        key: m.key().unwrap_or_default().to_vec(),
        value: m
            .payload()
            .map(|p| serde_json::from_slice(p).expect("record value is JSON"))
            .unwrap_or(serde_json::Value::Null),
        headers: m
            .headers()
            .map(|hs| {
                hs.iter()
                    .map(|h| (h.key.to_owned(), h.value.unwrap_or_default().to_vec()))
                    .collect()
            })
            .unwrap_or_default(),
    }
}

fn read_blocking(
    bootstrap: &str,
    topic: &str,
    expect: usize,
    timeout: Duration,
    isolation: &str,
) -> Vec<Received> {
    let deadline = Instant::now() + timeout;
    let consumer = consumer(bootstrap, isolation);
    assign_all(&consumer, topic, deadline);

    let mut out = Vec::new();
    while out.len() < expect {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        match consumer.poll(left.min(Duration::from_millis(200))) {
            Some(Ok(m)) => out.push(received(&m)),
            Some(Err(e)) => panic!("consume {topic}: {e}"),
            None => {}
        }
    }
    out
}

/// [`read_topic_to_end`]: poll until every partition has reported `PartitionEOF` with nothing
/// read after that report (librdkafka reports it again after records that arrive later).
fn read_to_end_blocking(bootstrap: &str, topic: &str, timeout: Duration) -> Vec<Received> {
    let deadline = Instant::now() + timeout;
    let consumer = consumer_with(bootstrap, READ_COMMITTED, true);
    let mut open: BTreeSet<i32> = assign_all(&consumer, topic, deadline).into_iter().collect();
    let mut out = Vec::new();
    while !open.is_empty() {
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(
            !left.is_zero(),
            "read {topic} for {timeout:?}: partitions {open:?} never reached their end \
             ({} records read)",
            out.len()
        );
        match consumer.poll(left.min(Duration::from_millis(200))) {
            Some(Ok(m)) => {
                open.insert(m.partition());
                out.push(received(&m));
            }
            Some(Err(KafkaError::PartitionEOF(p))) => {
                open.remove(&p);
            }
            Some(Err(e)) => panic!("consume {topic}: {e}"),
            None => {}
        }
    }
    out
}

/// The records of `topic` inside transactions that are still open: the sum over its partitions of
/// the high watermark minus the last stable offset. The high watermark is the `read_uncommitted`
/// watermark query's upper bound; the last stable offset is the `read_committed` one's (librdkafka
/// sends the consumer's isolation level with the `ListOffsets` request).
///
/// # Panics
/// If a consumer cannot be created or a watermark query fails.
pub async fn open_transaction_records(bootstrap: &str, topic: &str) -> i64 {
    let bootstrap = bootstrap.to_owned();
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        let committed = consumer(&bootstrap, READ_COMMITTED);
        let uncommitted = consumer(&bootstrap, READ_UNCOMMITTED);
        let deadline = Instant::now() + Duration::from_secs(30);
        partitions(&committed, &topic, deadline)
            .into_iter()
            .map(|p| {
                let watermark = |c: &BaseConsumer| {
                    c.fetch_watermarks(&topic, p, Duration::from_secs(10))
                        .unwrap_or_else(|e| panic!("watermarks of {topic}/{p}: {e}"))
                        .1
                };
                watermark(&uncommitted) - watermark(&committed)
            })
            .sum()
    })
    .await
    .expect("open_transaction_records task")
}

/// Commit `offset` with `metadata` for partition 0 of `topic` as consumer group `group`, the way a
/// plain consumer does (used to plant foreign or diverged offsets). The topic must exist. Errors are
/// retried for up to 30 s.
///
/// # Panics
/// If the consumer cannot be created or the commit fails.
pub async fn commit_group_offset(
    bootstrap: &str,
    group: &str,
    topic: &str,
    offset: i64,
    metadata: &str,
) {
    let (bootstrap, group, topic, metadata) = (
        bootstrap.to_owned(),
        group.to_owned(),
        topic.to_owned(),
        metadata.to_owned(),
    );
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", &group)
            .set("enable.auto.commit", "false")
            .create()
            .expect("kafka consumer");
        let mut offsets = TopicPartitionList::new();
        let mut entry = offsets.add_partition(&topic, 0);
        entry.set_offset(Offset::Offset(offset)).expect("offset");
        entry.set_metadata(metadata);
        // A fresh broker answers coordinator errors while it loads the group coordinator.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match consumer.commit(&offsets, CommitMode::Sync) {
                Ok(()) => break,
                Err(e) if Instant::now() < deadline => {
                    eprintln!("commit {group} {topic}/0 = {offset}: {e}; retrying");
                    std::thread::sleep(Duration::from_millis(200));
                }
                Err(e) => panic!("commit {group} {topic}/0 = {offset}: {e}"),
            }
        }
    })
    .await
    .expect("commit_group_offset task");
}
