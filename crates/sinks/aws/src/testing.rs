//! Integration-test helpers (feature `testing`): an SDK configuration with static test credentials
//! (no credential chain is consulted, nothing reaches real AWS) and queue helpers for an emulator.

use aws_config::{Region, SdkConfig};
use aws_credential_types::Credentials;

/// An SDK configuration that talks to `endpoint` (an emulator) in `region` with the static
/// credentials `access_key` and `secret_key`. SDK retries are off, as in the sinks.
pub async fn static_sdk_config(
    endpoint: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
) -> SdkConfig {
    aws_config::defaults(crate::client::behavior_version())
        .region(Region::new(region.to_owned()))
        .endpoint_url(endpoint)
        .credentials_provider(Credentials::new(
            access_key,
            secret_key,
            None,
            None,
            "walle-test",
        ))
        .retry_config(aws_config::retry::RetryConfig::disabled())
        .load()
        .await
}

/// The region and static credentials the queue helpers use against an emulator.
#[cfg(feature = "sqs")]
const REGION: &str = "us-east-1";
#[cfg(feature = "sqs")]
const KEY: &str = "test";

#[cfg(feature = "sqs")]
async fn sqs_client(endpoint: &str) -> aws_sdk_sqs::Client {
    aws_sdk_sqs::Client::new(&static_sdk_config(endpoint, REGION, KEY, KEY).await)
}

/// How [`create_queue`] makes a queue.
#[cfg(feature = "sqs")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueOpts {
    /// A FIFO queue (the name must end in `.fifo`), without content-based deduplication.
    pub fifo: bool,
    /// The queue's `MaximumMessageSize`; `None` keeps the service default.
    pub max_message_size: Option<usize>,
}

/// Create queue `name` on the emulator at `endpoint` and return its URL.
///
/// # Panics
/// If the queue cannot be created.
#[cfg(feature = "sqs")]
pub async fn create_queue(endpoint: &str, name: &str, opts: QueueOpts) -> String {
    use aws_sdk_sqs::types::QueueAttributeName;
    let mut request = sqs_client(endpoint).await.create_queue().queue_name(name);
    if opts.fifo {
        request = request
            .attributes(QueueAttributeName::FifoQueue, "true")
            .attributes(QueueAttributeName::ContentBasedDeduplication, "false");
    }
    if let Some(size) = opts.max_message_size {
        request = request.attributes(QueueAttributeName::MaximumMessageSize, size.to_string());
    }
    request
        .send()
        .await
        .unwrap_or_else(|e| panic!("create queue {name}: {e:?}"))
        .queue_url
        .expect("a queue URL")
}

/// Delete the queue at `queue_url` (with the messages in it).
///
/// # Panics
/// If the emulator refuses the call.
#[cfg(feature = "sqs")]
pub async fn delete_queue(endpoint: &str, queue_url: &str) {
    sqs_client(endpoint)
        .await
        .delete_queue()
        .queue_url(queue_url)
        .send()
        .await
        .unwrap_or_else(|e| panic!("delete queue {queue_url}: {e:?}"));
}

/// One message read back from a queue.
#[cfg(feature = "sqs")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    pub body: String,
    /// The `String` message attributes, by name.
    pub attributes: std::collections::BTreeMap<String, String>,
    /// `MessageGroupId` (FIFO, or a routed group id).
    pub group_id: Option<String>,
    /// `MessageDeduplicationId` (FIFO).
    pub dedup_id: Option<String>,
}

/// Every message of `queue_url`, in received order: receive (10 at a time, no wait, all system
/// and message attributes) and delete each, until a receive comes back empty.
///
/// # Panics
/// If a receive or delete fails.
#[cfg(feature = "sqs")]
pub async fn read_all(endpoint: &str, queue_url: &str) -> Vec<Received> {
    use aws_sdk_sqs::types::MessageSystemAttributeName;
    let client = sqs_client(endpoint).await;
    let mut all = Vec::new();
    loop {
        let messages = client
            .receive_message()
            .queue_url(queue_url)
            .max_number_of_messages(10)
            .wait_time_seconds(0)
            .message_system_attribute_names(MessageSystemAttributeName::All)
            .message_attribute_names("All")
            .send()
            .await
            .unwrap_or_else(|e| panic!("receive from {queue_url}: {e:?}"))
            .messages
            .unwrap_or_default();
        if messages.is_empty() {
            return all;
        }
        for m in messages {
            client
                .delete_message()
                .queue_url(queue_url)
                .receipt_handle(m.receipt_handle().expect("a receipt handle"))
                .send()
                .await
                .unwrap_or_else(|e| panic!("delete from {queue_url}: {e:?}"));
            let system = m.attributes();
            let system =
                |name: MessageSystemAttributeName| system.and_then(|a| a.get(&name)).cloned();
            all.push(Received {
                body: m.body().unwrap_or_default().to_owned(),
                attributes: m
                    .message_attributes()
                    .into_iter()
                    .flatten()
                    .map(|(k, v)| (k.clone(), v.string_value().unwrap_or_default().to_owned()))
                    .collect(),
                group_id: system(MessageSystemAttributeName::MessageGroupId),
                dedup_id: system(MessageSystemAttributeName::MessageDeduplicationId),
            });
        }
    }
}

/// Create an SNS topic `name` (a FIFO topic when `fifo`, named `<name>.fifo`) and an SQS queue
/// subscribed to it with raw message delivery (the queue is FIFO too when `fifo`), so a test can
/// read what was published with [`read_all`]. Returns `(topic_arn, queue_url)`.
///
/// # Panics
/// If the emulator refuses a call.
#[cfg(all(feature = "sqs", feature = "sns"))]
pub async fn create_topic_with_queue(endpoint: &str, name: &str, fifo: bool) -> (String, String) {
    use aws_sdk_sqs::types::QueueAttributeName;
    let config = static_sdk_config(endpoint, REGION, KEY, KEY).await;
    let sns = aws_sdk_sns::Client::new(&config);
    let suffix = if fifo { ".fifo" } else { "" };
    let mut topic = sns.create_topic().name(format!("{name}{suffix}"));
    if fifo {
        topic = topic
            .attributes("FifoTopic", "true")
            .attributes("ContentBasedDeduplication", "false");
    }
    let topic_arn = topic
        .send()
        .await
        .unwrap_or_else(|e| panic!("create topic {name}: {e:?}"))
        .topic_arn
        .expect("a topic ARN");

    let queue_url = create_queue(
        endpoint,
        &format!("{name}{suffix}"),
        QueueOpts {
            fifo,
            max_message_size: None,
        },
    )
    .await;
    let queue_arn = sqs_client(endpoint)
        .await
        .get_queue_attributes()
        .queue_url(&queue_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap_or_else(|e| panic!("queue attributes of {queue_url}: {e:?}"))
        .attributes
        .and_then(|mut a| a.remove(&QueueAttributeName::QueueArn))
        .expect("a queue ARN");
    sns.subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(queue_arn)
        .attributes("RawMessageDelivery", "true")
        .send()
        .await
        .unwrap_or_else(|e| panic!("subscribe {queue_url} to {topic_arn}: {e:?}"));
    (topic_arn, queue_url)
}
