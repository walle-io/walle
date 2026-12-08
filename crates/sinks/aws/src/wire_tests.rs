//! Wire-level tests: the real SDK clients against canned responses served by wiremock, SQS in the
//! AWS JSON 1.0 protocol and SNS in the query/XML protocol. They check that a response mixing
//! successful and failed entries comes back through the SDK as the Errors table says: per-entry
//! `Failed` mapped to the change by its `Id`, and whole-request errors classified for the retry.
//! (Moto accepts every entry, so these cases cannot be had from the emulator.)

use walle_core::sink::ErrorClass::{Fatal, Retryable};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::classify::{Retry, classify_entry, classify_sdk, index_of_entry_id};
use crate::testing::static_sdk_config;

const SQS_MIXED: &str = r#"{
  "Successful": [{"Id": "0", "MessageId": "m0", "MD5OfMessageBody": "x"}],
  "Failed": [
    {"Id": "1", "Code": "InvalidParameterValue", "Message": "bad", "SenderFault": true},
    {"Id": "2", "Code": "InternalError", "Message": "oops", "SenderFault": false},
    {"Id": "3", "Code": "KMS.DisabledException", "Message": "key off", "SenderFault": true}
  ]
}"#;

const SNS_MIXED: &str = r#"<PublishBatchResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/">
  <PublishBatchResult>
    <Successful><member><Id>0</Id><MessageId>m0</MessageId></member></Successful>
    <Failed>
      <member><Id>1</Id><Code>InvalidParameter</Code><Message>bad</Message><SenderFault>true</SenderFault></member>
      <member><Id>2</Id><Code>InternalFailure</Code><Message>oops</Message><SenderFault>false</SenderFault></member>
      <member><Id>3</Id><Code>KMSDisabled</Code><Message>key off</Message><SenderFault>true</SenderFault></member>
    </Failed>
  </PublishBatchResult>
  <ResponseMetadata><RequestId>r</RequestId></ResponseMetadata>
</PublishBatchResponse>"#;

async fn server(template: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(template)
        .mount(&server)
        .await;
    server
}

async fn config(server: &MockServer) -> aws_config::SdkConfig {
    static_sdk_config(&server.uri(), "us-east-1", "test", "test").await
}

fn sqs_json(status: u16, body: &str) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_raw(body.to_owned(), "application/x-amz-json-1.0")
}

fn sns_xml(status: u16, body: &str) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_raw(body.to_owned(), "text/xml")
}

/// The (change index, class) of each failed entry.
fn classes(
    failed: impl IntoIterator<Item = (String, String, bool)>,
) -> Vec<(usize, ErrorClassName)> {
    failed
        .into_iter()
        .map(|(id, code, sender_fault)| {
            let index = index_of_entry_id(&id, 4).expect("an id of the request");
            (index, classify_entry(&code, sender_fault).into())
        })
        .collect()
}

#[derive(Debug, PartialEq)]
enum ErrorClassName {
    Fatal,
    Retryable,
}

impl From<walle_core::sink::ErrorClass> for ErrorClassName {
    fn from(c: walle_core::sink::ErrorClass) -> Self {
        match c {
            Fatal => Self::Fatal,
            Retryable => Self::Retryable,
        }
    }
}

fn expected() -> Vec<(usize, ErrorClassName)> {
    vec![
        (1, ErrorClassName::Fatal),
        (2, ErrorClassName::Retryable),
        (3, ErrorClassName::Retryable),
    ]
}

#[tokio::test]
async fn sqs_failed_entries_map_to_changes_and_classes() {
    use aws_sdk_sqs::types::SendMessageBatchRequestEntry;
    let server = server(sqs_json(200, SQS_MIXED)).await;
    let client = aws_sdk_sqs::Client::new(&config(&server).await);
    let mut request = client
        .send_message_batch()
        .queue_url(format!("{}/000000000000/q", server.uri()));
    for i in 0..4 {
        request = request.entries(
            SendMessageBatchRequestEntry::builder()
                .id(i.to_string())
                .message_body("b")
                .build()
                .unwrap(),
        );
    }
    let out = request.send().await.expect("a 200 with failed entries");
    assert_eq!(
        out.successful()
            .iter()
            .map(|s| index_of_entry_id(s.id(), 4))
            .collect::<Vec<_>>(),
        [Some(0)]
    );
    let got = classes(
        out.failed()
            .iter()
            .map(|f| (f.id().to_owned(), f.code().to_owned(), f.sender_fault())),
    );
    assert_eq!(got, expected());
}

#[tokio::test]
async fn sns_failed_entries_map_to_changes_and_classes() {
    use aws_sdk_sns::types::PublishBatchRequestEntry;
    let server = server(sns_xml(200, SNS_MIXED)).await;
    let client = aws_sdk_sns::Client::new(&config(&server).await);
    let mut request = client
        .publish_batch()
        .topic_arn("arn:aws:sns:us-east-1:000000000000:t");
    for i in 0..4 {
        request = request.publish_batch_request_entries(
            PublishBatchRequestEntry::builder()
                .id(i.to_string())
                .message("b")
                .build()
                .unwrap(),
        );
    }
    let out = request.send().await.expect("a 200 with failed entries");
    assert_eq!(
        out.successful()
            .iter()
            .map(|s| index_of_entry_id(s.id().unwrap_or_default(), 4))
            .collect::<Vec<_>>(),
        [Some(0)]
    );
    let got = classes(
        out.failed()
            .iter()
            .map(|f| (f.id().to_owned(), f.code().to_owned(), f.sender_fault())),
    );
    assert_eq!(got, expected());
}

/// Whole-request SQS errors as the service sends them (JSON 1.0), through the real SDK.
#[tokio::test]
async fn sqs_whole_request_errors_are_classified() {
    let cases = [
        (
            400,
            r#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no queue"}"#,
            (Retryable, Retry::No),
        ),
        (
            400,
            r#"{"__type":"com.amazonaws.sqs#RequestThrottled","message":"slow"}"#,
            (Retryable, Retry::Yes("throttled")),
        ),
        (
            400,
            r#"{"__type":"com.amazonaws.sqs#KmsAccessDenied","message":"no"}"#,
            (Retryable, Retry::No),
        ),
        (
            400,
            r#"{"__type":"com.amazonaws.sqs#BatchEntryIdsNotDistinct","message":"dup"}"#,
            (Fatal, Retry::No),
        ),
        (
            400,
            r#"{"__type":"com.amazonaws.sqs#InvalidParameterValue","message":"bad"}"#,
            (Retryable, Retry::No),
        ),
        (
            503,
            r#"{"__type":"com.amazonaws.sqs#ServiceUnavailable","message":"later"}"#,
            (Retryable, Retry::Yes("server_error")),
        ),
        (
            429,
            r#"{"message":"too many"}"#,
            (Retryable, Retry::Yes("throttled")),
        ),
    ];
    for (status, body, want) in cases {
        let server = server(sqs_json(status, body)).await;
        let client = aws_sdk_sqs::Client::new(&config(&server).await);
        let err = client
            .send_message_batch()
            .queue_url(format!("{}/000000000000/q", server.uri()))
            .send()
            .await
            .expect_err(body);
        assert_eq!(classify_sdk(&err), want, "{status} {body}");
    }
}

/// Whole-request SNS errors (query protocol, XML), through the real SDK.
#[tokio::test]
async fn sns_whole_request_errors_are_classified() {
    let error = |status_code: &str, kind: &str| {
        format!(
            "<ErrorResponse xmlns=\"http://sns.amazonaws.com/doc/2010-03-31/\"><Error><Type>{kind}</Type>\
             <Code>{status_code}</Code><Message>m</Message></Error><RequestId>r</RequestId></ErrorResponse>"
        )
    };
    let cases = [
        (404, error("NotFound", "Sender"), (Retryable, Retry::No)),
        (
            403,
            error("AuthorizationError", "Sender"),
            (Retryable, Retry::No),
        ),
        (400, error("KMSDisabled", "Sender"), (Retryable, Retry::No)),
        (
            400,
            error("Throttling", "Sender"),
            (Retryable, Retry::Yes("throttled")),
        ),
        (
            500,
            error("InternalFailure", "Receiver"),
            (Retryable, Retry::Yes("server_error")),
        ),
        (
            400,
            error("BatchEntryIdsNotDistinct", "Sender"),
            (Fatal, Retry::No),
        ),
    ];
    for (status, body, want) in cases {
        let server = server(sns_xml(status, &body)).await;
        let client = aws_sdk_sns::Client::new(&config(&server).await);
        let err = client
            .publish_batch()
            .topic_arn("arn:aws:sns:us-east-1:000000000000:t")
            .send()
            .await
            .expect_err(&body);
        assert_eq!(classify_sdk(&err), want, "{status} {body}");
    }
}
