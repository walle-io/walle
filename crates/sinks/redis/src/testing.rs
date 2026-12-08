//! Helpers for integration tests (feature `testing`): read a stream back with its fields in the
//! order they were written.

use std::path::Path;

use bytes::Bytes;
use redis::{Client, TlsCertificates, Value};

/// One stream entry: its id and its fields in order.
pub type Entry = (String, Vec<(String, Bytes)>);

/// Every entry of stream `key` on the server at `url` (`XRANGE key - +`).
///
/// # Panics
/// If the server cannot be reached or the reply is not a stream's.
pub async fn read_stream(url: &str, key: &str) -> Vec<Entry> {
    read(Client::open(url).expect("redis url"), key).await
}

/// [`read_stream`] over TLS, trusting `ca` and presenting `client` (certificate and key files)
/// when given.
///
/// # Panics
/// As [`read_stream`], and if a file cannot be read.
pub async fn read_stream_tls(
    url: &str,
    key: &str,
    ca: &Path,
    client: Option<(&Path, &Path)>,
) -> Vec<Entry> {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let read_file = |p: &Path| std::fs::read(p).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
    let certs = TlsCertificates {
        client_tls: client.map(|(cert, key)| redis::ClientTlsConfig {
            client_cert: read_file(cert),
            client_key: read_file(key),
        }),
        root_cert: Some(read_file(ca)),
    };
    read(
        Client::build_with_tls(url, certs).expect("redis tls url"),
        key,
    )
    .await
}

/// Entries per `XRANGE` page.
const PAGE: usize = 2000;

async fn read(client: Client, key: &str) -> Vec<Entry> {
    let config = redis::AsyncConnectionConfig::new()
        .set_response_timeout(Some(std::time::Duration::from_secs(30)));
    let mut conn = client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .expect("connect to redis");
    let mut all = Vec::new();
    let mut start = "-".to_owned();
    loop {
        let reply: Value = redis::cmd("XRANGE")
            .arg(key)
            .arg(&start)
            .arg("+")
            .arg("COUNT")
            .arg(PAGE)
            .query_async(&mut conn)
            .await
            .expect("XRANGE");
        let Value::Array(entries) = reply else {
            panic!("XRANGE reply {reply:?}")
        };
        let n = entries.len();
        all.extend(entries.into_iter().map(entry));
        match all.last() {
            Some((id, _)) if n == PAGE => start = format!("({id}"),
            _ => return all,
        }
    }
}

fn text(v: Value) -> String {
    match v {
        Value::BulkString(b) => String::from_utf8(b).expect("utf-8"),
        Value::SimpleString(s) => s,
        other => panic!("expected a string, got {other:?}"),
    }
}

fn entry(v: Value) -> Entry {
    let Value::Array(parts) = v else {
        panic!("XRANGE entry {v:?}")
    };
    let [id, fields] = <[Value; 2]>::try_from(parts).expect("id and fields");
    let Value::Array(fields) = fields else {
        panic!("XRANGE fields {fields:?}")
    };
    let mut out = Vec::with_capacity(fields.len() / 2);
    let mut fields = fields.into_iter();
    while let (Some(name), Some(value)) = (fields.next(), fields.next()) {
        let value = match value {
            Value::BulkString(b) => Bytes::from(b),
            other => panic!("expected a bulk string, got {other:?}"),
        };
        out.push((text(name), value));
    }
    (text(id), out)
}
