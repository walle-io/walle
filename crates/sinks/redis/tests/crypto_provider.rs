//! The rustls crypto provider is installed before the first connect whatever the URL's spelling.
//! A test binary of its own: the provider is process-wide, and no other test may install it
//! first. No server needed.

use serde_json::json;
use walle_core::sink::{ErrorClass, Sink};
use walle_sink_redis::{RedisConfig, RedisSink};
use walle_testkit::change;

#[tokio::test]
async fn uppercase_rediss_scheme_installs_the_crypto_provider() {
    assert!(
        rustls::crypto::CryptoProvider::get_default().is_none(),
        "nothing installed a provider yet"
    );
    let config = RedisConfig::from_value(json!({
        "url": "REDISS://127.0.0.1:1",
        "stream": "s",
        "connect_timeout_ms": 500,
    }))
    .unwrap();
    let sink = RedisSink::new(config).unwrap();
    let outcome = sink.deliver(&[change("src", 1, 1)]).await;
    assert_eq!(
        outcome[0].as_ref().unwrap_err().class,
        ErrorClass::Retryable
    );
    assert!(rustls::crypto::CryptoProvider::get_default().is_some());
}
