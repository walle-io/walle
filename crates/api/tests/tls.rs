//! In-process TLS (D23): `api.tls` serves the shipped router over HTTPS, with the TCP peer still
//! reaching authentication.

use std::path::{Path, PathBuf};
use std::time::Duration;

use opentelemetry::metrics::MeterProvider as _;
use walle_api::catalog::Catalog;
use walle_api::config::ApiConfig;
use walle_api::server::{ApiServer, bind_config, serve};
use walle_api::state::{ApiState, InstanceInfo, Stores};

/// A fresh directory with a test CA (`ca.pem`) and a `localhost` certificate it signed
/// (`cert.pem`, `key.pem`), made now so no committed certificate can expire.
fn certificates() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("walle-api-tls-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = rcgen::CertifiedIssuer::self_signed(ca_params, rcgen::KeyPair::generate().unwrap())
        .unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    std::fs::write(dir.join("cert.pem"), cert.pem()).unwrap();
    std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();
    dir
}

fn config(dir: &Path, auth: &str) -> ApiConfig {
    let yaml = format!(
        "listen: \"127.0.0.1:0\"\nauth: {auth}\ntls: {{ cert_file: \"{}\", key_file: \"{}\" }}",
        dir.join("cert.pem").display(),
        dir.join("key.pem").display(),
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    config
}

async fn start(config: &ApiConfig) -> ApiServer {
    let state = ApiState::new(
        config,
        Catalog::new(Vec::new(), Vec::new(), b"{}"),
        InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
        Stores::memory(),
    )
    .unwrap();
    serve(bind_config(config).await.unwrap(), state)
}

/// A client that trusts only the test CA.
fn client(dir: &Path) -> reqwest::Client {
    let ca = reqwest::Certificate::from_pem(&std::fs::read(dir.join("ca.pem")).unwrap()).unwrap();
    reqwest::Client::builder()
        .tls_certs_only([ca])
        .build()
        .unwrap()
}

#[tokio::test]
async fn tls_serves_https() {
    let dir = certificates();
    let server = start(&config(&dir, "{}")).await;
    let url = format!("https://localhost:{}/api/v1/me", server.addr().port());
    let response = client(&dir).get(&url).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["kind"], "anonymous", "{body}");

    // Plain HTTP on the TLS port gets no answer.
    let plain = format!("http://127.0.0.1:{}/api/v1/me", server.addr().port());
    assert!(reqwest::get(&plain).await.is_err());

    // A pooled keep-alive connection does not hold the stop.
    tokio::time::timeout(Duration::from_secs(5), server.stop())
        .await
        .expect("stopped within 5 s");
    std::fs::remove_dir_all(dir).unwrap();
}

/// The proxy's trusted-CIDR check sees the real TCP peer through TLS.
#[tokio::test]
async fn tls_request_carries_peer() {
    let dir = certificates();
    for (cidr, expected) in [("127.0.0.1/32", 200), ("10.0.0.0/8", 401)] {
        let auth = format!(
            "{{ methods: [proxy], proxy: {{ trusted_cidrs: [\"{cidr}\"] }}, group_roles: {{ \
             walle-viewers: viewer }} }}"
        );
        let server = start(&config(&dir, &auth)).await;
        let url = format!("https://localhost:{}/api/v1/me", server.addr().port());
        let response = client(&dir)
            .get(&url)
            .header("x-forwarded-user", "alice")
            .header("x-forwarded-groups", "walle-viewers")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{cidr}");
        if expected == 200 {
            let body: serde_json::Value = response.json().await.unwrap();
            assert_eq!(body["subject"], "proxy:alice", "{body}");
        }
        server.stop().await;
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn tls_bad_key_path_names_path() {
    let dir = certificates();
    let mut config = config(&dir, "{}");
    let missing = dir.join("missing-key.pem");
    config.tls.as_mut().unwrap().key_file = missing.clone();
    let error = bind_config(&config).await.unwrap_err().to_string();
    assert!(error.contains(&missing.display().to_string()), "{error}");
    assert!(error.contains("api.tls"), "{error}");

    // A file that is not a key names the paths too.
    let not_a_key = dir.join("ca.pem");
    config.tls.as_mut().unwrap().key_file = not_a_key.clone();
    let error = bind_config(&config).await.unwrap_err().to_string();
    assert!(error.contains(&not_a_key.display().to_string()), "{error}");
    std::fs::remove_dir_all(dir).unwrap();
}
