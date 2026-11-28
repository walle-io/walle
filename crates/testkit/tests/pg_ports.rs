//! `PgContainer` must end up with a working host port even when Docker Desktop's own pick would
//! have collided with a host process (it runs the container as `PortNotExposed`, or forwards the
//! port to the host process that holds it).
#![cfg(feature = "pg")]

use std::io::Write;
use std::net::TcpListener;

use testcontainers::core::IntoContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use walle_testkit::pg::PgContainer;

/// How many consecutive ports ahead of Docker's counter each kind of blocker covers.
const BLOCKERS: u32 = 32;

/// Docker's next publish-all host port, learned by starting (and dropping) a throwaway container.
async fn next_publish_all_port() -> u16 {
    let version = std::env::var("WALLE_TEST_PG").unwrap_or_else(|_| "17".into());
    let probe = GenericImage::new("postgres", version.as_str())
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .expect("start probe container");
    probe
        .get_host_port_ipv4(5432)
        .await
        .expect("probe host port")
}

/// Open a connection to the host:port of `url` and send a Postgres `SSLRequest`.
async fn ssl_answer(url: &str) -> u8 {
    let authority = url
        .rsplit_once('@')
        .and_then(|(_, rest)| rest.split('/').next())
        .expect("url authority");
    let mut stream = TcpStream::connect(authority).await.expect("connect");
    stream
        .write_all(&[0, 0, 0, 8, 4, 210, 22, 47])
        .await
        .expect("send SSLRequest");
    let mut first = [0u8; 1];
    stream.read_exact(&mut first).await.expect("read answer");
    first[0]
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn pg_start_survives_held_docker_ports() {
    let next = u32::from(next_publish_all_port().await);
    // Ports past `u16::MAX` (Docker's counter near the top of the range) do not exist: skipped.
    let ports = |from: u32, to: u32| (from..to).filter_map(|p| u16::try_from(p).ok());
    let mut held = Vec::new();
    // The next ports Docker would hand out: held on all interfaces (container runs unpublished).
    for port in ports(next + 1, next + 1 + BLOCKERS) {
        if let Ok(listener) = TcpListener::bind(("0.0.0.0", port)) {
            held.push(listener);
        }
    }
    // Then ports held on loopback only, answering like a host service (connections reach it).
    for port in ports(next + 1 + BLOCKERS, next + 1 + 2 * BLOCKERS) {
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)) {
            std::thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let _ = stream.write_all(b"HTTP/1.1 400\r\n\r\n");
                }
            });
        }
    }
    let starts = (0..8).map(|_| PgContainer::start());
    let pgs = futures::future::join_all(starts).await;
    for pg in &pgs {
        let answer = ssl_answer(&pg.url("postgres")).await;
        assert!(
            answer == b'N' || answer == b'S',
            "host port does not reach postgres: first byte {answer:#04x}"
        );
    }
    drop(held);
}
