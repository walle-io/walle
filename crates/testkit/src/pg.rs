//! A throwaway Postgres server in Docker for integration tests (feature `pg`).
//!
//! The image is `postgres:${WALLE_TEST_PG:-17}`, started with logical replication enabled so the
//! same container can serve as a CDC source and as walle's system DB.

use std::time::{Duration, Instant};

use testcontainers::core::wait::LogWaitStrategy;
use testcontainers::core::{CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const USER: &str = "postgres";
const PASSWORD: &str = "postgres";
const READY: &str = "database system is ready to accept connections";

/// A running Postgres container; removed when dropped.
pub struct PgContainer {
    container: ContainerAsync<GenericImage>,
    host: String,
    port: u16,
}

impl PgContainer {
    /// Start a container and wait until Postgres accepts connections.
    ///
    /// # Panics
    /// If Docker is unavailable or the container fails to start.
    pub async fn start() -> PgContainer {
        Self::start_with(&[]).await
    }

    /// Like [`start`](Self::start), with extra server settings, e.g.
    /// `&[("track_commit_timestamp", "on")]`.
    ///
    /// # Panics
    /// If Docker is unavailable or the container fails to start.
    pub async fn start_with(settings: &[(&str, &str)]) -> PgContainer {
        let version = std::env::var("WALLE_TEST_PG").unwrap_or_else(|_| "17".into());
        let image = GenericImage::new("postgres", version.as_str())
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::log(LogWaitStrategy::stderr(READY)));
        let container = image
            .with_env_var("POSTGRES_USER", USER)
            .with_env_var("POSTGRES_PASSWORD", PASSWORD)
            .with_cmd(
                [
                    "wal_level=logical".to_string(),
                    "max_replication_slots=10".into(),
                    "max_wal_senders=10".into(),
                ]
                .into_iter()
                .chain(settings.iter().map(|(k, v)| format!("{k}={v}")))
                .flat_map(|setting| ["-c".to_string(), setting]),
            )
            .start()
            .await
            .unwrap_or_else(|e| panic!("start postgres:{version}: {e}"));
        let host = match container
            .get_host()
            .await
            .expect("container host")
            .to_string()
        {
            // Every test opens many connections; resolving `localhost` for each one has been
            // seen to take 100 ms or hang in the host's resolver (macOS `getaddrinfo`), which
            // breaks timing checks. The mapped port listens on IPv4.
            host if host == "localhost" => "127.0.0.1".to_string(),
            host => host,
        };
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped postgres port");
        let pg = PgContainer {
            container,
            host,
            port,
        };
        pg.wait_for_tcp().await;
        pg
    }

    /// The entrypoint first runs a temporary, socket-only server for initdb, which also logs the
    /// ready message, so only a successful TCP probe proves the real server accepts connections.
    async fn wait_for_tcp(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let probe = ExecCommand::new(["pg_isready", "-q", "-h", "127.0.0.1", "-U", USER])
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0));
            match self.container.exec(probe).await {
                Ok(_) => return,
                Err(e) if Instant::now() >= deadline => {
                    panic!("postgres never accepted TCP connections: {e}")
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    /// Connection URL for database `db` as the superuser.
    pub fn url(&self, db: &str) -> String {
        format!(
            "postgres://{USER}:{PASSWORD}@{}:{}/{db}",
            self.host, self.port
        )
    }

    /// Create database `name` (a plain identifier).
    ///
    /// # Panics
    /// If `name` is not a lowercase identifier or `CREATE DATABASE` fails.
    pub async fn create_db(&self, name: &str) {
        assert!(
            !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
            "database name must be a plain lowercase identifier: {name:?}"
        );
        let sql = format!("CREATE DATABASE {name}");
        self.container
            .exec(
                ExecCommand::new(["psql", "-U", USER, "-v", "ON_ERROR_STOP=1", "-c", &sql])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .unwrap_or_else(|e| panic!("create database {name}: {e}"));
    }
}
