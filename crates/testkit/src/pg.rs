//! A throwaway Postgres server in Docker for integration tests (feature `pg`).
//!
//! The image is `postgres:${WALLE_TEST_PG:-17}`, started with logical replication enabled so the
//! same container can serve as a CDC source and as walle's system DB.
//!
//! The host port is picked here ([`crate::ports::free_port`]) and verified, not left to Docker.
//! Docker Desktop's VM cannot see host ports in use, and its publish-all ports overlap the host's
//! ephemeral range, so a host process holding the chosen port makes the container start with no
//! mapping (`PortNotExposed`) when it listens on `0.0.0.0`, or makes the port reach that process
//! instead of Postgres when it listens on `127.0.0.1`. A bad port is retried, at most
//! [`ATTEMPTS`] times, with a logged reason.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use testcontainers::core::wait::LogWaitStrategy;
use testcontainers::core::{CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const USER: &str = "postgres";
const PASSWORD: &str = "postgres";
/// Label key on every Postgres container, with a value unique to the process and start attempt.
const LABEL: &str = "walle.test.pg";
/// Start attempts (each on a fresh host port) before giving up.
const ATTEMPTS: u32 = 3;
const READY: &str = "database system is ready to accept connections";

/// Send a Postgres `SSLRequest` to `host:port` (the address [`PgContainer::url`] hands out) and
/// return the first byte of the answer (`N` or `S` from Postgres).
async fn ssl_request_answer(host: &str, port: u16) -> Result<u8, String> {
    let probe = async {
        let mut stream = TcpStream::connect((host, port)).await?;
        stream.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await?;
        let mut first = [0u8; 1];
        stream.read_exact(&mut first).await?;
        Ok::<u8, std::io::Error>(first[0])
    };
    match tokio::time::timeout(Duration::from_secs(5), probe).await {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err("timed out".into()),
    }
}

/// A running Postgres container; removed when dropped.
pub struct PgContainer {
    container: ContainerAsync<GenericImage>,
    host: String,
    port: u16,
    /// Keeps the cross-process lock on `port` until the container is gone.
    _lease: crate::ports::PortLease,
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
        let mut failures = Vec::new();
        for attempt in 1..=ATTEMPTS {
            let lease = crate::ports::free_port();
            let port = lease.port();
            match Self::try_start(&version, lease, settings).await {
                Ok(pg) => return pg,
                Err(reason) => {
                    eprintln!(
                        "walle-testkit: postgres:{version} on host port {port} \
                         (attempt {attempt}/{ATTEMPTS}): {reason}"
                    );
                    failures.push(format!("port {port}: {reason}"));
                }
            }
        }
        panic!(
            "start postgres:{version}: {ATTEMPTS} attempts failed:\n{}",
            failures.join("\n")
        );
    }

    /// One attempt on host port `port`. `Err` means the port is unusable (taken, or not mapped to
    /// this container); the container is removed (dropped, or by label after a failed start). Any
    /// other failure panics.
    async fn try_start(
        version: &str,
        lease: crate::ports::PortLease,
        settings: &[(&str, &str)],
    ) -> Result<PgContainer, String> {
        let port = lease.port();
        let label = crate::labelled::start_label();
        let image = GenericImage::new("postgres", version)
            .with_wait_for(WaitFor::log(LogWaitStrategy::stderr(READY)))
            .with_mapped_port(port, 5432.tcp());
        let started = image
            .with_startup_timeout(Duration::from_secs(120))
            .with_label(LABEL, label.as_str())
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
            .await;
        let container = match started {
            Ok(container) => container,
            Err(e) => {
                // A failed start leaves the created container behind; remove it either way.
                crate::labelled::remove_labelled(LABEL, &label);
                let reason = e.to_string();
                if reason.contains("address already in use")
                    || reason.contains("port is already allocated")
                {
                    return Err(format!("start failed: {reason}"));
                }
                panic!("start postgres:{version}: {e}");
            }
        };
        let mapped = container
            .get_host_port_ipv4(5432)
            .await
            .map_err(|e| format!("no host mapping for 5432: {e}"))?;
        if mapped != port {
            return Err(format!("Docker mapped 5432 to host port {mapped}"));
        }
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
        let pg = PgContainer {
            container,
            host,
            port,
            _lease: lease,
        };
        pg.wait_for_tcp().await;
        // The mapping can exist while the host port still reaches something else (a host process
        // listening on loopback), so ask the port itself.
        match ssl_request_answer(&pg.host, port).await {
            Ok(b'N' | b'S') => Ok(pg),
            Ok(other) => Err(format!(
                "{}:{port} answered SSLRequest with {other:#04x}, not postgres",
                pg.host
            )),
            Err(e) => Err(format!("{}:{port} SSLRequest failed: {e}", pg.host)),
        }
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
        assert_db_name(name);
        self.run_sql(&format!("CREATE DATABASE {name}"), "create", name)
            .await;
    }

    /// Drop database `name`, disconnecting any session still on it (`WITH (FORCE)`, Postgres 13+).
    /// Frees the database's files, which a test that creates many databases would otherwise keep
    /// until the container is gone.
    ///
    /// # Panics
    /// If `name` is not a lowercase identifier or `DROP DATABASE` fails.
    pub async fn drop_db(&self, name: &str) {
        assert_db_name(name);
        self.run_sql(&format!("DROP DATABASE {name} WITH (FORCE)"), "drop", name)
            .await;
    }

    /// Attach a `pg_recvlogical` walsender to logical slot `slot` (in database `db`, streaming
    /// `publication` over pgoutput) for `hold`, then stop it. Returns once started; the slot shows
    /// `active` shortly after, and inactive again once `hold` has passed.
    ///
    /// # Panics
    /// If `db`, `slot` or `publication` is not a lowercase identifier or the command cannot start.
    pub async fn hold_slot(&self, db: &str, slot: &str, publication: &str, hold: Duration) {
        for name in [db, slot, publication] {
            assert_db_name(name);
        }
        // `timeout` signals only the child it waits on: a shell `kill $!` after `sleep` once hit a
        // server process instead (the postmaster then restarted every backend).
        let secs = format!("{}", hold.as_secs_f64());
        let publications = format!("publication_names={publication}");
        let command = [
            "timeout",
            "-s",
            "INT",
            &secs,
            "pg_recvlogical",
            "--no-loop",
            "-U",
            USER,
            "-d",
            db,
            "-S",
            slot,
            "--start",
            "-o",
            "proto_version=1",
            "-o",
            &publications,
            "-f",
            "/dev/null",
        ];
        self.container
            .exec(ExecCommand::new(command).with_cmd_ready_condition(CmdWaitFor::Nothing))
            .await
            .unwrap_or_else(|e| panic!("hold slot {slot}: {e}"));
    }

    /// Run the gzipped SQL script at `script` (a plain `pg_dump`, `COPY` blocks included) in
    /// database `db` with the container's own `psql`, stopping at the first error. The script is
    /// piped through `docker exec -i` and decompressed to a file in the container before `psql`
    /// runs, so the host needs neither `psql` nor `gunzip`, and a corrupt or cut-short script runs
    /// none of its statements.
    ///
    /// # Panics
    /// If `db` is not a lowercase identifier, the file cannot be read, or the script is not
    /// complete gzip or fails; the message carries the container's error output.
    pub fn restore_gzip(&self, db: &str, script: &std::path::Path) {
        use std::io::Write;
        use std::process::{Command, Stdio};

        assert_db_name(db);
        let bytes =
            std::fs::read(script).unwrap_or_else(|e| panic!("read {}: {e}", script.display()));
        // No pipe (the image's `sh` may have no `pipefail`): decompress to a file first, so a
        // corrupt or cut-short script fails before psql runs and with gunzip's error.
        let shell = format!(
            "set -e; f=$(mktemp); trap 'rm -f \"$f\"' EXIT; gunzip -c > \"$f\"; \
             psql -X -q -v ON_ERROR_STOP=1 -U {USER} -d {db} -f \"$f\""
        );
        let mut child = Command::new("docker")
            .args(["exec", "-i", self.container.id(), "sh", "-c", &shell])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("docker exec psql: {e}"));
        let mut stdin = child.stdin.take().expect("piped stdin");
        let writer = std::thread::spawn(move || stdin.write_all(&bytes));
        let out = child
            .wait_with_output()
            .unwrap_or_else(|e| panic!("docker exec psql: {e}"));
        // The exit status first: a failure that stopped reading the script early also breaks the
        // pipe, and its stderr says why.
        let written = writer.join().expect("stdin writer");
        assert!(
            out.status.success(),
            "restore {} into {db} failed ({}): {}{}",
            script.display(),
            out.status,
            String::from_utf8_lossy(&out.stderr),
            written
                .err()
                .map(|e| format!(" (writing the script: {e})"))
                .unwrap_or_default()
        );
        written.unwrap_or_else(|e| panic!("pipe {} to psql: {e}", script.display()));
    }

    async fn run_sql(&self, sql: &str, verb: &str, name: &str) {
        self.container
            .exec(
                ExecCommand::new(["psql", "-U", USER, "-v", "ON_ERROR_STOP=1", "-c", sql])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .unwrap_or_else(|e| panic!("{verb} database {name}: {e}"));
    }
}

/// Database names are interpolated into SQL, so only plain lowercase identifiers are allowed.
fn assert_db_name(name: &str) {
    assert!(
        !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
        "database name must be a plain lowercase identifier: {name:?}"
    );
}
