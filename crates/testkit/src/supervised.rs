//! What the Kafka, NATS and Redis container helpers share: a server *process* supervised by a shell
//! script inside a container that keeps running (see [`crate::kafka`] for why), with the exec
//! helpers, the supervisor's exit records, the crash-loop-aware wait for the server to answer, and
//! the diagnostics a failed wait panics with. A helper describes itself with a [`Spec`].

use std::time::{Duration, Instant};

use testcontainers::core::{CmdWaitFor, ExecCommand};
use testcontainers::{ContainerAsync, GenericImage};

/// After a start-again, this many server exits while it is not answering mean a crash loop: the
/// wait fails at once instead of at [`Spec::ready_timeout`].
const CRASH_LOOP_EXITS: usize = 2;
/// How often the wait reads the exits file (each read is a `docker exec`).
const EXITS_POLL: Duration = Duration::from_millis(500);
/// Container log lines carried by a wait's panic message.
pub(crate) const LOG_TAIL: &str = "150";

/// Every process in the container, from `/proc` (POSIX `sh`, busybox-safe, no `ps` needed): pid,
/// parent, state, age in seconds, kernel wait channel, and the wait channels of its threads, then
/// its command line (both ends of a long one: a JVM's main class and arguments follow its
/// classpath). A server that runs but never answers shows here what it is blocked on
/// (a stuck start step, a pipe write, disk I/O) and since when.
const PROCESSES: &str = r#"up=$(cut -d' ' -f1 /proc/uptime)
hz=$(getconf CLK_TCK 2>/dev/null || echo 100)
for d in /proc/[0-9]*; do
  [ -r "$d/status" ] || continue
  state=$(sed -n 's/^State:[[:space:]]*//p' "$d/status")
  ppid=$(sed -n 's/^PPid:[[:space:]]*//p' "$d/status")
  start=$(sed 's/^.*) //' "$d/stat" 2>/dev/null | cut -d' ' -f20)
  age=$(awk -v u="$up" -v s="${start:-0}" -v h="$hz" 'BEGIN { printf "%.1f", u - s / h }')
  threads=$(for t in "$d"/task/*; do cat "$t/wchan" 2>/dev/null; echo; done | sort | uniq -c | tr -s ' \n' ' ')
  cmd=$(tr '\0\n' '  ' < "$d/cmdline" 2>/dev/null | awk '{ if (length($0) > 400) print substr($0, 1, 150) " ... " substr($0, length($0) - 199); else print }')
  echo "pid=${d#/proc/} ppid=$ppid state=$state age=${age}s threads(wchan):$threads| $cmd"
done"#;

/// Host load as the container sees it: load average, pressure stall information (system-wide
/// on cgroup v2) and memory, to tell a slow or stalled host from a stuck process.
const PRESSURE: &str = "cat /proc/loadavg
for r in cpu io memory; do echo \"$r: $(tr '\\n' ' ' < /proc/pressure/$r 2>/dev/null)\"; done
grep -E '^(MemTotal|MemAvailable|SwapTotal|SwapFree|Dirty|Writeback):' /proc/meminfo";

/// How one helper's server is supervised and probed.
pub(crate) struct Spec {
    /// What the server is called in panics, e.g. `kafka broker`.
    pub noun: &'static str,
    /// The container's name in exec panics, e.g. `kafka` (`exec in kafka container`).
    pub container_name: &'static str,
    /// The process, e.g. `broker` (`broker exited 2 times`).
    pub process: &'static str,
    /// The shell run in the container for scripts (`bash` or `sh`).
    pub shell: &'static str,
    /// The supervisor's exits file: `<epoch-seconds> exit <code>` per server exit.
    pub exits_file: &'static str,
    /// Lists the supervisor's files, for diagnostics.
    pub files_cmd: &'static str,
    /// How long a wait lasts at most.
    pub ready_timeout: Duration,
    /// How a crash-loop panic says the server was started again, after `since`
    /// (e.g. `restart`).
    pub again: &'static str,
    /// Whether the server answers on a host port; blocking, with short timeouts.
    pub probe: fn(u16) -> Result<(), String>,
}

/// What a wait for the server to answer follows; it shapes the checks and the panic message.
pub(crate) enum Waiting {
    /// The container's first start.
    Start,
    /// The server was stopped and is started again.
    Again {
        /// The exits file's line count once the server was down, or why it could not be read
        /// (then the wait does not look for a crash loop).
        exits_before: Result<usize, String>,
        /// How long stopping the server took, when the caller timed it.
        stop_took: Option<Duration>,
        /// What the diagnostics call the event, after "after ": e.g. `a restart`.
        event: &'static str,
    },
}

/// Why a wait for the server to answer failed.
pub(crate) struct WaitFailure {
    /// The server kept exiting (a crash loop) rather than running without answering.
    pub crash_loop: bool,
    /// What failed, with [`Supervised::diagnostics`].
    pub message: String,
}

/// A supervised server in a running container.
pub(crate) struct Supervised<'a> {
    pub spec: &'static Spec,
    pub container: &'a ContainerAsync<GenericImage>,
    pub port: u16,
}

impl Supervised<'_> {
    /// Run `script` in the container's shell and wait for it to exit with code 0.
    pub async fn sh(&self, script: &str) {
        let name = self.spec.container_name;
        let mut exec = self
            .container
            .exec(
                ExecCommand::new([self.spec.shell, "-c", script])
                    .with_cmd_ready_condition(CmdWaitFor::exit()),
            )
            .await
            .unwrap_or_else(|e| panic!("exec in {name} container: {e}"));
        let code = exec.exit_code().await.expect("exec exit code");
        if code != Some(0) {
            let stderr = exec.stderr_to_vec().await.unwrap_or_default();
            panic!(
                "{script:?} in {name} container exited with {code:?}: {}",
                String::from_utf8_lossy(&stderr)
            );
        }
    }

    /// Run `script` in the container's shell and return its stdout; best effort, for diagnostics
    /// (an error describes what failed instead).
    pub async fn sh_output(&self, script: &str) -> Result<String, String> {
        let mut exec = self
            .container
            .exec(
                ExecCommand::new([self.spec.shell, "-c", script])
                    .with_cmd_ready_condition(CmdWaitFor::exit()),
            )
            .await
            .map_err(|e| format!("exec {script:?}: {e}"))?;
        let stdout = exec.stdout_to_vec().await.unwrap_or_default();
        let stderr = exec.stderr_to_vec().await.unwrap_or_default();
        let mut out = String::from_utf8_lossy(&stdout).into_owned();
        out.push_str(&String::from_utf8_lossy(&stderr));
        match exec.exit_code().await {
            Ok(Some(0)) => Ok(out),
            code => Err(format!("{script:?} exited with {code:?}: {out}")),
        }
    }

    /// The exits file's contents.
    pub async fn exits(&self) -> Result<String, String> {
        self.sh_output(&format!("cat {}", self.spec.exits_file))
            .await
    }

    /// Wait until the probe succeeds; panics with [`WaitFailure::message`] if it does not.
    pub async fn wait_until_answering(&self, waiting: Waiting) {
        if let Err(failure) = self.try_wait_until_answering(waiting).await {
            panic!("{}", failure.message);
        }
    }

    /// Wait until the probe succeeds. [`CRASH_LOOP_EXITS`] server exits since the wait's
    /// baseline end it at once (a first start's baseline is 0: the supervisor empties the exits
    /// file when the container starts); that check needs a readable exit count before and now,
    /// so after a start-again it is skipped without the first and for a poll that cannot read
    /// the second. Every failure carries [`diagnostics`](Self::diagnostics).
    pub async fn try_wait_until_answering(&self, waiting: Waiting) -> Result<(), WaitFailure> {
        let Spec {
            noun,
            process,
            again,
            ready_timeout,
            probe,
            ..
        } = *self.spec;
        let (baseline, since_what) = match &waiting {
            Waiting::Start => (Some(0), "start"),
            Waiting::Again {
                exits_before: Ok(before),
                ..
            } => (Some(*before), again),
            Waiting::Again { .. } => (None, again),
        };
        let started = Instant::now();
        let deadline = started + ready_timeout;
        let mut exits_read = started;
        loop {
            let port = self.port;
            let answered = tokio::task::spawn_blocking(move || probe(port))
                .await
                .expect("probe task");
            let Err(e) = answered else { return Ok(()) };
            if Instant::now() >= deadline {
                let diagnostics = self.diagnostics(started, &waiting).await;
                return Err(WaitFailure {
                    crash_loop: false,
                    message: format!(
                        "{noun} on port {port} never answered within {ready_timeout:?}: {e}\n{diagnostics}"
                    ),
                });
            }
            if let Some(before) = baseline
                && exits_read.elapsed() >= EXITS_POLL
            {
                exits_read = Instant::now();
                // An unreadable count is unknown, not zero: this poll cannot tell.
                let since = self
                    .exits()
                    .await
                    .ok()
                    .map(|exits| exits.lines().count().saturating_sub(before));
                if let Some(since) = since
                    && since >= CRASH_LOOP_EXITS
                {
                    let diagnostics = self.diagnostics(started, &waiting).await;
                    return Err(WaitFailure {
                        crash_loop: true,
                        message: format!(
                            "{noun} on port {port} not answering ({e}): {process} exited {since} \
                             times since {since_what}\n{diagnostics}"
                        ),
                    });
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Why a wait is failing, as far as can be found out (each part best effort): how long it
    /// waited (and what preceded it), the supervisor's exit records, its files, free disk space,
    /// the container's processes and what each is blocked on, host load, and the container's
    /// last log lines.
    async fn diagnostics(&self, started: Instant, waiting: &Waiting) -> String {
        let mut out = format!("--- waited {:?}", started.elapsed());
        if let Waiting::Again {
            exits_before,
            stop_took,
            event,
        } = waiting
        {
            let before = match exits_before {
                Ok(before) => format!("{before} exits before it"),
                Err(e) => format!("exits baseline unreadable: {e}; no crash-loop check"),
            };
            let detail = match stop_took {
                Some(took) => format!("stop took {took:?}; {before}"),
                None => before,
            };
            out.push_str(&format!(" after {event} ({detail})"));
        }
        let checks = [
            (
                "exits (<epoch-seconds> exit <code>)",
                format!("cat {}", self.spec.exits_file),
            ),
            ("files", self.spec.files_cmd.to_owned()),
            ("disk", "df -h / /tmp".to_owned()),
            ("processes", PROCESSES.to_owned()),
            ("host load", PRESSURE.to_owned()),
        ];
        for (title, script) in checks {
            let found = self.sh_output(&script).await.unwrap_or_else(|e| e);
            out.push_str(&format!("\n--- {title}:\n{}", found.trim_end()));
        }
        let id = self.container.id().to_owned();
        let logs = tokio::task::spawn_blocking(move || {
            match std::process::Command::new("docker")
                .args(["logs", "--timestamps", "--tail", LOG_TAIL, id.as_str()])
                .output()
            {
                // Docker returns the two streams apart; the timestamps order lines across them.
                Ok(o) => format!(
                    "--- stdout:\n{}\n--- stderr:\n{}",
                    String::from_utf8_lossy(&o.stdout).trim_end(),
                    String::from_utf8_lossy(&o.stderr).trim_end()
                ),
                Err(e) => format!("docker logs {id}: {e}"),
            }
        })
        .await
        .unwrap_or_else(|e| format!("docker logs task: {e}"));
        out.push_str(&format!(
            "\n--- last {LOG_TAIL} container log lines per stream (timestamped):\n{}",
            logs.trim_end()
        ));
        out
    }
}
