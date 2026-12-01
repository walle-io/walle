//! Per-start container labels and removal by label, shared by the container helpers.
//! testcontainers creates a container before starting it and does not remove it when the start
//! fails, so a failed start leaves a created container behind unless it is removed by label.

/// A label value no other start in this process (or, by pid, another live process) uses.
pub(crate) fn start_label() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    format!(
        "{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// `docker rm -f` every container labelled `key=label`: testcontainers leaves a container
/// behind when its start fails. Best effort; failures are reported, not raised, so the caller's
/// panic carries the original error.
pub(crate) fn remove_labelled(key: &str, label: &str) {
    let filter = format!("label={key}={label}");
    let ids = match std::process::Command::new("docker")
        .args(["ps", "-aq", "--filter", filter.as_str()])
        .output()
    {
        Ok(out) => String::from_utf8_lossy(&out.stdout).into_owned(),
        Err(e) => {
            eprintln!("walle-testkit: docker ps --filter {filter}: {e}");
            return;
        }
    };
    let ids: Vec<&str> = ids.split_whitespace().collect();
    if ids.is_empty() {
        return;
    }
    match std::process::Command::new("docker")
        .args(["rm", "-f"])
        .args(&ids)
        .output()
    {
        Ok(out) if out.status.success() => {}
        Ok(out) => eprintln!(
            "walle-testkit: docker rm -f {ids:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        ),
        Err(e) => eprintln!("walle-testkit: docker rm -f {ids:?}: {e}"),
    }
}

/// What Docker knows about every container labelled `key=label`: its state (status, exit code,
/// start and finish times, port bindings) and its last `tail` log lines per stream,
/// timestamped. For a start that failed before testcontainers handed back a container. Uses the
/// `docker` CLI, not testcontainers' client, so it works whatever state that client is in. Best
/// effort: a failing step is described instead.
pub(crate) fn describe_labelled(key: &str, label: &str, tail: &str) -> String {
    let docker = |args: &[&str]| match std::process::Command::new("docker").args(args).output() {
        Ok(out) => (
            String::from_utf8_lossy(&out.stdout).trim_end().to_owned(),
            String::from_utf8_lossy(&out.stderr).trim_end().to_owned(),
        ),
        Err(e) => (String::new(), format!("docker {args:?}: {e}")),
    };
    let filter = format!("label={key}={label}");
    let (ids, err) = docker(&["ps", "-aq", "--filter", filter.as_str()]);
    let ids: Vec<&str> = ids.split_whitespace().collect();
    if ids.is_empty() {
        return format!("--- no container labelled {key}={label} {err}");
    }
    let mut out = String::new();
    for id in ids {
        let (state, err) = docker(&[
            "inspect",
            "--format",
            "status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} \
             started={{.State.StartedAt}} finished={{.State.FinishedAt}} \
             ports={{json .NetworkSettings.Ports}}",
            id,
        ]);
        let (stdout, stderr) = docker(&["logs", "--timestamps", "--tail", tail, id]);
        out.push_str(&format!(
            "--- container {id}: {state}{err}\n\
             --- last {tail} container log lines per stream (timestamped):\n\
             --- stdout:\n{stdout}\n--- stderr:\n{stderr}\n"
        ));
    }
    out.trim_end().to_owned()
}

#[cfg(all(test, feature = "kafka"))]
mod tests {
    use super::{describe_labelled, remove_labelled, start_label};

    /// What a timed-out start reports: the container's state and exit code and its output.
    #[test]
    #[ignore = "needs Docker"]
    fn describes_an_exited_container_by_label() {
        let key = "walle.test.describe";
        let label = start_label();
        let run = std::process::Command::new("docker")
            .args([
                "run",
                "--label",
                &format!("{key}={label}"),
                "--entrypoint",
                "sh",
            ])
            .args([
                "apache/kafka-native:4.3.2",
                "-c",
                "echo to-stdout; echo to-stderr >&2; exit 3",
            ])
            .output()
            .expect("docker run");
        assert_eq!(run.status.code(), Some(3), "{run:?}");
        let described = describe_labelled(key, &label, "150");
        remove_labelled(key, &label);
        assert!(described.contains("status=exited exit=3"), "{described}");
        assert!(described.contains("to-stdout"), "{described}");
        assert!(described.contains("to-stderr"), "{described}");
        assert!(
            describe_labelled(key, &label, "150").contains("no container labelled"),
            "not removed"
        );
    }
}
