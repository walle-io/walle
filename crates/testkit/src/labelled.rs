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
