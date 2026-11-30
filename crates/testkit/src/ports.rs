//! Host-port allocator shared by the container helpers (features `pg` and `kafka`).
//!
//! Docker Desktop runs containers in a VM that cannot see which host ports are in use, so a
//! publish-all port it picks can collide with a host process (see [`crate::pg`]). The helpers pick
//! their own port here instead.

/// A host port for a test container, and the cross-process lock that reserves it. The lock is an
/// exclusive `File::try_lock` on `<temp_dir>/walle-test-ports/<port>.lock`; it is released when
/// the lease is dropped, so a container helper keeps the lease for as long as its container runs.
#[derive(Debug)]
pub struct PortLease {
    port: u16,
    _lock: std::fs::File,
}

impl PortLease {
    /// The reserved host port.
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// Try to lock the lock file of `port`; `None` when another holder (this process or another) has it.
fn lock_port(dir: &std::path::Path, port: u16) -> Option<std::fs::File> {
    let path = dir.join(format!("{port}.lock"));
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .unwrap_or_else(|e| panic!("open port lock {}: {e}", path.display()));
    match file.try_lock() {
        Ok(()) => Some(file),
        Err(std::fs::TryLockError::WouldBlock) => None,
        Err(std::fs::TryLockError::Error(e)) => {
            panic!("lock port file {}: {e}", path.display())
        }
    }
}

/// A host port for a test container (Kafka broker, Postgres, NATS, Dex): locked by this lease
/// against every other caller in any process on this machine, below the ephemeral ranges (Linux
/// 32768+, macOS 49152+) so no client socket holds it as its local port, and bindable on
/// `0.0.0.0` (as Docker binds it) right now. An ephemeral port from `bind(:0)` was free when
/// picked but could be taken by an outgoing connection before Docker bound it ("address already
/// in use").
///
/// Two test processes (concurrent cargo invocations) can no longer hand out the same port: each
/// port has a lock file that the lease holds exclusively. A race remains with anything that is
/// not a walle test: the check binds and releases the port, so another program can bind it before
/// Docker does, and on macOS a listener with `SO_REUSEADDR` or `SO_REUSEPORT` may let the check
/// pass for a port that Docker then cannot bind. Such a start fails loudly ("address already in
/// use" or "port is already allocated"), its container is removed (see [`crate::labelled`]), and
/// the helpers retry on a fresh port.
pub fn free_port() -> PortLease {
    use std::sync::atomic::{AtomicU32, Ordering};
    const FIRST: u32 = 20_000;
    const COUNT: u32 = 12_000;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join("walle-test-ports");
    std::fs::create_dir_all(&dir)
        .unwrap_or_else(|e| panic!("create port lock dir {}: {e}", dir.display()));
    // Different processes start at different offsets.
    let offset = std::process::id() % COUNT;
    for _ in 0..COUNT {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = u16::try_from(FIRST + (offset + n) % COUNT).expect("port fits u16");
        let Some(lock) = lock_port(&dir, port) else {
            continue;
        };
        if std::net::TcpListener::bind(("0.0.0.0", port)).is_ok() {
            return PortLease { port, _lock: lock };
        }
    }
    panic!("no free port in {FIRST}..{}", FIRST + COUNT);
}

#[cfg(test)]
mod tests {
    use super::free_port;
    use std::collections::HashSet;

    #[test]
    fn ports_are_unique_across_callers() {
        let handles: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| (0..25).map(|_| free_port()).collect::<Vec<_>>()))
            .collect();
        let leases: Vec<_> = handles
            .into_iter()
            .flat_map(|h| h.join().expect("thread"))
            .collect();
        let ports: Vec<u16> = leases.iter().map(super::PortLease::port).collect();
        assert_eq!(ports.len(), 200);
        let distinct: HashSet<_> = ports.iter().copied().collect();
        assert_eq!(distinct.len(), ports.len(), "a port was handed out twice");
        assert!(ports.iter().all(|p| (20_000..32_000).contains(p)));
    }
}
