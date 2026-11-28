//! Host-port allocator shared by the container helpers (features `pg` and `kafka`).
//!
//! Docker Desktop runs containers in a VM that cannot see which host ports are in use, so a
//! publish-all port it picks can collide with a host process (see [`crate::pg`]). The helpers pick
//! their own port here instead.

/// A host port for a test container (Kafka broker, Postgres): never handed out twice by this
/// process, below the ephemeral ranges (Linux 32768+, macOS 49152+) so no client socket holds it
/// as its local port, and bindable on `0.0.0.0` (as Docker binds it) right now. An ephemeral port
/// from `bind(:0)` was free when picked but could be taken by an outgoing connection before Docker
/// bound it ("address already in use").
///
/// A race remains: the check binds and releases the port, so another process (a concurrent cargo
/// invocation, which starts at a different offset but can wrap onto the same ports, or anything
/// else) can bind it before Docker does, and on macOS a listener with `SO_REUSEADDR` or
/// `SO_REUSEPORT` may let the check pass for a port that Docker then cannot bind. Such a start
/// fails loudly, and its container is removed (both helpers remove it by label, see
/// [`crate::labelled`]; the Postgres helper then retries on a fresh port).
pub(crate) fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU32, Ordering};
    const FIRST: u32 = 20_000;
    const COUNT: u32 = 12_000;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    // Different processes start at different offsets.
    let offset = std::process::id() % COUNT;
    for _ in 0..COUNT {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = u16::try_from(FIRST + (offset + n) % COUNT).expect("port fits u16");
        if std::net::TcpListener::bind(("0.0.0.0", port)).is_ok() {
            return port;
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
        let ports: Vec<u16> = handles
            .into_iter()
            .flat_map(|h| h.join().expect("thread"))
            .collect();
        assert_eq!(ports.len(), 200);
        let distinct: HashSet<_> = ports.iter().copied().collect();
        assert_eq!(distinct.len(), ports.len(), "a port was handed out twice");
        assert!(ports.iter().all(|p| (20_000..32_000).contains(p)));
    }
}
