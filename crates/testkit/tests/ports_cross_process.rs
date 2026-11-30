//! Two test processes must never be handed the same host port: the allocator locks a per-port
//! file in the temp directory.
#![cfg(feature = "pg")]

use std::collections::HashSet;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

use walle_testkit::ports::free_port;

const CHILD_ENV: &str = "WALLE_PORTS_CHILD";
const PER_CHILD: usize = 50;
const CHILDREN: usize = 4;

/// Child mode only: take ports, print them, and hold them until stdin closes.
#[test]
fn child_holds_ports() {
    if std::env::var_os(CHILD_ENV).is_none() {
        return;
    }
    let leases: Vec<_> = (0..PER_CHILD).map(|_| free_port()).collect();
    let ports: Vec<String> = leases.iter().map(|l| l.port().to_string()).collect();
    println!("PORTS {}", ports.join(","));
    let mut sink = String::new();
    let _ = std::io::stdin().read_line(&mut sink);
    drop(leases);
}

#[test]
fn ports_are_unique_across_processes() {
    let exe = std::env::current_exe().expect("current exe");
    let mut children: Vec<_> = (0..CHILDREN)
        .map(|_| {
            Command::new(&exe)
                .args(["--exact", "child_holds_ports", "--nocapture"])
                .env(CHILD_ENV, "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .expect("spawn child")
        })
        .collect();
    let mut all = Vec::new();
    // Kept open until the children exit: a closed pipe would fail their later output.
    let mut readers = Vec::new();
    for child in &mut children {
        let stdout = child.stdout.take().expect("child stdout");
        let mut lines = BufReader::new(stdout).lines();
        let line = lines
            .by_ref()
            .map_while(Result::ok)
            .find_map(|l| l.strip_prefix("PORTS ").map(str::to_owned))
            .expect("child printed its ports");
        all.extend(line.split(',').map(|p| p.parse::<u16>().expect("port")));
        readers.push(lines);
    }
    // Children are all alive and holding their ports; release them.
    for child in &mut children {
        drop(child.stdin.take());
        assert!(child.wait().expect("wait").success());
    }
    drop(readers);
    assert_eq!(all.len(), CHILDREN * PER_CHILD);
    let distinct: HashSet<_> = all.iter().collect();
    assert_eq!(distinct.len(), all.len(), "a port was handed out twice");
}
