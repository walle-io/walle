//! Guards serde_json's feature set. Cargo unifies features across the workspace (dev-dependencies
//! included under `cargo test --workspace`), so a crate that turns on, say, `preserve_order` changes
//! JSON key order everywhere: group keys of JSON values, stored sessions, API output. Any change to
//! this set needs a decision first.

use std::process::Command;

/// serde_json's features in the resolved workspace graph, as pinned by plan 11, decision D4
/// (docs/superpowers/plans/2026-12-05-docs-site-decisions.md).
const EXPECTED: &[&str] = &[
    "alloc",
    "arbitrary_precision",
    "default",
    "raw_value",
    "std",
];

#[test]
fn serde_json_features_are_unchanged() {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--locked",
            "--manifest-path",
        ])
        .arg(manifest)
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let nodes: Vec<&serde_json::Value> = metadata["resolve"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|node| {
            node["id"]
                .as_str()
                .is_some_and(|id| id.contains("#serde_json@"))
        })
        .collect();
    assert_eq!(nodes.len(), 1, "one serde_json in the graph: {nodes:?}");
    let mut features: Vec<&str> = nodes[0]["features"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    features.sort_unstable();
    assert_eq!(
        features, EXPECTED,
        "serde_json's features changed; a new feature (e.g. preserve_order) changes JSON behaviour \
         process-wide"
    );
}
