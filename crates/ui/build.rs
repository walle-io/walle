//! Points rust-embed at `ui/dist` when it is built, else at the committed placeholder, so
//! `cargo build` works without bun. `WALLE_UI_REQUIRE_DIST=1` (release builds) turns a missing
//! `ui/dist` into an error.

use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=placeholder");
    println!("cargo:rerun-if-env-changed=WALLE_UI_REQUIRE_DIST");

    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("cargo sets it"));
    let dist = manifest.join("../../ui/dist");
    // Only paths that exist: Cargo reruns a build script on every invocation when a watched
    // path is missing (watching `ui/dist/index.html` makes walle-ui dirty on every build). Without
    // a dist, `ui` itself is watched (its mtime changes when `bun run build` creates `ui/dist`),
    // so a later build is still noticed. Cargo watches a directory recursively and has no
    // narrower way to see a new entry, so this includes `node_modules`: about 22,000 entries,
    // a no-op build in under 0.5 s, and only while there is no dist.
    if dist.exists() {
        println!("cargo:rerun-if-changed=../../ui/dist");
    } else {
        println!("cargo:rerun-if-changed=../../ui");
    }
    let (folder, placeholder) = if dist.join("index.html").is_file() {
        (dist.canonicalize().expect("ui/dist exists"), false)
    } else {
        if env::var("WALLE_UI_REQUIRE_DIST").is_ok_and(|value| value == "1") {
            panic!("WALLE_UI_REQUIRE_DIST is set but ui/dist is missing: run `just ui`");
        }
        println!(
            "cargo:warning=ui/dist is missing: embedding the placeholder page; run `just ui` for the web UI"
        );
        (manifest.join("placeholder"), true)
    };
    // rust-embed's `#[folder]` needs a literal, so the path goes into a generated file.
    let out = PathBuf::from(env::var("OUT_DIR").expect("cargo sets it")).join("assets.rs");
    let source = format!(
        "#[derive(rust_embed::RustEmbed)]\n#[folder = {:?}]\nstruct Assets;\n",
        folder.to_str().expect("a UTF-8 path")
    );
    // Not rewritten when unchanged, so its mtime does not trigger a recompile.
    if std::fs::read_to_string(&out).ok().as_deref() != Some(source.as_str()) {
        std::fs::write(&out, source).expect("write assets.rs");
    }
    println!(
        "cargo:rustc-env=WALLE_UI_PLACEHOLDER={}",
        u8::from(placeholder)
    );
}
