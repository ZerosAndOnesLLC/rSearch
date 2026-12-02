//! Records the git commit the binary was built from, for the `build_hash`
//! and `build_date` fields of `GET /` (clients such as OpenSearch
//! Benchmark require them). A build outside a git checkout (crates.io)
//! reports `unknown` and the epoch.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!text.is_empty()).then_some(text)
}

fn main() {
    let hash = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_string());
    // The commit date, not the wall clock: rebuilding the same commit
    // reports the same value.
    let date = git(&["log", "-1", "--format=%cI"])
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string());
    println!("cargo:rustc-env=RSEARCH_BUILD_HASH={hash}");
    println!("cargo:rustc-env=RSEARCH_BUILD_DATE={date}");
    if let Some(git_dir) = git(&["rev-parse", "--git-dir"]) {
        println!("cargo:rerun-if-changed={git_dir}/HEAD");
        println!("cargo:rerun-if-changed={git_dir}/refs/heads");
    }
    println!("cargo:rerun-if-changed=build.rs");
}
