use std::{env, path::PathBuf, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=FNSYNC_BUILD_VERSION");
    let base = env::var("CARGO_PKG_VERSION").unwrap();
    let version = env::var("FNSYNC_BUILD_VERSION").unwrap_or_else(|_| base.clone());
    if version != base {
        let revision = version
            .strip_prefix(&format!("{base}-"))
            .expect("FNSYNC_BUILD_VERSION must match the Cargo package version");
        let parts: Vec<_> = revision.split('.').collect();
        assert!(
            parts[0].len() == 8
                && parts.iter().all(|part| !part.is_empty()
                    && part.bytes().all(|b| b.is_ascii_digit())
                    && part.parse::<u64>().is_ok()),
            "FNSYNC_BUILD_VERSION must be <Cargo version>-YYYYMMDD[.N]"
        );
    }
    println!("cargo:rustc-env=FNSYNC_RELEASE_VERSION={version}");
    // Track linked-worktree HEAD, its branch ref and packed refs as well as
    // ordinary checkouts. Release archives without .git simply omit the hash.
    let mut refs = vec!["HEAD".to_owned(), "packed-refs".to_owned()];
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        refs.push(branch);
    }
    for name in refs {
        if let Some(path) = git(&["rev-parse", "--git-path", &name]) {
            let path = PathBuf::from(path);
            if path.exists() {
                println!("cargo:rerun-if-changed={}", path.display());
            }
        }
    }
    let commit = git(&["rev-parse", "--short=8", "HEAD"]).unwrap_or_default();
    println!("cargo:rustc-env=FNSYNC_BUILD_COMMIT={commit}");
}
