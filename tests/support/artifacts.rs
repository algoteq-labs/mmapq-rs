use std::path::{Path, PathBuf};
use std::process::Command;

fn outputs(package: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(package).unwrap()
        .map(|entry| entry.unwrap().path().join("out"))
        .filter(|path| path.is_dir())
        .collect()
}

pub fn add_dependencies(command: &mut Command, deps: &Path) {
    if deps.ends_with("build/libc") {
        for path in outputs(deps) {
            command.arg("-L").arg(format!("dependency={}", path.display()));
        }
    } else {
        command.arg("-L").arg(format!("dependency={}", deps.display()));
    }
}

/// The mmapq rlib in this test's profile that the probe's rustc
/// can link. Cargo keeps one rlib per configuration side by side (release with
/// and without LTO, or the same build under an earlier toolchain). An rlib
/// whose metadata names a different rustc cannot be linked by this one
/// (E0514), so it is skipped. Among the rest an integration test cannot learn
/// which one cargo built for it, so more than one is refused rather than
/// guessed (a newest-mtime pick once handed the probe the other
/// configuration's library).
pub fn artifacts() -> (PathBuf, PathBuf) {
    let exe = std::env::current_exe().unwrap();
    let dir = exe.parent().unwrap();
    let mut dirs = vec![dir.to_owned()];
    let mut deps = dir.to_owned();
    // Cargo with per-unit output directories puts this executable under
    // build/mmapq/<unit>/out and the library in a sibling unit.
    if dir.ends_with("out") {
        let package = dir.parent().unwrap().parent().unwrap();
        assert!(package.ends_with("build/mmapq"), "unexpected test path: {exe:?}");
        dirs = outputs(package);
        // libc is the crate's only Rust dependency. rustc selects its
        // precise hash from the search paths via the rlib metadata.
        deps = package.parent().unwrap().join("libc");
    }
    let version = Command::new("rustc").arg("--version").output().unwrap();
    assert!(version.status.success(), "rustc --version failed");
    let version = String::from_utf8(version.stdout).unwrap().trim().to_owned();
    let mut candidates: Vec<_> = dirs.iter().flat_map(|d| std::fs::read_dir(d).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap().to_str().unwrap().starts_with("libmmapq-")
            && path.extension().is_some_and(|extension| extension == "rlib"))
        .filter(|path| std::fs::read(path).unwrap()
            .windows(version.len()).any(|window| window == version.as_bytes()))
        .collect();
    candidates.sort();
    assert!(candidates.len() == 1,
        "expected exactly one libmmapq-*.rlib built by {version} in {}, found {}: {:?}; \
         run `cargo clean -p mmapq` with this run's profile flags (e.g. --release), \
         then re-run the tests",
        dir.display(), candidates.len(), candidates);
    (candidates.pop().unwrap(), deps)
}
