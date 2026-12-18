//! `examples/python-sdk` end to end (issue #121): two `std/external` blocks written with the
//! Python SDK, run and fully cached on rerun. Skipped when no Python interpreter is found.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::fs;
use std::path::Path;
use std::process::Command;

use common::{BIN, WorkDir, stderr, stdout};

const PYTHON: &str = if cfg!(windows) { "python" } else { "python3" };

fn python_available() -> bool {
    let ok = Command::new(PYTHON)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("skipped: `{PYTHON}` not found in PATH");
    }
    ok
}

/// Runs the CLI with an absolute `PYTHONPATH` to the SDK (the child env is cleared otherwise).
fn run(cwd: &Path) -> std::process::Output {
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/src");
    Command::new(BIN)
        .current_dir(cwd)
        .args(["run", "-f", "mallops.yaml"])
        .env("PYTHONPATH", sdk)
        .output()
        .expect("failed to execute mallops binary")
}

#[test]
fn python_sdk_example_run_and_cache() {
    if !python_available() {
        return;
    }
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/python-sdk");
    let wd = WorkDir::new();
    for rel in ["make.py", "stats.py"] {
        wd.write(rel, &fs::read_to_string(src.join(rel)).unwrap());
    }
    let yaml = fs::read_to_string(src.join("mallops.yaml")).unwrap();
    wd.write("mallops.yaml", &yaml.replace("python3", PYTHON));

    let first = run(wd.path());
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert!(
        stdout(&first).contains("2 executed, 0 cached"),
        "{}",
        stdout(&first)
    );
    let second = run(wd.path());
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert!(
        stdout(&second).contains("0 executed, 2 cached"),
        "{}",
        stdout(&second)
    );
}
