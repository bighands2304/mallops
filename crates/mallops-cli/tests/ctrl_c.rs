//! Ctrl-C, SIGTERM or SIGHUP during `mallops run` cancel the run and kill the `std/external`
//! process group (issues #13, #156).

#![cfg(unix)]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{BIN, WorkDir};

/// Polls `cond` every 50 ms until it holds or `limit` elapses.
fn wait_until(limit: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    cond()
}

fn alive(pid: &str) -> bool {
    Command::new("kill")
        .args(["-0", pid])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

fn read_pid(path: &Path) -> Option<String> {
    let pid = std::fs::read_to_string(path).ok()?;
    let pid = pid.trim();
    (!pid.is_empty()).then(|| pid.to_owned())
}

#[test]
fn ctrl_c_cancels_run_and_kills_external_process_group() {
    signal_cancels_run_and_kills_external_process_group("INT");
}

#[test]
fn sigterm_cancels_run_and_kills_external_process_group() {
    signal_cancels_run_and_kills_external_process_group("TERM");
}

#[test]
fn sighup_cancels_run_and_kills_external_process_group() {
    signal_cancels_run_and_kills_external_process_group("HUP");
}

fn signal_cancels_run_and_kills_external_process_group(signal: &str) {
    let wd = WorkDir::new();
    let pid_file = wd.path().join("grandchild.pid");
    // The pid file path is `$1` (quoted), written atomically so `read_pid` never sees it partial.
    let script = r#"sleep 30 & echo $! > "$1.tmp" && mv "$1.tmp" "$1"; wait"#;
    let yaml = format!(
        "version: 1\nname: ctrl-c\nblocks:\n  train:\n    use: std/external\n    with:\n      \
         command: {}\n      inputs: {{}}\n      outputs: {{ model: model }}\n",
        serde_json::json!(["sh", "-c", script, "_", pid_file])
    );
    wd.write("mallops.yaml", &yaml);

    let mut mallops = Command::new(BIN)
        .current_dir(wd.path())
        .arg("run")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut grandchild = None;
    let started = wait_until(Duration::from_secs(30), || {
        grandchild = read_pid(&pid_file);
        grandchild.is_some()
    });
    if !started {
        let _ = mallops.kill();
        let out = mallops.wait_with_output().unwrap();
        panic!(
            "trainer never started; stderr:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let grandchild = grandchild.unwrap();

    let sent = Command::new("kill")
        .args([&format!("-{signal}"), &mallops.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());

    let exited = wait_until(Duration::from_secs(10), || {
        mallops.try_wait().unwrap().is_some()
    });
    if !exited {
        let _ = mallops.kill();
        let _ = Command::new("kill").args(["-9", &grandchild]).status();
        panic!("mallops did not exit within 10 s of SIG{signal}");
    }
    let out = mallops.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "stdout:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("1 cancelled"),
        "stdout:\n{}",
        String::from_utf8_lossy(&out.stdout)
    );

    let dead = wait_until(Duration::from_secs(5), || !alive(&grandchild));
    if !dead {
        let _ = Command::new("kill").args(["-9", &grandchild]).status();
        panic!("grandchild {grandchild} survived SIG{signal}");
    }
}
