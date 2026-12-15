//! `std/deploy.local` and `mallops deploy stop` end to end (issue #117).

#![cfg(unix)]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::net::TcpStream;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use common::{WorkDir, http, run_cli, stderr};
use serde_json::Value;

const PIPELINE: &str = r#"version: 1
name: deploy-e2e
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  features:
    use: std/preprocess.tabular
    in: { data: raw.dataset }
    with: { target: y, steps: [ { split: { test: 0.25, seed: 1 } } ] }
  model:
    use: std/train.smartcore
    in: { train: features.train }
    with: { algorithm: logistic_regression, target: y }
  package:
    use: std/package
    in: { model: model.model, preprocess: features.transform }
  deploy:
    use: std/deploy.local
    in: { package: package.package }
    with: { name: t, port: PORT, ready_timeout_secs: 90 }
"#;

fn csv(extra: bool) -> String {
    let mut s = String::from("x1,x2,y\n");
    for i in 0..40 {
        let y = i % 2;
        s += &format!(
            "{},{},{y}\n",
            f64::from(y) * 2.0 + f64::from(i) / 40.0,
            f64::from(i % 7) / 7.0
        );
    }
    if extra {
        s += "0.5,0.5,1\n";
    }
    s
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Stops the deployment when the test ends, even on a panic.
struct Stop<'a>(&'a Path);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        let _ = run_cli(self.0, &["deploy", "stop", "t"]);
    }
}

fn get(addr: &str, path: &str) -> Value {
    let res = http(
        addr,
        &format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"),
    );
    assert!(res.starts_with("HTTP/1.1 200"), "GET {path} is not 200");
    serde_json::from_str(res.split_once("\r\n\r\n").unwrap().1).unwrap()
}

fn alive(pid: u64) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap()
        .success()
}

fn wait_until(what: &str, mut ok: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(15);
    while !ok() {
        assert!(Instant::now() < end, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn record(wd: &WorkDir) -> Value {
    let b = std::fs::read(wd.path().join(".mallops-deploy/t.json")).unwrap();
    serde_json::from_slice(&b).unwrap()
}

#[test]
fn deploy_local_run_redeploy_stop() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &PIPELINE.replace("PORT", &port.to_string()));
    let _stop = Stop(wd.path());
    let run = || {
        let out = run_cli(wd.path(), &["run"]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    };

    run();
    let rec = record(&wd);
    let pid = rec["pid"].as_u64().unwrap();
    assert_eq!(rec["target"], "local");
    assert_eq!(rec["endpoint"], format!("http://{addr}"));
    let health = get(&addr, "/health");
    assert_eq!(
        (health["pid"].as_u64(), &health["package"]),
        (Some(pid), &rec["package"])
    );
    let body = r#"{"x1":0.5,"x2":0.1}"#;
    let res = http(
        &addr,
        &format!(
            "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(res.starts_with("HTTP/1.1 200"), "POST /predict is not 200");

    // Same package: the server is left alone.
    run();
    assert_eq!(record(&wd)["pid"].as_u64(), Some(pid));

    // Another package: the old server dies, a new one answers.
    wd.write("d.csv", &csv(true));
    run();
    let rec2 = record(&wd);
    let pid2 = rec2["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid);
    assert_ne!(rec2["package"], rec["package"]);
    wait_until("old server exit", || !alive(pid));
    assert_eq!(get(&addr, "/health")["pid"].as_u64(), Some(pid2));

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    wait_until("port closed", || TcpStream::connect(&addr).is_err());
    assert!(!wd.path().join(".mallops-deploy/t.json").exists());

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("no deployment named `t`"),
        "{}",
        stderr(&out)
    );
}

/// A server that cannot start (port taken) fails the run and leaves no record.
#[test]
fn deploy_local_failed_start_leaves_no_record() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &PIPELINE.replace("PORT", &port.to_string()));
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(wd.path().join(".mallops-deploy/t.log").exists());
    assert!(!wd.path().join(".mallops-deploy/t.json").exists());
    let text = common::stdout(&out) + &stderr(&out);
    assert!(text.contains("server exited"), "{text}");
}
