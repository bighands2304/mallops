//! `std/deploy.local` and `mallops deploy stop` end to end (issue #117).

#![cfg(unix)]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

use common::{
    WorkDir, alive, csv, deploy_pipeline, deploy_record as record, free_port, http, run_cli,
    stderr, stdout, wait_until,
};
use serde_json::Value;

/// `with.transport` wins over `serve.transport: grpc`.
fn pipeline(port: u16) -> String {
    with_transport(port, ", transport: http")
}

fn with_transport(port: u16, with: &str) -> String {
    deploy_pipeline(&format!(
        "use: std/deploy.local\n    with: {{ name: t, port: {port}, ready_timeout_secs: 90{with} }}"
    )) + "serve: { package: package.package, transport: grpc }\n"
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

#[test]
fn deploy_local_run_redeploy_stop() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &pipeline(port));
    let _stop = Stop(wd.path());
    let run = || {
        let out = run_cli(wd.path(), &["run"]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
        stdout(&out)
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

    // Same package: the server is left alone, and deploy is never served from the cache.
    let out = run();
    let line = |name: &str| {
        out.lines()
            .find(|l| l.contains(name))
            .unwrap_or("")
            .to_owned()
    };
    assert!(line("package").contains("(cached)"), "{out}");
    assert!(!line("deploy").contains("(cached)"), "{out}");
    assert_eq!(record(&wd)["pid"].as_u64(), Some(pid));

    // Another package: the old server dies, a new one answers.
    wd.write("d.csv", &csv(true));
    run();
    let rec2 = record(&wd);
    let pid2 = rec2["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid);
    assert_ne!(rec2["package"], rec["package"]);
    assert!(
        wait_until(Duration::from_secs(15), || !alive(pid)),
        "timed out: old server exit"
    );
    assert_eq!(get(&addr, "/health")["pid"].as_u64(), Some(pid2));

    let list = run_cli(wd.path(), &["deploy", "list", "--json"]);
    assert_eq!(list.status.code(), Some(0), "{}", stderr(&list));
    let list: Value = serde_json::from_str(&stdout(&list)).unwrap();
    let d = &list["deployments"][0];
    assert_eq!(
        (d["name"].as_str(), d["status"].as_str(), d["pid"].as_u64()),
        (Some("t"), Some("running"), Some(pid2))
    );
    assert_eq!(d["package"], rec2["package"]);

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(
        wait_until(Duration::from_secs(15), || TcpStream::connect(&addr)
            .is_err()),
        "timed out: port closed"
    );
    assert!(!wd.path().join(".mallops-deploy/t.json").exists());

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("no deployment named `t`"),
        "{}",
        stderr(&out)
    );
}

/// Without `with.transport` the deploy follows `serve.transport: grpc`.
#[test]
fn deploy_local_grpc_run_redeploy_stop() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &with_transport(port, ""));
    let _stop = Stop(wd.path());
    let run = || {
        let out = run_cli(wd.path(), &["run"]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    };
    let listed = || {
        let out = run_cli(wd.path(), &["deploy", "list", "--json"]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
        let v: Value = serde_json::from_str(&stdout(&out)).unwrap();
        v["deployments"][0].clone()
    };

    run();
    let rec = record(&wd);
    let pid = rec["pid"].as_u64().unwrap();
    assert_eq!(rec["endpoint"], format!("grpc://{addr}"));
    let d = listed();
    assert_eq!(
        (d["status"].as_str(), d["transport"].as_str()),
        (Some("running"), Some("grpc"))
    );
    let log = std::fs::read_to_string(wd.path().join(".mallops-deploy/t.log")).unwrap();
    assert!(log.contains("grpc://"), "{log}");

    run();
    assert_eq!(record(&wd)["pid"].as_u64(), Some(pid));

    wd.write("d.csv", &csv(true));
    run();
    let pid2 = record(&wd)["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid);
    assert!(
        wait_until(Duration::from_secs(15), || !alive(pid)),
        "timed out: old server exit"
    );
    assert_eq!(listed()["status"], "running");

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(stdout(&out).contains("stopped"), "{}", stdout(&out));
    assert!(
        wait_until(Duration::from_secs(15), || TcpStream::connect(&addr)
            .is_err()),
        "timed out: port closed"
    );
    assert!(!wd.path().join(".mallops-deploy/t.json").exists());
}

/// A server that cannot start (port taken) fails the run and leaves no record.
#[test]
fn deploy_local_failed_start_leaves_no_record() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &pipeline(port));
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(wd.path().join(".mallops-deploy/t.log").exists());
    assert!(!wd.path().join(".mallops-deploy/t.json").exists());
    let text = common::stdout(&out) + &stderr(&out);
    assert!(text.contains("server exited"), "{text}");
}

/// A redeploy whose new server cannot start stops the old one and leaves no stale record.
#[test]
fn deploy_local_failed_redeploy_leaves_no_record() {
    let (port, taken) = (
        free_port(),
        std::net::TcpListener::bind("127.0.0.1:0").unwrap(),
    );
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &pipeline(port));
    let _stop = Stop(wd.path());
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let pid = record(&wd)["pid"].as_u64().unwrap();

    wd.write(
        "mallops.yaml",
        &pipeline(taken.local_addr().unwrap().port()),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(!wd.path().join(".mallops-deploy/t.json").exists());
    assert!(
        wait_until(Duration::from_secs(15), || !alive(pid)),
        "timed out: old server exit"
    );
}

/// `deploy list` text and JSON: no deployments, then a record whose server is gone (stale).
#[test]
fn deploy_list_snapshots() {
    let wd = WorkDir::new();
    assert_eq!(common::ok(&wd, &["deploy", "list"]), "no deployments\n");
    assert_eq!(
        common::ok(&wd, &["deploy", "list", "--json"]),
        "{\n  \"deployments\": []\n}\n"
    );
    // Not a record: ignored.
    wd.write(".mallops-deploy/old.log", "x");
    // Nothing listens on port 1.
    wd.write(
        ".mallops-deploy/gone.json",
        &format!(
            r#"{{"target":"local","name":"gone","package":"{}","endpoint":"http://127.0.0.1:1","pid":999999}}"#,
            "ab".repeat(32)
        ),
    );
    insta::assert_snapshot!("deploy_list_text", common::ok(&wd, &["deploy", "list"]));
    insta::assert_snapshot!(
        "deploy_list_json",
        common::ok(&wd, &["deploy", "list", "--json"])
    );

    wd.write(".mallops-deploy/bad.json", "{");
    let out = run_cli(wd.path(), &["deploy", "list"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("bad.json"), "{}", stderr(&out));
}
