//! `std/deploy.docker` end to end (issue #117). Linux only (the test binary is mounted into the
//! container); skipped when Docker is not usable.

#![cfg(target_os = "linux")]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{WorkDir, http, run_cli, stderr, stdout};
use serde_json::Value;

/// glibc of `ubuntu-latest` (where the test binary is built), so the binary runs in the image.
const IMAGE: &str = "ubuntu:24.04";

const PIPELINE: &str = r#"version: 1
name: deploy-docker-e2e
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
    use: std/deploy.docker
    in: { package: package.package }
    with: { name: t, port: PORT, image: "IMAGE", mallops_bin: "BIN", ready_timeout_secs: 120 }
"#;

fn docker(args: &[&str]) -> std::process::Output {
    Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn docker_ok() -> bool {
    Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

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

fn record(wd: &WorkDir) -> Value {
    let b = std::fs::read(wd.path().join(".mallops-deploy/t.json")).unwrap();
    serde_json::from_slice(&b).unwrap()
}

fn container_id(name: &str) -> Option<String> {
    let out = docker(&["inspect", "--format", "{{.Id}}", name]);
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// Removes the deployment and any container of that name when the test ends.
struct Cleanup<'a>(&'a WorkDir);

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let name = std::fs::read(self.0.path().join(".mallops-deploy/t.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .and_then(|r| r["container"].as_str().map(str::to_owned));
        let _ = run_cli(self.0.path(), &["deploy", "stop", "t"]);
        if let Some(n) = name {
            docker(&["rm", "-f", &n]);
        }
    }
}

#[test]
fn deploy_docker_run_redeploy_stop_and_foreign_container() {
    if !docker_ok() {
        eprintln!("skipped: docker is not available");
        return;
    }
    let image = std::env::var("MALLOPS_TEST_DOCKER_IMAGE").unwrap_or_else(|_| IMAGE.into());
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write(
        "mallops.yaml",
        &PIPELINE
            .replace("PORT", &port.to_string())
            .replace("IMAGE", &image)
            .replace("BIN", common::BIN),
    );
    let _cleanup = Cleanup(&wd);
    let run = || run_cli(wd.path(), &["run"]);
    let ok = || {
        let out = run();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{}{}",
            stdout(&out),
            stderr(&out)
        );
    };

    ok();
    let rec = record(&wd);
    let name = rec["container"].as_str().unwrap().to_owned();
    let id1 = container_id(&name).unwrap();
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

    // Same package: the container is left alone.
    ok();
    assert_eq!(container_id(&name).as_deref(), Some(id1.as_str()));

    // Another package: a new container replaces it.
    wd.write("d.csv", &csv(true));
    ok();
    let rec2 = record(&wd);
    assert_ne!(rec2["package"], rec["package"]);
    let id2 = container_id(&name).unwrap();
    assert_ne!(id1, id2);

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(container_id(&name).is_none());
    let end = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(&addr).is_ok() {
        assert!(Instant::now() < end, "port still open");
        std::thread::sleep(Duration::from_millis(100));
    }

    // A foreign container with our name is refused, never removed.
    let started = docker(&[
        "run",
        "-d",
        "--name",
        &name,
        "--label",
        "mallops.deploy=other",
        &image,
        "sleep",
        "300",
    ]);
    assert!(started.status.success(), "{}", stderr(&started));
    let out = run();
    assert_eq!(out.status.code(), Some(1));
    let text = stdout(&out) + &stderr(&out);
    assert!(text.contains("not created by this deployment"), "{text}");
    assert!(container_id(&name).is_some(), "foreign container removed");
    docker(&["rm", "-f", &name]);
}
