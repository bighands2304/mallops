//! `std/deploy.docker` end to end (issue #117). Linux only (the test binary is mounted into the
//! container); skipped when Docker is not usable.

#![cfg(target_os = "linux")]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{
    BIN, SERVE_TOKEN, WorkDir, api_get, assert_error, control_api, csv, deploy_pipeline,
    deploy_record as record, finish, free_port, http, run_cli, stderr, stdout,
};

/// Image of the host distro (`<ID>:<VERSION_ID>` from `/etc/os-release`): the test binary is
/// mounted into the container, so its glibc must not be older than the host's.
fn host_image() -> String {
    let os = std::fs::read_to_string("/etc/os-release").unwrap_or_default();
    let field = |k: &str| {
        os.lines()
            .find_map(|l| l.strip_prefix(k)?.strip_prefix('='))
            .map(|v| v.trim_matches('"').to_owned())
    };
    match (field("ID"), field("VERSION_ID")) {
        (Some(id), Some(version)) => format!("{id}:{version}"),
        _ => "ubuntu:latest".into(),
    }
}

fn pipeline(port: u16, image: &str) -> String {
    deploy_pipeline(&format!(
        "use: std/deploy.docker\n    with: {{ name: t, port: {port}, image: \"{image}\", \
         mallops_bin: \"{}\", ready_timeout_secs: 120 }}",
        common::BIN
    ))
}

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

fn container_id(name: &str) -> Option<String> {
    let out = docker(&["inspect", "--format", "{{.Id}}", name]);
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// Removes the deployment and the containers of the test when it ends, even on a panic.
struct Cleanup<'a>(&'a WorkDir, std::cell::RefCell<Vec<String>>);

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let _ = run_cli(self.0.path(), &["deploy", "stop", "t"]);
        for n in self.1.borrow().iter() {
            docker(&["rm", "-f", n]);
        }
    }
}

#[test]
fn deploy_docker_run_redeploy_stop_and_foreign_container() {
    if !docker_ok() {
        eprintln!("skipped: docker is not available");
        return;
    }
    let image = std::env::var("MALLOPS_TEST_DOCKER_IMAGE").unwrap_or_else(|_| host_image());
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &pipeline(port, &image));
    let cleanup = Cleanup(&wd, Default::default());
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
    cleanup.1.borrow_mut().push(name.clone());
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

/// The gRPC variant of the run and stop above; the rest does not depend on the transport.
#[test]
fn deploy_docker_grpc_run_list_stop() {
    if !docker_ok() {
        eprintln!("skipped: docker is not available");
        return;
    }
    let image = std::env::var("MALLOPS_TEST_DOCKER_IMAGE").unwrap_or_else(|_| host_image());
    let port = free_port();
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    // Another work directory, so another container name (the label suffix differs).
    wd.write(
        "mallops.yaml",
        &(pipeline(port, &image) + "serve: { package: package.package, transport: grpc }\n"),
    );
    let cleanup = Cleanup(&wd, Default::default());

    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}{}",
        stdout(&out),
        stderr(&out)
    );
    let rec = record(&wd);
    let name = rec["container"].as_str().unwrap().to_owned();
    cleanup.1.borrow_mut().push(name.clone());
    assert_eq!(rec["endpoint"], format!("grpc://127.0.0.1:{port}"));
    let out = run_cli(wd.path(), &["deploy", "list", "--json"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let list: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    let d = &list["deployments"][0];
    assert_eq!(
        (d["status"].as_str(), d["transport"].as_str()),
        (Some("running"), Some("grpc"))
    );

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(container_id(&name).is_none());
}

/// The control API reads a container's metrics with the deployment's token, and no longer once
/// the container is stopped.
#[test]
fn deploy_docker_metrics_through_the_api() {
    if !docker_ok() {
        eprintln!("skipped: docker is not available");
        return;
    }
    let image = std::env::var("MALLOPS_TEST_DOCKER_IMAGE").unwrap_or_else(|_| host_image());
    let port = free_port();
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    let yaml = pipeline(port, &image).replace(
        "with: { name: t,",
        "with: { name: t, auth_token_secret: SERVE_TOKEN,",
    );
    assert!(yaml.contains("SERVE_TOKEN"));
    wd.write("mallops.yaml", &yaml);
    let cleanup = Cleanup(&wd, Default::default());
    let out = Command::new(BIN)
        .current_dir(wd.path())
        .arg("run")
        .env("MALLOPS_SECRET_SERVE_TOKEN", SERVE_TOKEN)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let rec = record(&wd);
    let name = rec["container"].as_str().unwrap().to_owned();
    cleanup.1.borrow_mut().push(name.clone());

    let api = control_api(&wd, Some(SERVE_TOKEN));
    let (st, body) = api_get(&api, "/v1/deployments/t/metrics");
    assert_eq!(st, 200, "{body}");
    let m: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(m["package"]["id"], rec["package"]);

    let out = docker(&["stop", &name]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_error(&api, "t", 409, "not_running");
    finish(api);
}

/// Deploying an HTTP `mallops-graph` package in Docker: predict, API `/metrics`, and stop.
#[test]
fn deploy_docker_graph_http_run_metrics_stop() {
    if !docker_ok() {
        eprintln!("skipped: docker is not available");
        return;
    }
    let image = std::env::var("MALLOPS_TEST_DOCKER_IMAGE").unwrap_or_else(|_| host_image());
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write(
        "mallops.yaml",
        &format!(
            r#"version: 1
name: deploy-graph
blocks:
  raw: {{ use: std/ingest.csv, with: {{ path: d.csv }} }}
  features:
    use: std/preprocess.tabular
    with: {{ target: y, steps: [ {{ split: {{ test: 0.25, seed: 1 }} }} ] }}
  model:
    use: std/train.smartcore
    with: {{ algorithm: logistic_regression, target: y }}
  src: {{ use: std/source.http }}
  out: {{ use: std/sink.reply }}
  deploy:
    use: std/deploy.docker
    with: {{ name: t, port: {port}, image: "{image}", mallops_bin: "{BIN}", ready_timeout_secs: 120 }}
build:
  raw: {{}}
  features: {{ data: raw.dataset }}
  model: {{ train: features.train }}
  deploy: {{ package: inference.package }}
inference:
  src: {{}}
  features: {{ data: src.rows }}
  model: {{ data: features.rows }}
  out: {{ data: model.rows }}
"#
        ),
    );
    let cleanup = Cleanup(&wd, Default::default());
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}{}",
        stdout(&out),
        stderr(&out)
    );
    let rec = record(&wd);
    let name = rec["container"].as_str().unwrap().to_owned();
    cleanup.1.borrow_mut().push(name.clone());

    let body = r#"{"x1":0.5,"x2":0.1}"#;
    let res = http(
        &addr,
        &format!(
            "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(res.starts_with("HTTP/1.1 200"), "{res}");

    let api = control_api(&wd, None);
    let (st, body) = api_get(&api, "/v1/deployments/t/metrics");
    assert_eq!(st, 200, "{body}");
    let m: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(m["package"]["id"], rec["package"]);
    assert_eq!(m["package"]["flavor"], "mallops-graph");
    assert_eq!(m["drift"], serde_json::json!({}));
    finish(api);

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(container_id(&name).is_none());
}
