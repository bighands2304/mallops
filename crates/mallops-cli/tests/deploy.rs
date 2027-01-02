//! `std/deploy.local` and `mallops deploy stop` end to end (issue #117).

#![cfg(unix)]

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

use common::{
    BIN, SERVE_TOKEN, WorkDir, alive, api_get, assert_error, control_api, csv, deploy_pipeline,
    deploy_record as record, finish, free_port, http, run_cli, stderr, stdout, wait_until,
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

/// `GET /v1/deployments/{name}/metrics` on a real deployment with a token and an input profile.
#[test]
fn api_reads_metrics_and_drift_of_a_deployment() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    let yaml = pipeline(port)
        .replace(
            "with: { name: t,",
            "with: { name: t, auth_token_secret: SERVE_TOKEN,",
        )
        .replace(
            "  package:\n    use: std/package\n    in: { model: model.model, preprocess: features.transform }",
            "  inputs:\n    use: std/monitor.profile\n    in: { data: raw.dataset }\n    \
             with: { columns: [x1, x2], window: 10, consecutive: 1 }\n  \
             package:\n    use: std/package\n    \
             in: { model: model.model, preprocess: features.transform, profile: inputs.step }",
        );
    assert!(yaml.contains("std/monitor.profile") && yaml.contains("SERVE_TOKEN"));
    wd.write("mallops.yaml", &yaml);
    let _stop = Stop(wd.path());
    let out = std::process::Command::new(BIN)
        .current_dir(wd.path())
        .arg("run")
        .env("MALLOPS_SECRET_SERVE_TOKEN", SERVE_TOKEN)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let rec = record(&wd);

    let predict = |body: &str| {
        let res = http(
            &addr,
            &format!(
                "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
                 Authorization: Bearer {SERVE_TOKEN}\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{body}",
                body.len()
            ),
        );
        res.split(' ').nth(1).unwrap().to_owned()
    };
    // 12 rows out of range: one full window of 10 and 2 rows in the open one.
    let rows = [r#"{"x1":100.0,"x2":0.1}"#; 11].join(",");
    assert_eq!(predict(&format!("[{rows}]")), "200");
    assert_eq!(predict(r#"{"x1":100.0,"x2":0.1}"#), "200");
    assert_eq!(predict("{"), "400");

    let api = control_api(&wd, Some(SERVE_TOKEN));
    let (st, body) = api_get(&api, "/v1/deployments/t/metrics");
    assert_eq!(st, 200, "{body}");
    let m: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(m["name"], "t");
    assert_eq!(m["package"]["id"], rec["package"]);
    assert_eq!(m["package"]["flavor"], "smartcore-logistic");
    assert_eq!(
        m["requests"],
        serde_json::json!([
            { "route": "/predict", "status": "200", "count": 2 },
            { "route": "/predict", "status": "400", "count": 1 },
        ])
    );
    let d = &m["duration_seconds"];
    assert_eq!(d["count"], 3);
    assert!(d["sum"].as_f64().unwrap() > 0.0, "{d}");
    let buckets = d["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 13);
    assert_eq!(buckets[12]["count"], 3);
    assert_eq!((&m["in_flight"], &m["swaps"]["ok"]), (&0.into(), &1.into()));
    let drift = &m["drift"]["profile"];
    assert_eq!((&drift["window"], &drift["rows"]), (&10.into(), &2.into()));
    assert_eq!(drift["columns"]["x1"]["out"], 1.0);
    assert_eq!(drift["columns"]["x1"]["drifting"], true);
    assert_eq!(drift["columns"]["x2"]["drifting"], false);

    assert_error(&api, "nope", 404, "deployment_not_found");
    assert_error(&api, "BAD!", 400, "invalid_deployment_name");
    assert_error(&api, "..%2Fx", 400, "invalid_deployment_name");
    wd.write(
        ".mallops-deploy/g.json",
        r#"{"target":"local","name":"g","package":"P","endpoint":"grpc://127.0.0.1:1","pid":999999}"#,
    );
    assert_error(&api, "g", 409, "metrics_unavailable");
    finish(api);

    let unset = control_api(&wd, None);
    assert_error(&unset, "t", 409, "secret_missing");
    finish(unset);
    let other = control_api(&wd, Some("another-token"));
    assert_error(&other, "t", 409, "token_rejected");
    finish(other);

    let pid = rec["pid"].as_u64().unwrap();
    assert!(
        std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        wait_until(Duration::from_secs(15), || TcpStream::connect(&addr)
            .is_err()),
        "timed out: port closed"
    );
    let api = control_api(&wd, Some(SERVE_TOKEN));
    assert_error(&api, "t", 409, "not_running");
    finish(api);
    let log = std::fs::read_to_string(wd.path().join(".mallops-deploy/t.log")).unwrap();
    assert!(!log.contains(SERVE_TOKEN), "token in the deployment log");
}

/// Pipeline with `build:` and `inference:` deploying `inference.package` locally.
fn graph_pipeline(source: &str, port: u16, extra_with: &str) -> String {
    format!(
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
  src: {{ use: {source} }}
  out: {{ use: std/sink.reply }}
  deploy:
    use: std/deploy.local
    with: {{ name: t, port: {port}, ready_timeout_secs: 90{extra_with} }}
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
    )
}

/// Deploying an HTTP `mallops-graph` package: predict, API `/metrics` (`drift: {}`), idempotent
/// redeploy, restart on `trust_package_io` change, and stop.
#[test]
fn deploy_local_graph_http_metrics_redeploy_and_trust_package_io() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write(
        "mallops.yaml",
        &graph_pipeline("std/source.http", port, ", auth_token_secret: SERVE_TOKEN"),
    );
    let _stop = Stop(wd.path());
    let run = || {
        let out = std::process::Command::new(BIN)
            .current_dir(wd.path())
            .arg("run")
            .env("MALLOPS_SECRET_SERVE_TOKEN", SERVE_TOKEN)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    };

    run();
    let rec = record(&wd);
    let pid = rec["pid"].as_u64().unwrap();
    assert_eq!(rec["endpoint"], format!("http://{addr}"));
    assert!(rec.get("trust_package_io").is_none());

    let body = r#"{"x1":0.5,"x2":0.1}"#;
    let res = http(
        &addr,
        &format!(
            "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
             Authorization: Bearer {SERVE_TOKEN}\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(res.starts_with("HTTP/1.1 200"), "{res}");

    // `GET /v1/deployments/t/metrics` returns `drift: {}` for a graph without monitors.
    let api = control_api(&wd, Some(SERVE_TOKEN));
    let (st, body) = api_get(&api, "/v1/deployments/t/metrics");
    assert_eq!(st, 200, "{body}");
    let m: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(m["name"], "t");
    assert_eq!(m["package"]["id"], rec["package"]);
    assert_eq!(m["package"]["flavor"], "mallops-graph");
    assert_eq!(
        m["requests"],
        serde_json::json!([{ "route": "/predict", "status": "200", "count": 1 }])
    );
    assert_eq!(m["drift"], serde_json::json!({}));
    finish(api);

    // Nothing changed: same pid.
    run();
    assert_eq!(record(&wd)["pid"].as_u64(), Some(pid));

    // Changing `trust_package_io` restarts the server and records it.
    wd.write(
        "mallops.yaml",
        &graph_pipeline(
            "std/source.http",
            port,
            ", auth_token_secret: SERVE_TOKEN, trust_package_io: true",
        ),
    );
    run();
    let rec2 = record(&wd);
    let pid2 = rec2["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid);
    assert_eq!(rec2["trust_package_io"], true);
    assert!(
        wait_until(Duration::from_secs(15), || !alive(pid)),
        "timed out: old server exit"
    );
    assert_eq!(get(&addr, "/health")["pid"].as_u64(), Some(pid2));

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(
        wait_until(Duration::from_secs(15), || TcpStream::connect(&addr)
            .is_err()),
        "timed out: port closed"
    );
}

/// `GET /v1/deployments/{name}/metrics` returns the per-node drift map for a monitored graph.
#[test]
fn deploy_local_graph_with_monitor_reports_drift_map_in_api() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write(
        "mallops.yaml",
        &format!(
            r#"version: 1
name: deploy-graph-monitor
blocks:
  raw: {{ use: std/ingest.csv, with: {{ path: d.csv }} }}
  watch:
    use: std/monitor.profile
    with: {{ window: 10, consecutive: 1 }}
  features:
    use: std/preprocess.tabular
    with: {{ target: y, steps: [ {{ split: {{ test: 0.25, seed: 1 }} }} ] }}
  model:
    use: std/train.smartcore
    with: {{ algorithm: logistic_regression, target: y }}
  src: {{ use: std/source.http }}
  out: {{ use: std/sink.reply }}
  deploy:
    use: std/deploy.local
    with: {{ name: t, port: {port}, ready_timeout_secs: 90 }}
build:
  raw: {{}}
  watch: {{ data: raw.dataset }}
  features: {{ data: raw.dataset }}
  model: {{ train: features.train }}
  deploy: {{ package: inference.package }}
inference:
  src: {{}}
  watch: {{ data: src.rows }}
  features: {{ data: watch.rows }}
  model: {{ data: features.rows }}
  out: {{ data: model.rows }}
"#
        ),
    );
    let _stop = Stop(wd.path());
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let rec = record(&wd);

    let rows = [r#"{"x1":100.0,"x2":0.1}"#; 12].join(",");
    let body = format!("[{rows}]");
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
    let m: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(m["package"]["id"], rec["package"]);
    assert_eq!(m["package"]["flavor"], "mallops-graph");
    let watch = &m["drift"]["watch"];
    assert_eq!((&watch["window"], &watch["rows"]), (&10.into(), &2.into()));
    assert_eq!(watch["columns"]["x1"]["out"], 1.0);
    assert_eq!(watch["columns"]["x1"]["drifting"], true);
    assert_eq!(watch["columns"]["x2"]["drifting"], false);
    finish(api);
}

/// Deploying a gRPC `mallops-graph` package: no `with.transport`, idempotent redeploy, stop.
#[test]
fn deploy_local_graph_grpc_run_redeploy_stop() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &graph_pipeline("std/source.grpc", port, ""));
    let _stop = Stop(wd.path());
    let run = || {
        let out = run_cli(wd.path(), &["run"]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    };

    run();
    let rec = record(&wd);
    let pid = rec["pid"].as_u64().unwrap();
    assert_eq!(rec["endpoint"], format!("grpc://{addr}"));
    let out = run_cli(wd.path(), &["deploy", "list", "--json"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let list: Value = serde_json::from_str(&stdout(&out)).unwrap();
    let d = &list["deployments"][0];
    assert_eq!(
        (d["status"].as_str(), d["transport"].as_str()),
        (Some("running"), Some("grpc"))
    );

    // Nothing changed: same pid.
    run();
    assert_eq!(record(&wd)["pid"].as_u64(), Some(pid));

    let out = run_cli(wd.path(), &["deploy", "stop", "t"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(
        wait_until(Duration::from_secs(15), || TcpStream::connect(&addr)
            .is_err()),
        "timed out: port closed"
    );
}

/// Errors on a `mallops-graph` package fail before stopping the running server: `with.transport`,
/// unsupported source, missing permissions, missing `env` variable, and missing secret.
#[test]
fn deploy_local_graph_errors_keep_the_old_server() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv(false));
    wd.write("mallops.yaml", &graph_pipeline("std/source.http", port, ""));
    let _stop = Stop(wd.path());
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let rec = record(&wd);

    let check_fails = |yaml: &str, env: &[(&str, &str)], want: &[&str], forbid: &[&str]| {
        wd.write("mallops.yaml", yaml);
        let mut cmd = std::process::Command::new(BIN);
        cmd.current_dir(wd.path())
            .arg("run")
            .env_remove("DEPLOY_TEST_ENV")
            .env_remove("MALLOPS_SECRET_DEPLOY_TEST_SECRET");
        for (k, v) in env {
            cmd.env(k, v);
        }
        let out = cmd.output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{}", stdout(&out));
        let text = stdout(&out) + &stderr(&out);
        for w in want {
            assert!(text.contains(w), "missing `{w}` in:\n{text}");
        }
        for f in forbid {
            assert!(!text.contains(f), "unexpected `{f}` in:\n{text}");
        }
        assert_eq!(record(&wd), rec);
        assert_eq!(get(&addr, "/health")["pid"], rec["pid"]);
    };

    // 1. `with.transport` is forbidden with a graph package.
    check_fails(
        &graph_pipeline("std/source.http", port, ", transport: http"),
        &[],
        &["remove `with.transport`"],
        &[],
    );

    let hand_made_pipeline = |summary: &str, deploy_with: &str| {
        let script = format!(
            "mkdir p && printf '{{\"schema_version\":2,\"flavor\":\"mallops-graph\"}}' > p/package.json && \
             printf '{{\"protocol_version\":1,\"status\":\"produced\",\"outputs\":{{\"package\":{{\"path\":\"p\",\"kind\":\"package\",\"format\":\"dir\",\"flavor\":\"mallops-graph\",\"metadata\":{{\"inference\":{summary}}}}}}}}}' > outputs.json"
        );
        let script_yaml = serde_json::to_string(&script).unwrap();
        format!(
            "version: 1\nname: deploy-e2e\nblocks:\n  package:\n    use: std/external\n    \
             with:\n      command: [sh, -c, {script_yaml}]\n      inputs: {{}}\n      \
             outputs: {{ package: package }}\n  deploy:\n    use: std/deploy.local\n    \
             in: {{ package: package.package }}\n    with: {{ name: t, port: {port}{deploy_with} }}\n"
        )
    };

    // 2. Unsupported source (manifest-only).
    check_fails(
        &hand_made_pipeline(
            r#"{"source":"std/source.mqtt","sinks":["std/sink.mqtt"],"flavors":[],"code":[],"env":[],"secrets":[],"connections":[],"tls_files":[]}"#,
            "",
        ),
        &[],
        &["std/source.mqtt"],
        &[],
    );

    // 3. Missing permissions (manifest with `code` and `env`/`secrets`): deploy hints, never flags or signature.
    check_fails(
        &hand_made_pipeline(
            r#"{"source":"std/source.http","sinks":["std/sink.reply"],"flavors":[],"code":["post"],"env":["NEEDED_ENV"],"secrets":["NEEDED_SECRET"],"connections":[],"tls_files":[]}"#,
            "",
        ),
        &[],
        &[
            "code: post",
            "env: NEEDED_ENV",
            "secrets: NEEDED_SECRET",
            "with.trust_unsafe_flavors: true",
            "with.trust_package_io: true",
        ],
        &[
            "--trust-unsafe-flavors",
            "--trust-package-io",
            "--require-signature",
        ],
    );

    // 4 & 5. Real graph package with inference-only `std/external` declaring `env` and `secrets`:
    // `InferencePackage::load` succeeds, then unset env / secret fails before touching the server.
    wd.write("s.py", "# dummy\n");
    let script_pipeline = format!(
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
  post:
    use: std/external
    with:
      command: [python3, ./s.py]
      files: [s.py]
      inputs: {{ data: dataset }}
      outputs: {{}}
      env: [DEPLOY_TEST_ENV]
      secrets: [DEPLOY_TEST_SECRET]
  out: {{ use: std/sink.reply }}
  deploy:
    use: std/deploy.local
    with: {{ name: t, port: {port}, trust_unsafe_flavors: true, trust_package_io: true }}
build:
  raw: {{}}
  features: {{ data: raw.dataset }}
  model: {{ train: features.train }}
  deploy: {{ package: inference.package }}
inference:
  src: {{}}
  features: {{ data: src.rows }}
  model: {{ data: features.rows }}
  post: {{ data: model.rows }}
  out: {{ data: post.rows }}
"#
    );
    check_fails(
        &script_pipeline,
        &[],
        &["missing environment variable `DEPLOY_TEST_ENV`"],
        &[],
    );
    check_fails(
        &script_pipeline,
        &[("DEPLOY_TEST_ENV", "value-must-not-leak")],
        &["DEPLOY_TEST_SECRET"],
        &["value-must-not-leak"],
    );
}
