//! `mallops serve` end to end (issue #17): run a minimal pipeline, serve its package, survive
//! SIGHUP, stop on SIGTERM.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use common::{WorkDir, run_cli, stderr};

const PIPELINE: &str = r#"version: 1
name: serve-e2e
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
serve: { package: package.package, port: 0 }
"#;

fn csv() -> String {
    let mut s = String::from("x1,x2,y\n");
    for i in 0..40 {
        let y = i % 2;
        s += &format!(
            "{},{},{y}\n",
            f64::from(y) * 2.0 + f64::from(i) / 40.0,
            f64::from(i % 7) / 7.0
        );
    }
    s
}

#[test]
fn serve_errors_without_run_or_with_memory_store() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", PIPELINE);
    std::fs::create_dir(wd.path().join(".mallops")).unwrap();
    let out = run_cli(wd.path(), &["serve"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("error: no successful run: run `mallops run` first"),
        "{}",
        stderr(&out)
    );

    let wd = WorkDir::new();
    wd.write("mallops.yaml", PIPELINE);
    let out = run_cli(wd.path(), &["serve"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("error: store not found: "),
        "{}",
        stderr(&out)
    );
    assert!(
        !wd.path().join(".mallops").exists(),
        "serve created the store"
    );

    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &PIPELINE.replace("blocks:", "store: { kind: memory }\nblocks:"),
    );
    let out = run_cli(wd.path(), &["serve"]);
    assert!(
        stderr(&out).contains("error: serve needs a persistent store"),
        "{}",
        stderr(&out)
    );

    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &PIPELINE.replace(
            "blocks:",
            "store: { kind: object, path: \"memory://\" }\nblocks:",
        ),
    );
    let out = run_cli(wd.path(), &["serve"]);
    assert!(
        stderr(&out).contains("error: serve needs a persistent store"),
        "{}",
        stderr(&out)
    );
}

#[cfg(unix)]
#[test]
fn serve_e2e_health_sighup_sigterm() {
    use std::process::Command;
    use std::time::Duration;

    let wd = WorkDir::new();
    wd.write("d.csv", &csv());
    wd.write("mallops.yaml", PIPELINE);
    let run = run_cli(wd.path(), &["run"]);
    assert_eq!(run.status.code(), Some(0), "{}", stderr(&run));

    let (mut child, id, addr) = common::spawn_serve(wd.path(), &[]);
    let pid = child.id().to_string();
    let kill = |sig: &str| {
        assert!(
            Command::new("kill")
                .args([sig, &pid])
                .status()
                .unwrap()
                .success()
        );
    };
    // Only now: the handler is installed (it precedes the load), so the signal cannot be lost.
    kill("-HUP");

    let health = || {
        common::http(
            &addr,
            "GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        )
    };
    let body = health();
    // The response is not echoed into the panic message (it is network input).
    assert!(body.starts_with("HTTP/1.1 200"), "GET /health is not 200");
    assert!(
        body.contains(&id),
        "GET /health does not report the served package id"
    );

    // A reload with an unchanged latest.json keeps the server up.
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        child.try_wait().unwrap().is_none(),
        "SIGHUP killed the server"
    );
    assert!(health().starts_with("HTTP/1.1 200"));

    kill("-TERM");
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0));

    // Same package over gRPC (#129): announced as grpc://, stops cleanly on SIGTERM.
    use std::io::{BufRead as _, BufReader};
    let mut child = common::Kill(
        Command::new(env!("CARGO_BIN_EXE_mallops"))
            .current_dir(wd.path())
            .args(["serve", "--port", "0", "--transport", "grpc"])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert!(
        line.starts_with(&format!("serving {id} on grpc://127.0.0.1:")),
        "{line:?}"
    );
    assert!(
        Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(child.wait().unwrap().code(), Some(0));
}

/// Dropping the guard of a served package without SIGTERM must not leak the server.
#[cfg(unix)]
#[test]
fn drop_kills_the_server() {
    let wd = WorkDir::new();
    wd.write("d.csv", &csv());
    wd.write("mallops.yaml", PIPELINE);
    let run = run_cli(wd.path(), &["run"]);
    assert_eq!(run.status.code(), Some(0), "{}", stderr(&run));

    let (child, _, _) = common::spawn_serve(wd.path(), &[]);
    let pid = child.id();
    assert!(common::alive(pid));
    drop(child);
    assert!(!common::alive(pid));
}

/// A `std/external` step (plain `sh`) publishes the `linear.onnx` fixture as an `onnx` model;
/// serving it needs no `--trust-unsafe-flavors` since ONNX executes no code.
#[cfg(unix)]
#[test]
fn serve_onnx_without_trust_flag() {
    const MODEL: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../mallops-std/tests/fixtures/onnx/linear.onnx"
    );
    const EXPECTED: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../mallops-std/tests/fixtures/onnx/expected.json"
    );
    let outputs = r#"{"protocol_version":1,"status":"produced","outputs":{"model":{"path":"out/model.onnx","kind":"model","format":"onnx","flavor":"onnx","io_schema":{"input":[{"name":"temp","type":"float"},{"name":"pressure","type":"float"},{"name":"humidity","type":"float"},{"name":"wind","type":"float"}]}}}}"#;
    let script =
        format!("mkdir out && cp \"$1\" out/model.onnx && printf '%s' '{outputs}' > outputs.json");
    let command = serde_json::json!(["sh", "-c", script, "sh", MODEL]);
    let yaml = format!(
        "version: 1\nname: serve-onnx\nblocks:\n  model:\n    use: std/external\n    with:\n      \
         command: {command}\n      inputs: {{}}\n      outputs: {{ model: model }}\n  \
         package:\n    use: std/package\n    in: {{ model: model.model }}\n\
         serve: {{ package: package.package, port: 0 }}\n"
    );
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &yaml);
    let run = run_cli(wd.path(), &["run"]);
    assert_eq!(run.status.code(), Some(0), "{}", stderr(&run));

    let (_child, _, addr) = common::spawn_serve(wd.path(), &[]);
    let http = |req: String| common::http(&addr, &req);
    let health = http("GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into());
    assert!(health.starts_with("HTTP/1.1 200"), "GET /health is not 200");

    let exp: serde_json::Value = serde_json::from_slice(&std::fs::read(EXPECTED).unwrap()).unwrap();
    let lin = &exp["models"]["linear"];
    let body: serde_json::Map<String, serde_json::Value> = ["temp", "pressure", "humidity", "wind"]
        .iter()
        .zip(lin["rows"][0].as_array().unwrap())
        .map(|(n, v)| ((*n).to_owned(), v.clone()))
        .collect();
    let body = serde_json::Value::Object(body).to_string();
    let res = http(format!(
        "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
    // The response is not echoed into the panic message (it is network input).
    assert!(res.starts_with("HTTP/1.1 200"), "POST /predict is not 200");
    let json: serde_json::Value =
        serde_json::from_str(res.split_once("\r\n\r\n").unwrap().1).unwrap();
    let got = json["prediction"].as_f64().unwrap();
    let want = lin["outputs_ort"]["variable"][0][0].as_f64().unwrap();
    assert!((got - want).abs() < 1e-6, "{got} vs {want}");
}

/// `mallops serve model:<name>@<sel>` (issue #128): run, register, promote, serve, predict.
#[cfg(unix)]
#[test]
fn serve_registry_model_e2e() {
    use std::process::Command;

    // `serve:` is not needed: the model comes from the registry.
    let pipeline = PIPELINE.replace("serve: { package: package.package, port: 0 }\n", "");
    let wd = WorkDir::new();
    wd.write("d.csv", &csv());
    wd.write("mallops.yaml", &pipeline);
    let ok = |args: &[&str]| {
        let out = run_cli(wd.path(), args);
        assert_eq!(out.status.code(), Some(0), "{args:?}: {}", stderr(&out));
    };
    let fail = |r: &str| {
        let out = run_cli(wd.path(), &["serve", r]);
        assert_eq!(out.status.code(), Some(1), "{r}");
        stderr(&out)
    };
    // Registered with an explicit package below, so `serve:` is still absent.
    ok(&["run"]);
    let latest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(wd.path().join(".mallops/meta/runs/latest.json"))
            .unwrap_or_else(|_| panic!("no latest.json")),
    )
    .unwrap();
    let pkg = latest["outputs"]["package"]["package"]
        .as_str()
        .unwrap()
        .to_owned();
    ok(&["models", "register", "churn", "--package", &pkg]);

    assert!(fail("model:churn@production").contains("no version or stage `production`"));
    assert!(fail("model:nope@1").contains("model `nope` not found"));
    assert!(fail("model:churn").contains("model:<name>@"));
    assert!(fail("model:Bad Name@1").contains("invalid model name"));

    ok(&["models", "promote", "churn", "1", "production"]);
    // A second, different package, registered as v2 but not promoted yet.
    wd.write("d.csv", &format!("{}0.5,0.5,1\n", csv()));
    ok(&["run"]);
    let latest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(wd.path().join(".mallops/meta/runs/latest.json")).unwrap(),
    )
    .unwrap();
    let pkg2 = latest["outputs"]["package"]["package"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(pkg, pkg2);
    ok(&["models", "register", "churn", "--package", &pkg2]);
    let (child, served, addr) = common::spawn_serve(wd.path(), &["model:churn@production"]);
    assert_eq!(served, pkg);
    let body = r#"{"x1":2.5,"x2":0.3}"#;
    let res = common::http(
        &addr,
        &format!(
            "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(res.starts_with("HTTP/1.1 200"), "POST /predict is not 200");

    // Promoting v2 and sending SIGHUP re-resolves the reference: /health follows.
    ok(&["models", "promote", "churn", "2", "production"]);
    assert!(
        Command::new("kill")
            .args(["-HUP", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let health = || {
        common::http(
            &addr,
            "GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        )
    };
    let mut swapped = false;
    for _ in 0..50 {
        if health().contains(&pkg2) {
            swapped = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(swapped, "GET /health never reported the promoted package");
}

/// `--metrics-port` (issue #203): an error with http; with grpc a `/metrics`-only listener that
/// asks for the same token; with http `/metrics` is on the main port.
#[cfg(unix)]
#[test]
fn serve_metrics_endpoint_and_port() {
    use std::io::{BufRead as _, BufReader};
    use std::process::{Command, Stdio};

    let wd = WorkDir::new();
    wd.write("d.csv", &csv());
    wd.write("mallops.yaml", PIPELINE);
    let run = run_cli(wd.path(), &["run"]);
    assert_eq!(run.status.code(), Some(0), "{}", stderr(&run));

    let out = run_cli(wd.path(), &["serve", "--metrics-port", "0"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("--metrics-port needs --transport grpc"),
        "{}",
        stderr(&out)
    );

    let get = |addr: &str, path: &str, auth: Option<&str>| {
        let auth = auth.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
        common::http(
            addr,
            &format!("GET {path} HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n"),
        )
    };

    let (_http, id, addr) = common::spawn_serve(wd.path(), &[]);
    let res = get(&addr, "/metrics", None);
    assert!(res.starts_with("HTTP/1.1 200"), "GET /metrics is not 200");
    assert!(res.contains(&format!("mallops_serve_package_info{{package=\"{id}\"")));

    let mut child = common::Kill(
        Command::new(env!("CARGO_BIN_EXE_mallops"))
            .current_dir(wd.path())
            .env("MALLOPS_SECRET_METRICS_TOKEN", "tok")
            .args([
                "serve",
                "--port",
                "0",
                "--transport",
                "grpc",
                "--metrics-port",
                "0",
            ])
            .args(["--auth-token-secret", "METRICS_TOKEN"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let (mut first, mut second) = (String::new(), String::new());
    out.read_line(&mut first).unwrap();
    out.read_line(&mut second).unwrap();
    assert!(
        first.starts_with(&format!("serving {id} on grpc://")),
        "{first:?}"
    );
    let maddr = second
        .trim()
        .strip_prefix("metrics on http://")
        .and_then(|r| r.strip_suffix("/metrics"))
        .unwrap_or_else(|| panic!("stdout: {second:?}"));
    assert!(get(maddr, "/metrics", None).starts_with("HTTP/1.1 401"));
    let res = get(maddr, "/metrics", Some("tok"));
    assert!(res.starts_with("HTTP/1.1 200"), "GET /metrics is not 200");
    assert!(res.contains(&format!("mallops_serve_package_info{{package=\"{id}\"")));
    assert!(get(maddr, "/health", Some("tok")).starts_with("HTTP/1.1 404"));
}

/// `--on-drift` (issue #251) is checked before the package is loaded.
#[test]
fn serve_rejects_bad_on_drift() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", PIPELINE);
    std::fs::create_dir(wd.path().join(".mallops")).unwrap();
    let id = "a".repeat(64);

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_mallops"))
        .current_dir(wd.path())
        .env("MALLOPS_SECRET_DRIFT_TOKEN", "tok")
        .args(["serve", &id, "--port", "0"])
        .args(["--on-drift", "http://example.com/v1/triggers/alert"])
        .args(["--on-drift-token-secret", "DRIFT_TOKEN"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("`on_drift_token` needs an https `on_drift`"),
        "{}",
        stderr(&out)
    );
    assert!(!stderr(&out).contains("example.com"), "{}", stderr(&out));

    let out = run_cli(
        wd.path(),
        &["serve", &id, "--on-drift-token-secret", "DRIFT_TOKEN"],
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(
        stderr(&out).contains("--on-drift <URL>"),
        "{}",
        stderr(&out)
    );
}

/// `mallops run` on a pipeline with `serve.transport: mqtt` never connects to the broker (issue #37).
#[test]
fn run_with_mqtt_serve_does_not_connect_to_broker() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let mqtt_serve = format!(
        "serve:\n  package: package.package\n  transport: mqtt\n  mqtt:\n    \
         connection: {{ url: \"mqtt://127.0.0.1:{port}\", client_id: edge-01 }}\n    \
         request_topic: sensors/+/readings\n    response_topic: predictions/{{topic.1}}\n"
    );
    let yaml = PIPELINE.replace(
        "serve: { package: package.package, port: 0 }\n",
        &mqtt_serve,
    );
    let wd = WorkDir::new();
    wd.write("d.csv", &csv());
    wd.write("mallops.yaml", &yaml);
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let err = listener
        .accept()
        .expect_err("mallops run connected to the MQTT broker");
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
}

/// MQTT CLI flag errors are rejected before binding any port or connecting (issue #37).
#[test]
fn serve_mqtt_flag_errors() {
    let wd = WorkDir::new();
    let mqtt_serve = "serve:\n  package: package.package\n  transport: mqtt\n  mqtt:\n    \
                      connection: { url: \"mqtt://127.0.0.1:1\", client_id: edge-01 }\n    \
                      request_topic: sensors/+/readings\n    response_topic: predictions/{topic.1}\n";
    let yaml = PIPELINE.replace("serve: { package: package.package, port: 0 }\n", mqtt_serve);
    wd.write("mallops.yaml", &yaml);
    std::fs::create_dir(wd.path().join(".mallops")).unwrap();
    let id = "a".repeat(64);

    let out = run_cli(wd.path(), &["serve", &id, "--port", "0"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("--port is not allowed with --transport mqtt"),
        "{}",
        stderr(&out)
    );

    let out = run_cli(
        wd.path(),
        &["serve", &id, "--auth-token-secret", "MQTT_METRICS_TOK"],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("--auth-token-secret with --transport mqtt requires --metrics-port"),
        "{}",
        stderr(&out)
    );

    wd.write("mallops.yaml", PIPELINE);
    let out = run_cli(wd.path(), &["serve", &id, "--transport", "mqtt"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("serve.mqtt"), "{}", stderr(&out));
}

#[cfg(unix)]
const KEY_A: &str = include_str!("../../mallops-std/tests/fixtures/signing/a.pem");
#[cfg(unix)]
const PUB_A: &str = include_str!("../../mallops-std/tests/fixtures/signing/a.pub.pem");
#[cfg(unix)]
const PUB_B: &str = include_str!("../../mallops-std/tests/fixtures/signing/b.pub.pem");

#[cfg(unix)]
fn sign(wd: &WorkDir, key: Option<&str>, args: &[&str]) -> std::process::Output {
    let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_mallops"));
    c.current_dir(wd.path())
        .env_remove("MALLOPS_SECRET_SIGNING_KEY")
        .args(["sign", "--key-secret", "SIGNING_KEY"])
        .args(args);
    if let Some(key) = key {
        c.env("MALLOPS_SECRET_SIGNING_KEY", key);
    }
    c.output().unwrap()
}

/// `mallops sign` then `serve --require-signature` (issue #210).
#[cfg(unix)]
#[test]
fn sign_and_require_signature() {
    let wd = WorkDir::new();
    wd.write("d.csv", &csv());
    wd.write("mallops.yaml", PIPELINE);
    wd.write("a.pub.pem", PUB_A);
    wd.write("b.pub.pem", PUB_B);
    wd.write("empty.pem", "");
    let run = run_cli(wd.path(), &["run"]);
    assert_eq!(run.status.code(), Some(0), "{}", stderr(&run));
    let refused = |key_file: &str, want: &str| {
        let out = run_cli(
            wd.path(),
            &["serve", "--port", "0", "--require-signature", key_file],
        );
        assert_eq!(out.status.code(), Some(1), "{key_file}: {}", stderr(&out));
        assert!(stderr(&out).contains(want), "{key_file}: {}", stderr(&out));
    };

    // Without the flag an unsigned package is served; with it, it is not.
    drop(common::spawn_serve(wd.path(), &[]));
    refused("a.pub.pem", "is not signed by a trusted key");
    refused("empty.pem", "--require-signature empty.pem");
    refused("absent.pem", "--require-signature absent.pem");

    // A missing or unusable secret signs nothing and is never echoed.
    let bad = "not-a-key-SENTINEL";
    for (key, want) in [
        (None, "MALLOPS_SECRET_SIGNING_KEY"),
        (Some(bad), "not an unencrypted ed25519 private key"),
    ] {
        let out = sign(&wd, key, &[]);
        assert_eq!(out.status.code(), Some(1));
        assert!(stderr(&out).contains(want), "{}", stderr(&out));
        assert!(!stderr(&out).contains("SENTINEL"), "{}", stderr(&out));
    }
    assert!(!wd.path().join(".mallops/meta/signatures").exists());

    let out = sign(&wd, Some(KEY_A), &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    let printed = common::stdout(&out);
    assert!(
        printed.starts_with("signed package.package of the latest run\nid: "),
        "{printed}"
    );
    assert!(
        printed.contains("\nflavor: smartcore-") && printed.contains("\nkey: "),
        "{printed}"
    );

    let (child, id, addr) = common::spawn_serve(wd.path(), &["--require-signature", "a.pub.pem"]);
    assert!(printed.contains(&id), "{printed}");
    let health = common::http(
        &addr,
        "GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    assert!(health.starts_with("HTTP/1.1 200"), "GET /health is not 200");
    drop(child);
    refused("b.pub.pem", "is not signed by a trusted key");

    // The same package by registry reference.
    let out = run_cli(
        wd.path(),
        &["models", "register", "churn", "--package", &id],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let out = sign(&wd, Some(KEY_A), &["model:churn@1"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(
        common::stdout(&out).starts_with(&format!("signed model:churn@1\nid: {id}\n")),
        "{}",
        common::stdout(&out)
    );

    // A payload altered after signing: the signature holds, the content check does not.
    let artifact = wd.path().join(format!(".mallops/artifacts/{id}/payload"));
    common::make_tree_writable(&artifact);
    let mut dir = artifact;
    while dir.is_dir() {
        dir = std::fs::read_dir(&dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
    }
    std::fs::write(&dir, "tampered").unwrap();
    refused("a.pub.pem", "corrupted");
}

/// Until `sign` can show what a `mallops-graph` package runs, it signs none (issue #284).
#[cfg(unix)]
#[test]
fn sign_refuses_a_graph_package() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &format!(
            "version: 1\nname: graph\nblocks:\n  package:\n    use: std/external\n    with:\n      \
             command: [sh, -c, '{}']\n      inputs: {{}}\n      outputs: {{ package: package }}\n\
             serve: {{ package: package.package }}\n",
            common::GRAPH_PACKAGE
        ),
    );
    let run = run_cli(wd.path(), &["run"]);
    assert_eq!(run.status.code(), Some(0), "{}", stderr(&run));
    let out = sign(&wd, Some(KEY_A), &[]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("signing it is not supported yet"),
        "{}",
        stderr(&out)
    );
    assert!(!wd.path().join(".mallops/meta/signatures").exists());
}
