//! The package of the section `inference` end to end (issue #284, ADR-0024).

mod common;

use std::process::{Command, Stdio};
use std::time::Duration;

use common::{
    BIN, Kill, WorkDir, csv_shift as csv, ok, read_json, run_cli, stderr, stdout, wait_until,
};
use serde_json::Value;

const PIPELINE: &str = r#"version: 1
name: inference-e2e
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  features:
    use: std/preprocess.tabular
    with: { target: y, steps: [ { split: { test: 0.25, seed: 1 } } ] }
  model: { use: std/train.smartcore, with: { algorithm: logistic_regression, target: y } }
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
  features: { data: raw.dataset }
  model: { train: features.train }
inference:
  http: {}
  features: { data: http.rows }
  model: { data: features.rows }
  out: { data: model.rows }
register: { model: churn }
"#;

/// [`PIPELINE`] with more definitions and more `build` connections.
fn with(blocks: &str, build: &str) -> String {
    PIPELINE
        .replace("build:\n", &format!("{blocks}build:\n"))
        .replace("inference:\n", &format!("{build}inference:\n"))
}

fn project(yaml: &str) -> WorkDir {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", yaml);
    wd.write("d.csv", &csv(0.0));
    wd
}

fn latest(wd: &WorkDir) -> Value {
    read_json(&wd.path().join(".mallops/meta/runs/latest.json"))
}

fn package(wd: &WorkDir) -> String {
    latest(wd)["outputs"]["inference"]["package"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Stderr of a command that must exit with code 1, also when it would otherwise keep running.
fn refused(wd: &WorkDir, args: &[&str]) -> String {
    let mut child = Kill(
        Command::new(BIN)
            .current_dir(wd.path())
            .env("MALLOPS_SECRET_KEY", "not read before the refusal")
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    assert!(
        wait_until(Duration::from_secs(30), || child
            .try_wait()
            .unwrap()
            .is_some()),
        "{args:?} did not exit"
    );
    assert_eq!(child.wait().unwrap().code(), Some(1), "{args:?}");
    std::io::read_to_string(child.stderr.take().unwrap()).unwrap()
}

#[test]
fn run_packs_registers_and_is_reproducible() {
    let wd = project(PIPELINE);
    assert!(ok(&wd, &["run"]).contains("churn: registered version 1"));
    let id = package(&wd);
    let show = ok(&wd, &["models", "show", "churn"]);
    assert!(show.contains(&id), "{show}");

    let again = ok(&wd, &["run"]);
    assert!(again.contains("inference succeeded (cached)"), "{again}");
    assert_eq!(package(&wd), id);

    let copy = project(PIPELINE);
    ok(&copy, &["run"]);
    assert_eq!(package(&copy), id);
}

#[test]
fn package_is_refused_by_the_commands_that_cannot_run_it() {
    let wd = project(PIPELINE);
    ok(&wd, &["run"]);
    let id = package(&wd);

    let err = refused(&wd, &["sign", "--key-secret", "KEY"]);
    assert!(
        err.contains(&id) && err.contains("not supported yet"),
        "{err}"
    );
    assert!(err.contains("`inference"), "{err}");
}

#[test]
fn package_is_refused_by_the_batch_blocks() {
    let wd = project(PIPELINE);
    ok(&wd, &["run"]);
    wd.write(
        "mallops.yaml",
        &with(
            "  score: { use: std/predict.batch }\n  \
             why: { use: std/explain.package, with: { metric: f1 } }\n",
            "  score: { package: inference.package, data: raw.dataset }\n  \
             why: { package: inference.package, data: raw.dataset }\n",
        ),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    let text = stdout(&out);
    for node in ["score", "why"] {
        let line = text
            .lines()
            .find(|l| l.starts_with(&format!("{node} failed")))
            .unwrap_or_else(|| panic!("{node}: {text}"));
        assert!(
            line.contains("`inference`") && line.contains("cannot run yet"),
            "{line}"
        );
    }
}

#[test]
fn publishing_follows_the_package_of_the_inference_node() {
    // `other` is only compared: its failed gate stops nothing.
    let yaml = with(
        "  other: { use: std/train.smartcore, with: { algorithm: decision_tree_classifier, target: y } }\n  \
         eval: { use: std/evaluate.classification, with: { gate: { metric: f1, min: 0.0 } } }\n  \
         eval_other: { use: std/evaluate.classification, with: { gate: { metric: f1, min: 1.01 } } }\n",
        "  other: { train: features.train }\n  \
         eval: { model: model.model, test: features.test }\n  \
         eval_other: { model: other.model, test: features.test }\n",
    );
    let wd = project(&yaml);
    let out = ok(&wd, &["run"]);
    assert!(out.contains("eval_other skipped"), "{out}");
    assert!(out.contains("churn: registered version 1"), "{out}");
    let published = latest(&wd);
    package(&wd);

    // New data for the next runs: publishing now would change `latest.json`.
    wd.write("d.csv", &csv(0.5));
    let failing = yaml.replace("min: 0.0", "min: 1.01");
    assert_ne!(failing, yaml);
    wd.write("mallops.yaml", &failing);
    let out = ok(&wd, &["run"]);
    assert!(out.contains("inference skipped"), "{out}");
    assert!(out.contains("comes from skipped node `eval`"), "{out}");
    assert!(
        out.contains("latest.json not updated: the node `inference` was skipped"),
        "{out}"
    );
    assert!(!out.contains("registered version"), "{out}");
    assert_eq!(latest(&wd), published);

    // A failed node that the package does not depend on.
    wd.write(
        "mallops.yaml",
        &yaml
            .replace(
                "build:\n",
                "  broken: { use: std/ingest.csv, with: { path: nope.csv } }\nbuild:\n",
            )
            .replace("inference:\n", "  broken: {}\ninference:\n"),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(stdout(&out).contains("broken failed"), "{}", stdout(&out));
    assert_eq!(latest(&wd), published);
    assert!(!ok(&wd, &["models", "show", "churn"]).contains("version 2"));
}

#[test]
fn run_names_the_column_that_no_node_gives() {
    // `model` learned `x1` and `x2`, but in `inference` it reads a transform that keeps only `x1`.
    let wd = project(
        &with(
            "  narrow:\n    use: std/preprocess.tabular\n    \
             with: { target: y, steps: [ { select: { columns: [x1] } }, { split: { test: 0.25, seed: 1 } } ] }\n",
            "  narrow: { data: raw.dataset }\n",
        )
        .replace("  features: { data: http.rows }\n", "  narrow: { data: http.rows }\n")
        .replace("model: { data: features.rows }", "model: { data: narrow.rows }"),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(text.contains("inference.model.data"), "{text}");
    assert!(text.contains("column `x2` is needed by `model`"), "{text}");
    assert!(!wd.path().join(".mallops/meta/runs/latest.json").exists());
}

#[test]
fn validate_reports_the_paths_of_the_inference_section() {
    let wd = project(
        &PIPELINE
            .replace(
                "build:\n",
                "  late: { use: std/train.smartcore, with: { algorithm: logistic_regression, target: y } }\nbuild:\n",
            )
            .replace(
                "model: { data: features.rows }",
                "model: { data: features.rows, nope: features.rows }\n  late: { data: features.rows }",
            ),
    );
    let out = run_cli(wd.path(), &["validate"]);
    assert_eq!(out.status.code(), Some(1));
    let err = stdout(&out) + &stderr(&out);
    assert!(err.contains("inference.model.nope"), "{err}");
    assert!(err.contains("unknown port"), "{err}");
    assert!(err.contains("inference.late"), "{err}");
    assert!(err.contains("must also be in `build`"), "{err}");
}

#[test]
fn validate_warns_for_an_external_input_connected_only_in_build() {
    let wd = project(
        r#"version: 1
name: ext-warn
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  ext:
    use: std/external
    with:
      inputs: { a: dataset, b: dataset }
      outputs: { data: dataset }
      command: [python3, ./step.py]
      files: [step.py]
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
  ext: { a: raw.dataset, b: raw.dataset }
inference:
  http: {}
  ext: { a: http.rows }
  out: { data: ext.rows }
"#,
    );
    let out = run_cli(wd.path(), &["validate"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let err = stderr(&out);
    assert!(err.contains("warning: inference.ext.b:"), "{err}");
}

#[test]
fn the_automatic_node_is_neither_a_source_nor_a_listed_block() {
    // No shared node: the automatic node has no inputs, as a source.
    let wd = project(
        r#"version: 1
name: inference-probe
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
inference:
  http: {}
  out: { data: http.rows }
"#,
    );
    let doc: Value = serde_json::from_str(&ok(&wd, &["__probe-sources"])).unwrap();
    let sources: Vec<_> = doc["sources"].as_object().unwrap().keys().collect();
    assert_eq!(sources, ["raw"]);

    for args in [&["blocks", "list"][..], &["blocks", "list", "--json"]] {
        let list = ok(&wd, args);
        assert!(list.contains("std/source.http"), "{list}");
        assert!(!list.contains("std/inference"), "{list}");
    }
}

#[cfg(unix)]
#[test]
fn serve_runs_the_graph_like_a_package_of_0_2() {
    let wd = project(PIPELINE);
    ok(&wd, &["run"]);
    let (_server, id, addr) = common::spawn_serve(wd.path(), &[]);
    assert_eq!(id, package(&wd));

    let health = common::http(
        &addr,
        "GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    assert!(health.contains(r#""flavor":"mallops-graph""#), "{health}");

    let row = r#"{"x1": 1.5, "x2": -0.5}"#;
    let (status, one) = predict(&addr, row);
    assert_eq!(status, 200, "{one}");
    assert!(one["prediction"].is_number(), "{one}");
    let (status, many) = predict(&addr, &format!("[{row},{row}]"));
    assert_eq!((status, &many), (200, &serde_json::json!([one, one])));
    assert_eq!(predict(&addr, "[]"), (200, serde_json::json!([])));

    let (status, error) = predict(&addr, &format!(r#"[{row},{{"x1": 1.0}}]"#));
    assert_eq!(status, 400, "{error}");
    assert_eq!(error["node"], "features", "{error}");
    assert_eq!(error["index"], 1, "{error}");

    // The same blocks in the form of 0.2 give the same answer.
    let old = project(
        r#"version: 1
name: inference-old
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
  package: { use: std/package, in: { model: model.model, preprocess: features.transform } }
serve: { package: package.package }
"#,
    );
    ok(&old, &["run"]);
    let (_server, _, addr) = common::spawn_serve(old.path(), &[]);
    assert_eq!(predict(&addr, row), (200, one));

    let err = refused(&wd, &["serve", "--port", "0", "--transport", "grpc"]);
    assert!(err.contains("remove --transport"), "{err}");
}

#[cfg(unix)]
fn predict(addr: &str, body: &str) -> (u16, Value) {
    let res = common::http(
        addr,
        &format!(
            "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    let (head, body) = res.split_once("\r\n\r\n").unwrap();
    (
        head[9..12].parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}

/// `mallops serve` with `env`: the process and the first `n` lines of its stdout. Its log goes to
/// `serve.log`.
#[cfg(unix)]
fn start(wd: &WorkDir, args: &[&str], env: (&str, &str), n: usize) -> (Kill, Vec<String>) {
    use std::io::BufRead as _;

    let mut child = Kill(
        Command::new(BIN)
            .current_dir(wd.path())
            .env(env.0, env.1)
            .env("NO_COLOR", "1")
            .args(["serve", "--port", "0"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(wd.path().join("serve.log")).unwrap())
            .spawn()
            .unwrap(),
    );
    let out = std::io::BufReader::new(child.stdout.take().unwrap());
    let lines = out.lines().take(n).map(Result::unwrap).collect();
    (child, lines)
}

#[cfg(unix)]
#[test]
fn the_rules_of_build_check_the_requests() {
    let yaml = with(
        "  validate:\n    use: std/validate.tabular\n    \
         with: { min_rows: 9, checks: { tenure_months: { min: 0, max: 100, max_null_fraction: 0 } } }\n",
        "  validate: { data: raw.dataset }\n",
    )
    .replace("target: y", "target: churned")
    .replace("features: { data: raw.dataset }", "features: { data: validate.data }")
    .replace(
        "features: { data: http.rows }",
        "validate: { data: http.rows }\n  features: { data: validate.rows }",
    );
    let wd = project(&yaml);
    let rows = (0..40).map(|i| format!("{},{}.5,{}\n", i + 60 * (i % 2), i % 7, i % 2));
    let data = String::from("tenure_months,charges,churned\n") + &rows.collect::<String>();
    wd.write("d.csv", &data);
    ok(&wd, &["run"]);
    let (_server, lines) = start(&wd, &[], ("UNUSED", ""), 1);
    let addr = lines[0].split_once(" on http://").unwrap().1;

    // The target is not there, and nothing after the rules needs it.
    let good = r#"{"tenure_months": 5, "charges": 1.5}"#;
    let (status, answer) = predict(addr, good);
    assert_eq!(status, 200, "{answer}");
    assert!(answer["prediction"].is_number(), "{answer}");

    let refusal = |node: &str, index: usize, why: &str| {
        let error = format!("row {index} refused by `{node}`: {why}");
        (
            400,
            serde_json::json!({"error": error, "node": node, "index": index}),
        )
    };
    let (min, max, null) = (
        "checks.tenure_months.min: check failed",
        "checks.tenure_months.max: check failed",
        "checks.tenure_months.max_null_fraction: check failed",
    );
    // The answer is compared as a whole, so it cannot have the value.
    for (value, why) in [
        ("-500", min),
        ("500", max),
        ("-7350912684", min),
        ("7350912684", max),
        ("null", null),
    ] {
        let bad = format!(r#"{{"tenure_months": {value}, "charges": 1.5}}"#);
        assert_eq!(predict(addr, &bad), refusal("validate", 0, why), "{value}");
        let second = predict(addr, &format!("[{good},{bad}]"));
        assert_eq!(second, refusal("validate", 1, why), "{value}");
    }
    let missing = predict(addr, r#"{"charges": 1.5}"#);
    let why = "missing column 'tenure_months'";
    assert_eq!(missing, refusal("features", 0, why));

    let log = || std::fs::read_to_string(wd.path().join("serve.log")).unwrap();
    let all = || log().matches("status=400").count() == 11;
    assert!(wait_until(Duration::from_secs(10), all), "{}", log());
    let log = log();
    // Not `500` alone: a time or an id may have it.
    assert!(
        !log.contains("-500") && !log.contains("7350912684"),
        "{log}"
    );
    assert_eq!(
        log.matches("only_in_build=\"min_rows\"").count(),
        1,
        "{log}"
    );
}

/// The message of the answer of `grpc.health.v1.Health/Check` with an empty request, over a
/// hand-written HTTP/2: there is no gRPC client among the dependencies.
#[cfg(unix)]
fn grpc_health(addr: &str) -> Vec<u8> {
    use std::io::{Read as _, Write as _};

    fn frame(kind: u8, flags: u8, stream: u8, payload: &[u8]) -> Vec<u8> {
        let len = u8::try_from(payload.len()).unwrap();
        [&[0, 0, len, kind, flags, 0, 0, 0, stream], payload].concat()
    }
    let text = |s: &str| [&[u8::try_from(s.len()).unwrap()], s.as_bytes()].concat();
    // HPACK: `:method POST`, `:scheme http`, then literals without indexing or Huffman.
    let headers = [
        vec![0x83, 0x86, 0x04],
        text("/grpc.health.v1.Health/Check"),
        vec![0x01],
        text("x"),
        vec![0x0f, 0x10],
        text("application/grpc"),
        vec![0x00],
        text("te"),
        text("trailers"),
    ]
    .concat();
    let request = [
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec(),
        frame(4, 0, 0, &[]),
        frame(1, 4, 1, &headers),
        frame(0, 1, 1, &[0; 5]),
    ]
    .concat();
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(&request).unwrap();
    loop {
        let mut head = [0; 9];
        s.read_exact(&mut head).unwrap();
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; len as usize];
        s.read_exact(&mut payload).unwrap();
        if (head[3], head[8]) == (0, 1) {
            return payload;
        }
    }
}

#[cfg(unix)]
#[test]
fn serve_takes_the_transport_from_the_source_of_the_graph() {
    let wd = project(&PIPELINE.replace("std/source.http", "std/source.grpc"));
    ok(&wd, &["run"]);
    let (_server, lines) = start(&wd, &["--metrics-port", "0"], ("UNUSED", ""), 2);
    let prefix = format!("serving {} on grpc://", package(&wd));
    let addr = lines[0].strip_prefix(&prefix).expect(&lines[0]);
    // A `HealthCheckResponse` with status `SERVING`, after the 5 bytes of the gRPC frame.
    assert_eq!(grpc_health(addr), [0, 0, 0, 0, 2, 8, 1]);
    let metrics = lines[1]
        .strip_prefix("metrics on http://")
        .and_then(|r| r.strip_suffix("/metrics"))
        .expect(&lines[1]);
    let res = common::http(
        metrics,
        "GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    assert!(res.starts_with("HTTP/1.1 200"), "{res}");

    let err = refused(&wd, &["serve", "--port", "0", "--transport", "grpc"]);
    assert!(
        err.contains("`std/source.grpc`): remove --transport"),
        "{err}"
    );
}

#[cfg(unix)]
#[test]
fn serve_needs_only_the_store_path_of_a_file_with_sections() {
    let wd = project(PIPELINE);
    ok(&wd, &["run"]);
    let id = package(&wd);
    // As on a device that has neither the variables nor the data of the training.
    let device = PIPELINE
        .replace("path: d.csv", "path: \"${env:UNSET_DATA}\"")
        .replace(
            "blocks:\n",
            "store: { path: \"${env:STORE}\" }\n\
             lineage: [ { sink: openlineage, with: { url: \"${env:UNSET_URL}\" } } ]\nblocks:\n",
        );
    wd.write("mallops.yaml", &device);
    let (_server, lines) = start(&wd, &[&id], ("STORE", ".mallops"), 1);
    assert!(lines[0].starts_with(&format!("serving {id} on http://127.0.0.1:")));

    wd.write(
        "mallops.yaml",
        &format!("{device}serve: {{ package: package.package, host: 0.0.0.0 }}\n"),
    );
    let err = refused(&wd, &["serve", "--port", "0", &id]);
    assert!(err.contains("serve: cannot be used with"), "{err}");

    wd.write(
        "mallops.yaml",
        "version: 1\nname: old\nblocks: { raw: { use: std/ingest.csv, \
         with: { path: \"${env:UNSET_DATA}\" } } }\nserve: { package: package.package }\n",
    );
    let err = refused(&wd, &["serve", "--port", "0", &id]);
    assert!(
        err.contains("missing environment variable `UNSET_DATA`"),
        "{err}"
    );
}

#[cfg(unix)]
fn start_env(wd: &WorkDir, args: &[&str], envs: &[(&str, &str)], n: usize) -> (Kill, Vec<String>) {
    use std::io::BufRead as _;

    let mut child = Kill(
        Command::new(BIN)
            .current_dir(wd.path())
            .envs(envs.iter().copied())
            .env("NO_COLOR", "1")
            .args(["serve", "--port", "0"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(wd.path().join("serve.log")).unwrap())
            .spawn()
            .unwrap(),
    );
    let out = std::io::BufReader::new(child.stdout.take().unwrap());
    let lines = out.lines().take(n).map(Result::unwrap).collect();
    (child, lines)
}

#[cfg(unix)]
fn refused_env(wd: &WorkDir, args: &[&str], envs: &[(&str, &str)]) -> String {
    let mut child = Kill(
        Command::new(BIN)
            .current_dir(wd.path())
            .env_remove("PY_BIN")
            .env_remove("APP_ENV")
            .env_remove("MALLOPS_SECRET_APP_TOK")
            .envs(envs.iter().copied())
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    assert!(
        wait_until(Duration::from_secs(30), || {
            child.try_wait().unwrap().is_some()
        }),
        "{args:?} did not exit"
    );
    assert_eq!(child.wait().unwrap().code(), Some(1), "{args:?}");
    std::io::read_to_string(child.stderr.take().unwrap()).unwrap()
}

#[cfg(unix)]
fn get_metrics(addr: &str) -> String {
    let res = common::http(
        addr,
        "GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    let (head, body) = res.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{res}");
    body.to_owned()
}

#[cfg(unix)]
#[test]
fn serve_script_trust_env_and_secrets_gate() {
    let wd = WorkDir::new();
    let sentinel = wd.path().join("script_started");
    wd.write(
        "gate.py",
        r#"import json, os, sys
from pathlib import Path
Path(os.environ["SENTINEL_PATH"]).write_text("started")
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    env_keys = sorted(os.environ.keys())
    outs = [{"env": env_keys, "app": os.environ["APP_ENV"], "tok": os.environ["APP_TOK"]} for _ in req["inputs"]]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#,
    );
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: script-gate
blocks:
  http: { use: std/source.http }
  step:
    use: std/external
    with:
      command: ["${env:PY_BIN}", "./gate.py"]
      files: [gate.py]
      inputs: { data: dataset }
      outputs: {}
      env: [APP_ENV, SENTINEL_PATH]
      secrets: [APP_TOK]
  out: { use: std/sink.reply }
inference:
  http: {}
  step: { data: http.rows }
  out: { data: step.rows }
"#,
    );
    ok(&wd, &["run"]);
    let sentinel_str = sentinel.to_str().unwrap();

    // 1. Without --trust-unsafe-flavors: refused, script NEVER starts.
    let all_envs = [
        ("PY_BIN", "python3"),
        ("APP_ENV", "hello"),
        ("SENTINEL_PATH", sentinel_str),
        ("MALLOPS_SECRET_APP_TOK", "s3cr3t"),
        ("UNRELATED_HOST_VAR", "must-not-leak"),
    ];
    let err = refused_env(
        &wd,
        &["serve", "--port", "0", "--trust-package-io"],
        &all_envs,
    );
    assert!(err.contains("--trust-unsafe-flavors"), "{err}");
    assert!(!sentinel.exists(), "script must not start without trust");

    // 2. Without --trust-package-io: refused, script NEVER starts.
    let err = refused_env(
        &wd,
        &["serve", "--port", "0", "--trust-unsafe-flavors"],
        &all_envs,
    );
    assert!(err.contains("--trust-package-io"), "{err}");
    assert!(
        !sentinel.exists(),
        "script must not start without package-io trust"
    );

    // 3. Missing declared `env` variable: refused before starting any script.
    let err = refused_env(
        &wd,
        &[
            "serve",
            "--port",
            "0",
            "--trust-unsafe-flavors",
            "--trust-package-io",
        ],
        &[
            ("PY_BIN", "python3"),
            ("SENTINEL_PATH", sentinel_str),
            ("MALLOPS_SECRET_APP_TOK", "s3cr3t"),
        ],
    );
    assert!(err.contains("APP_ENV"), "{err}");
    assert!(!sentinel.exists());

    // 4. Missing `${env:...}` in `command`: refused before starting any script.
    let err = refused_env(
        &wd,
        &[
            "serve",
            "--port",
            "0",
            "--trust-unsafe-flavors",
            "--trust-package-io",
        ],
        &[
            ("APP_ENV", "hello"),
            ("SENTINEL_PATH", sentinel_str),
            ("MALLOPS_SECRET_APP_TOK", "s3cr3t"),
        ],
    );
    assert!(err.contains("PY_BIN"), "{err}");
    assert!(!sentinel.exists());

    // 5. Missing secret: refused before starting any script.
    let err = refused_env(
        &wd,
        &[
            "serve",
            "--port",
            "0",
            "--trust-unsafe-flavors",
            "--trust-package-io",
        ],
        &[
            ("PY_BIN", "python3"),
            ("APP_ENV", "hello"),
            ("SENTINEL_PATH", sentinel_str),
        ],
    );
    assert!(err.contains("APP_TOK"), "{err}");
    assert!(!sentinel.exists());

    // 6. With trust + env + secrets: starts and isolates environment.
    let (_server, lines) = start_env(
        &wd,
        &["--trust-unsafe-flavors", "--trust-package-io"],
        &all_envs,
        1,
    );
    let addr = lines[0].split_once(" on http://").unwrap().1;
    let (status, ans) = predict(addr, r#"{"x": 1}"#);
    assert_eq!(status, 200, "{ans}");
    assert!(sentinel.exists());
    assert_eq!(ans["app"], "hello");
    assert_eq!(ans["tok"], "s3cr3t");
    let keys: Vec<&str> = ans["env"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(!keys.contains(&"UNRELATED_HOST_VAR"), "{keys:?}");
    assert!(!keys.contains(&"MALLOPS_SECRET_APP_TOK"), "{keys:?}");
    assert!(
        keys.contains(&"APP_ENV") && keys.contains(&"APP_TOK"),
        "{keys:?}"
    );
}

#[cfg(unix)]
#[test]
fn serve_script_null_http_and_metrics_after_504() {
    let script = r#"import json, sys, time
from pathlib import Path
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    rows = req["inputs"]
    if any(r.get("slow") for r in rows):
        rel = Path(rows[0]["slow"])
        while not rel.exists():
            time.sleep(0.01)
        print(json.dumps({"id": req["id"], "ok": True, "outputs": [None for _ in rows]}), flush=True)
        continue
    outs = [None if r.get("wait") else {"v": r["x"]} for r in rows]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#;
    let wd = WorkDir::new();
    wd.write("prep.py", script);
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: script-null
blocks:
  src: { use: std/source.http }
  prep:
    use: std/external
    with:
      command: [python3, ./prep.py]
      files: [prep.py]
      inputs: { data: dataset }
      outputs: {}
  out: { use: std/sink.reply }
inference:
  src: {}
  prep: { data: src.rows }
  out: { data: prep.rows }
"#,
    );
    ok(&wd, &["run"]);
    let (_server, lines) = start_env(&wd, &["--trust-unsafe-flavors", "--timeout", "1"], &[], 1);
    let addr = lines[0].split_once(" on http://").unwrap().1;

    assert_eq!(predict(addr, r#"{"wait": true}"#), (200, Value::Null));
    assert_eq!(
        predict(addr, r#"[{"wait": true}, {"x": 5}, {"x": 6}]"#),
        (200, serde_json::json!([null, {"v": 5}, {"v": 6}]))
    );
    let m = get_metrics(addr);
    assert!(
        m.contains("mallops_serve_not_ready_total{node=\"prep\"} 2\n"),
        "{m}"
    );

    // 504 while script returns `null`: metric must NOT increment even after script finishes.
    let release = wd.path().join("release_null");
    let slow_body = serde_json::json!({"slow": release.to_str().unwrap()}).to_string();
    let (status, _) = predict(addr, &slow_body);
    assert_eq!(status, 504);
    std::fs::write(&release, "go").unwrap();
    // Next fast request queues behind the released one, so once it answers the slow one finished.
    assert_eq!(
        predict(addr, r#"{"x": 1}"#),
        (200, serde_json::json!({"v": 1}))
    );
    let m = get_metrics(addr);
    assert!(
        m.contains("mallops_serve_not_ready_total{node=\"prep\"} 2\n"),
        "not_ready metric changed after 504:\n{m}"
    );
}

#[cfg(unix)]
#[test]
fn serve_script_timeout_same_pid_concurrency_and_kill_restart() {
    let wd = WorkDir::new();
    let lock_file = wd.path().join("busy.lock");
    wd.write(
        "worker.py",
        r#"import json, os, sys, time
from pathlib import Path

lock = Path(os.environ["LOCK_FILE"])
pid = os.getpid()
count = 0

print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    # Fail loudly if two requests ever overlap in the script.
    try:
        fd = os.open(str(lock), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.close(fd)
    except FileExistsError:
        print(json.dumps({"id": req["id"], "ok": False, "error": "CONCURRENT_OVERLAP"}), flush=True)
        continue
    try:
        rows = req["inputs"]
        if any(r.get("slow") for r in rows):
            Path(os.environ["SLOW_MARKER"]).write_text("running")
            rel = Path(os.environ["RELEASE_MARKER"])
            while not rel.exists():
                time.sleep(0.01)
        elif any(r.get("work_ms") for r in rows):
            time.sleep(rows[0]["work_ms"] / 1000.0)
        outs = []
        for r in rows:
            if r.get("queued"):
                Path(os.environ["QUEUED_MARKER"]).write_text("seen")
            count += 1
            outs.append({"pid": pid, "val": r["x"] * 10, "count": count})
        print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
    finally:
        lock.unlink(missing_ok=True)
"#,
    );
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: script-runtime
blocks:
  http: { use: std/source.http }
  w:
    use: std/external
    with:
      command: [python3, ./worker.py]
      files: [worker.py]
      inputs: { data: dataset }
      outputs: {}
      env: [LOCK_FILE, SLOW_MARKER, RELEASE_MARKER, QUEUED_MARKER]
  out: { use: std/sink.reply }
inference:
  http: {}
  w: { data: http.rows }
  out: { data: w.rows }
"#,
    );
    ok(&wd, &["run"]);
    let slow_marker = wd.path().join("slow_started");
    let release_marker = wd.path().join("slow_release");
    let queued_marker = wd.path().join("queued_seen");
    let (_server, lines) = start_env(
        &wd,
        &[
            "--trust-unsafe-flavors",
            "--trust-package-io",
            "--timeout",
            "2",
        ],
        &[
            ("LOCK_FILE", lock_file.to_str().unwrap()),
            ("SLOW_MARKER", slow_marker.to_str().unwrap()),
            ("RELEASE_MARKER", release_marker.to_str().unwrap()),
            ("QUEUED_MARKER", queued_marker.to_str().unwrap()),
        ],
        1,
    );
    let addr = lines[0].split_once(" on http://").unwrap().1.to_owned();

    // Baseline request: capture worker pid.
    let (status, r0) = predict(&addr, r#"{"x": 1}"#);
    assert_eq!(status, 200, "{r0}");
    let pid1 = r0["pid"].as_u64().unwrap();
    assert_eq!(
        (r0["val"].as_i64(), r0["count"].as_i64()),
        (Some(10), Some(1))
    );

    // 504 when script exceeds --timeout: script is NOT killed; a request that expires while
    // queued behind it never reaches the script; same pid serves retry and later rows.
    let addr_slow = addr.clone();
    let slow_req = std::thread::spawn(move || predict(&addr_slow, r#"{"x": 5, "slow": true}"#));
    assert!(wait_until(Duration::from_secs(5), || slow_marker.exists()));
    let (queued_status, _) = predict(&addr, r#"{"x": 999, "queued": true}"#);
    assert_eq!(queued_status, 504);
    let (slow_status, _) = slow_req.join().unwrap();
    assert_eq!(slow_status, 504);
    std::fs::write(&release_marker, "go").unwrap();
    // Repeat the same logical request: succeeds once slow call finishes, with the same pid.
    let (status, r1) = predict(&addr, r#"{"x": 5}"#);
    assert_eq!(status, 200, "{r1}");
    assert_eq!(
        (r1["pid"].as_u64(), r1["val"].as_i64()),
        (Some(pid1), Some(50))
    );
    assert!(
        !queued_marker.exists(),
        "request cancelled while queued must never reach the script"
    );
    let (status, r2) = predict(&addr, r#"[{"x": 6}, {"x": 7}]"#);
    assert_eq!(status, 200, "{r2}");
    assert_eq!(r2[0]["pid"].as_u64(), Some(pid1));
    assert_eq!(
        (r2[0]["val"].as_i64(), r2[1]["val"].as_i64()),
        (Some(60), Some(70))
    );

    // 8 concurrent requests: script sees strictly one at a time, all 8 succeed on same pid.
    let handles: Vec<_> = (1..=8)
        .map(|i| {
            let addr = addr.clone();
            std::thread::spawn(move || {
                let body = format!(r#"{{"x": {i}, "work_ms": 30}}"#);
                (i, predict(&addr, &body))
            })
        })
        .collect();
    for h in handles {
        let (i, (status, body)) = h.join().unwrap();
        assert_eq!(status, 200, "req {i}: {body}");
        assert_eq!(body["val"].as_i64(), Some(i * 10), "req {i}: {body}");
        assert_eq!(body["pid"].as_u64(), Some(pid1), "req {i}: {body}");
    }

    // `kill -9` of the worker process: next request restarts it with a new pid and empty memory.
    let st = Command::new("kill")
        .args(["-9", &pid1.to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    assert!(wait_until(Duration::from_secs(5), || {
        let out = Command::new("ps")
            .args(["-o", "stat=", "-p", &pid1.to_string()])
            .output()
            .unwrap();
        let s = String::from_utf8_lossy(&out.stdout);
        s.trim().is_empty() || s.trim().starts_with('Z')
    }));
    let (status, after_kill) = predict(&addr, r#"{"x": 9}"#);
    assert_eq!(status, 200, "{after_kill}");
    let pid2 = after_kill["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid1, "worker must restart with a new pid");
    assert_eq!(
        (after_kill["val"].as_i64(), after_kill["count"].as_i64()),
        (Some(90), Some(1)),
        "restarted worker must have empty memory: {after_kill}"
    );
}

#[cfg(unix)]
#[test]
fn serve_script_request_timeout_kills_and_restarts_worker() {
    let wd = WorkDir::new();
    wd.write(
        "slow.py",
        r#"import json, os, sys, time
pid = os.getpid()
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    rows = req["inputs"]
    if any(r.get("hang") for r in rows):
        time.sleep(2.5)
    outs = [{"pid": pid, "v": r["x"]} for r in rows]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#,
    );
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: script-req-timeout
blocks:
  http: { use: std/source.http }
  w:
    use: std/external
    with:
      command: [python3, ./slow.py]
      files: [slow.py]
      inputs: { data: dataset }
      outputs: {}
      request_timeout_secs: 1
  out: { use: std/sink.reply }
inference:
  http: {}
  w: { data: http.rows }
  out: { data: w.rows }
"#,
    );
    ok(&wd, &["run"]);
    let (_server, lines) = start_env(&wd, &["--trust-unsafe-flavors", "--timeout", "10"], &[], 1);
    let addr = lines[0].split_once(" on http://").unwrap().1;

    let (status, r1) = predict(addr, r#"{"x": 1}"#);
    assert_eq!(status, 200, "{r1}");
    let pid1 = r1["pid"].as_u64().unwrap();

    // Exceeds `request_timeout_secs: 1` (below `--timeout 10`): 500 generic and kills the worker.
    let (status, err) = predict(addr, r#"{"x": 2, "hang": true}"#);
    assert_eq!(status, 500, "{err}");
    assert_eq!(err, serde_json::json!({"error": "prediction failed"}));

    // Next request respawns a fresh worker with a new pid.
    let (status, r2) = predict(addr, r#"{"x": 3}"#);
    assert_eq!(status, 200, "{r2}");
    let pid2 = r2["pid"].as_u64().unwrap();
    assert_ne!(
        pid2, pid1,
        "request_timeout_secs must kill and respawn worker"
    );
    assert_eq!(r2["v"].as_i64(), Some(3));
}

#[cfg(unix)]
#[test]
fn serve_two_models_joined_by_script_and_single_input_from_two_build_inputs() {
    // Part A: two trained models joined by a real script.
    let wd = project(
        r#"version: 1
name: two-models
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  features:
    use: std/preprocess.tabular
    with: { target: y, steps: [ { split: { test: 0.25, seed: 1 } } ] }
  model_a: { use: std/train.smartcore, with: { algorithm: logistic_regression, target: y } }
  model_b: { use: std/train.smartcore, with: { algorithm: decision_tree_classifier, target: y } }
  media:
    use: std/external
    with:
      inputs: { a: dataset, b: dataset }
      outputs: {}
      command: [python3, ./media.py]
      files: [media.py]
      columns: { a: [prediction], b: [prediction] }
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
  features: { data: raw.dataset }
  model_a: { train: features.train }
  model_b: { train: features.train }
inference:
  http: {}
  features: { data: http.rows }
  model_a: { data: features.rows }
  model_b: { data: features.rows }
  media: { a: model_a.rows, b: model_b.rows }
  out: { data: media.rows }
"#,
    );
    wd.write(
        "media.py",
        r#"import json, sys
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    outs = []
    for row in req["inputs"]:
        a = row["a"]["prediction"]
        b = row["b"]["prediction"]
        outs.append({"a": a, "b": b, "avg": (a + b) / 2.0})
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#,
    );
    ok(&wd, &["run"]);
    let (_server, lines) = start_env(&wd, &["--trust-unsafe-flavors"], &[], 1);
    let addr = lines[0].split_once(" on http://").unwrap().1;
    let (status, ans) = predict(addr, r#"[{"x1": 2.5, "x2": 0.2}, {"x1": 0.1, "x2": 0.5}]"#);
    assert_eq!(status, 200, "{ans}");
    for item in ans.as_array().unwrap() {
        let a = item["a"].as_f64().unwrap();
        let b = item["b"].as_f64().unwrap();
        let avg = item["avg"].as_f64().unwrap();
        assert!((avg - (a + b) / 2.0).abs() < 1e-9, "{item}");
    }

    // Part B: shared script with 2 inputs in `build` and only 1 connected in `inference`
    // receives the row directly (not `{"a": row}`), with `target` stripped.
    let wd2 = project(
        r#"version: 1
name: two-in-build-one-in-inf
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  prep:
    use: std/external
    with:
      inputs: { a: dataset, b: dataset }
      outputs: {}
      command: [python3, ./prep.py]
      files: [prep.py]
      target: y
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
  prep: { a: raw.dataset, b: raw.dataset }
inference:
  http: {}
  prep: { a: http.rows }
  out: { data: prep.rows }
"#,
    );
    wd2.write(
        "prep.py",
        r#"import json, sys
from pathlib import Path
cfg = json.loads(Path("config.json").read_text())
if cfg["phase"] == "build":
    Path("state").mkdir(exist_ok=True)
    Path("state/bias.txt").write_text("42")
    Path("outputs.json").write_text(json.dumps({"protocol_version": 1, "status": "produced", "outputs": {}}))
else:
    bias = Path("state/bias.txt").read_text()
    print(json.dumps({"v": 1, "type": "ready"}), flush=True)
    for line in sys.stdin:
        req = json.loads(line)
        outs = []
        for row in req["inputs"]:
            if "a" in row or "y" in row:
                print(json.dumps({"id": req["id"], "ok": False, "error": f"bad shape: {sorted(row.keys())}"}), flush=True)
                outs = None
                break
            outs.append({"x1": row["x1"], "bias": bias})
        if outs is not None:
            print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#,
    );
    ok(&wd2, &["run"]);
    let (_server2, lines2) = start_env(&wd2, &["--trust-unsafe-flavors"], &[], 1);
    let addr2 = lines2[0].split_once(" on http://").unwrap().1;
    let (status, ans) = predict(addr2, r#"{"x1": 3.5, "x2": 1.0, "y": 1}"#);
    assert_eq!(status, 200, "{ans}");
    assert_eq!(ans, serde_json::json!({"x1": 3.5, "bias": "42"}));
}

#[cfg(unix)]
#[test]
fn serve_script_errors_reject_null_remap_and_log_isolation() {
    let wd = WorkDir::new();
    wd.write(
        "first.py",
        r#"import json, sys
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    outs = [None if r.get("null_first") else r for r in req["inputs"]]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#,
    );
    wd.write(
        "second.py",
        r#"import json, os, sys
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    rows = req["inputs"]
    if any(r.get("crash") for r in rows):
        sys.stderr.write(f"CRASH_STDERR_4419 {os.environ['TOK']}\n")
        sys.stderr.flush()
        sys.exit(1)
    if any(r.get("err") for r in rows):
        print(json.dumps({"id": req["id"], "ok": False, "error": "ERROR_SENTINEL_6641"}), flush=True)
        continue
    rej = next((i for i, r in enumerate(rows) if r.get("rej")), None)
    if rej is not None:
        print(json.dumps({"id": req["id"], "ok": False, "reject": {"index": rej, "message": "REJECT_SENTINEL_8812"}}), flush=True)
        continue
    print(json.dumps({"id": req["id"], "ok": True, "outputs": [{"ok": r["x"]} for r in rows]}), flush=True)
"#,
    );
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: script-errors
blocks:
  http: { use: std/source.http }
  first:
    use: std/external
    with:
      command: [python3, ./first.py]
      files: [first.py]
      inputs: { data: dataset }
      outputs: {}
  second:
    use: std/external
    with:
      command: [python3, ./second.py]
      files: [second.py]
      inputs: { data: dataset }
      outputs: {}
      columns: [x]
      secrets: [TOK]
  out: { use: std/sink.reply }
inference:
  http: {}
  first: { data: http.rows }
  second: { data: first.rows }
  out: { data: second.rows }
"#,
    );
    ok(&wd, &["run"]);
    let (_server, lines) = start_env(
        &wd,
        &["--trust-unsafe-flavors", "--trust-package-io"],
        &[("MALLOPS_SECRET_TOK", "SECRET_TOK_9981")],
        1,
    );
    let addr = lines[0].split_once(" on http://").unwrap().1;

    // 1. Missing required column -> 400 with node, index, and column name.
    let (status, body) = predict(addr, r#"{"z": 1}"#);
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body,
        serde_json::json!({
            "error": "row 0 refused by `second`: missing column 'x'",
            "node": "second",
            "index": 0,
        })
    );

    // 2. `null` row before rejected row: BOTH `index` and `error` report original index 1.
    let (status, body) = predict(
        addr,
        r#"[{"null_first": true, "x": 1}, {"x": 2, "rej": true}]"#,
    );
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body,
        serde_json::json!({
            "error": "row 1 refused by `second`: REJECT_SENTINEL_8812",
            "node": "second",
            "index": 1,
        })
    );

    // 3. Script `error`: 500 with `{"error": "<node>: <text>", "node": "<node>"}`.
    let (status, body) = predict(addr, r#"{"x": 1, "err": true}"#);
    assert_eq!(status, 500, "{body}");
    assert_eq!(
        body,
        serde_json::json!({
            "error": "second: ERROR_SENTINEL_6641",
            "node": "second",
        })
    );

    // 4. Crash: generic 500 to client; crash stderr logged with secret masked.
    let (status, body) = predict(addr, r#"{"x": 1, "crash": true}"#);
    assert_eq!(status, 500, "{body}");
    assert_eq!(body, serde_json::json!({"error": "prediction failed"}));

    // Wait for log flush, then verify log isolation.
    let log = || std::fs::read_to_string(wd.path().join("serve.log")).unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || log()
            .contains("CRASH_STDERR_4419")),
        "{}",
        log()
    );
    let log = log();
    assert!(
        !log.contains("REJECT_SENTINEL_8812"),
        "reject leaked to log:\n{log}"
    );
    assert!(
        !log.contains("ERROR_SENTINEL_6641"),
        "script error leaked to log:\n{log}"
    );
    assert!(
        !log.contains("SECRET_TOK_9981"),
        "secret leaked to log:\n{log}"
    );
    assert!(log.contains("CRASH_STDERR_4419 ***"), "{log}");
}

#[cfg(unix)]
#[test]
fn serve_script_sighup_reload_and_sigterm_process_group() {
    use std::io::BufRead as _;
    use std::os::unix::process::CommandExt as _;

    // Part A: SIGHUP reload to a package with a new script.
    let wd = WorkDir::new();
    let script_v = |v: u32| {
        format!(
            r#"import json, os, sys
print(json.dumps({{"v": 1, "type": "ready"}}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    outs = [{{"v": {v}, "cwd": os.getcwd()}} for _ in req["inputs"]]
    print(json.dumps({{"id": req["id"], "ok": True, "outputs": outs}}), flush=True)
"#
        )
    };
    wd.write("step.py", &script_v(1));
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: script-reload
blocks:
  http: { use: std/source.http }
  s:
    use: std/external
    with:
      command: [python3, ./step.py]
      files: [step.py]
      inputs: { data: dataset }
      outputs: {}
  out: { use: std/sink.reply }
inference:
  http: {}
  s: { data: http.rows }
  out: { data: s.rows }
"#,
    );
    ok(&wd, &["run"]);
    let (server, lines) = start_env(&wd, &["--trust-unsafe-flavors"], &[], 1);
    let addr = lines[0].split_once(" on http://").unwrap().1;
    let (status, r1) = predict(addr, r#"{}"#);
    assert_eq!((status, r1["v"].as_u64()), (200, Some(1)));
    let cwd1 = std::path::PathBuf::from(r1["cwd"].as_str().unwrap());
    assert!(cwd1.exists());

    // Build new package with updated script and send SIGHUP.
    wd.write("step.py", &script_v(2));
    ok(&wd, &["run"]);
    let st = Command::new("kill")
        .args(["-HUP", &server.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    let mut cwd2 = std::path::PathBuf::new();
    assert!(
        wait_until(Duration::from_secs(10), || {
            let (status, r) = predict(addr, r#"{}"#);
            if status == 200 && r["v"].as_u64() == Some(2) {
                cwd2 = std::path::PathBuf::from(r["cwd"].as_str().unwrap());
                true
            } else {
                false
            }
        }),
        "SIGHUP did not reload the new script"
    );
    assert_ne!(cwd2, cwd1);
    assert!(
        wait_until(Duration::from_secs(5), || !cwd1.exists()),
        "old script workdir still exists after SIGHUP: {}",
        cwd1.display()
    );
    drop(server);

    // Part B: SIGTERM to the server's process group while a request is in flight -> finishes 200.
    let wd_term = WorkDir::new();
    let started_marker = wd_term.path().join("inflight");
    wd_term.write(
        "slow.py",
        r#"import json, os, sys, time
from pathlib import Path
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    Path(os.environ["MARKER"]).write_text("in")
    time.sleep(0.5)
    outs = [{"done": True} for _ in req["inputs"]]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#,
    );
    wd_term.write(
        "mallops.yaml",
        r#"version: 1
name: script-sigterm
blocks:
  http: { use: std/source.http }
  s:
    use: std/external
    with:
      command: [python3, ./slow.py]
      files: [slow.py]
      inputs: { data: dataset }
      outputs: {}
      env: [MARKER]
  out: { use: std/sink.reply }
inference:
  http: {}
  s: { data: http.rows }
  out: { data: s.rows }
"#,
    );
    ok(&wd_term, &["run"]);
    let mut child = Kill(
        Command::new(BIN)
            .current_dir(wd_term.path())
            .env("MARKER", started_marker.to_str().unwrap())
            .args([
                "serve",
                "--port",
                "0",
                "--trust-unsafe-flavors",
                "--trust-package-io",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let addr = line
        .trim()
        .split_once(" on http://")
        .unwrap_or_else(|| panic!("stdout: {line:?}"))
        .1
        .to_owned();
    let pgid = child.id();

    let req_thread = std::thread::spawn(move || predict(&addr, r#"{}"#));
    assert!(
        wait_until(Duration::from_secs(5), || started_marker.exists()),
        "in-flight request never reached the script"
    );
    // Send SIGTERM to the server's entire process group (`-<pgid>`).
    let st = Command::new("kill")
        .args(["-TERM", "--", &format!("-{pgid}")])
        .status()
        .unwrap();
    assert!(st.success());

    let (status, body) = req_thread.join().unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, serde_json::json!({"done": true}));
    assert!(
        wait_until(Duration::from_secs(10), || {
            child.try_wait().unwrap().is_some()
        }),
        "server did not exit after SIGTERM"
    );
    assert_eq!(child.wait().unwrap().code(), Some(0));
}

#[cfg(unix)]
#[test]
fn three_monitors_detect_drift_independently_in_monitor_and_log() {
    let wd = WorkDir::new();
    let mut data = String::from("x1,x2,x3,y\n");
    for i in 0..400usize {
        let x1 = (i % 17) as f64;
        let x2 = ((i / 17) % 19) as f64;
        let x3 = ((i * 7 + 3) % 23) as f64;
        data.push_str(&format!("{x1},{x2},{x3},{x3}\n"));
    }
    wd.write("d.csv", &data);
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: three-monitors
blocks:
  raw: { use: std/ingest.csv, with: { path: d.csv } }
  watch_raw:
    use: std/monitor.profile
    with: { columns: [x1], window: 10, consecutive: 1 }
  features:
    use: std/preprocess.tabular
    with:
      target: y
      steps:
        - split: { test: 0.25, seed: 1 }
        - scale: { method: standard }
  watch_feat:
    use: std/monitor.profile
    with: { input: features, columns: [x2], window: 10, consecutive: 1 }
  model:
    use: std/train.smartcore
    with: { algorithm: linear_regression, target: y }
  eval: { use: std/evaluate.regression, with: {} }
  watch_pred:
    use: std/monitor.profile
    with: { window: 10, consecutive: 1 }
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
  watch_raw: { data: raw.dataset }
  features: { data: raw.dataset }
  watch_feat: { data: features.train }
  model: { train: features.train }
  eval: { model: model.model, test: features.test }
  watch_pred: { data: eval.predictions }
inference:
  http: {}
  watch_raw: { data: http.rows }
  features: { data: watch_raw.rows }
  watch_feat: { data: features.rows }
  model: { data: watch_feat.rows }
  watch_pred: { data: model.rows }
  out: { data: watch_pred.rows }
"#,
    );
    ok(&wd, &["run"]);
    let (mut server, lines) = start(&wd, &[], ("UNUSED", ""), 1);
    let addr = lines[0].split_once(" on http://").unwrap().1;

    let monitor = || -> Value {
        let res = common::http(
            addr,
            "GET /monitor HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        );
        let (head, body) = res.split_once("\r\n\r\n").unwrap();
        assert_eq!(&head[9..12], "200", "{res}");
        serde_json::from_str(body).unwrap()
    };
    let send = |x1: f64, x2: f64, x3: f64| {
        let body =
            serde_json::to_string(&vec![serde_json::json!({"x1": x1, "x2": x2, "x3": x3}); 10])
                .unwrap();
        let (st, _) = predict(addr, &body);
        assert_eq!(st, 200);
    };
    let drifting = |m: &Value| {
        (
            m["nodes"]["watch_raw"]["columns"]["x1"]["drifting"].as_bool(),
            m["nodes"]["watch_feat"]["columns"]["x2"]["drifting"].as_bool(),
            m["nodes"]["watch_pred"]["columns"]["prediction"]["drifting"].as_bool(),
        )
    };

    // Normal rows: no monitor drifts.
    send(8.0, 9.0, 11.0);
    assert_eq!(
        drifting(&monitor()),
        (Some(false), Some(false), Some(false))
    );

    // Shift x1 only: only watch_raw drifts.
    send(987_654_321.0, 9.0, 11.0);
    assert_eq!(drifting(&monitor()), (Some(true), Some(false), Some(false)));

    // Recover x1, shift x2 only: only watch_feat drifts.
    send(8.0, 987_654_321.0, 11.0);
    assert_eq!(drifting(&monitor()), (Some(false), Some(true), Some(false)));

    // Recover x2, shift x3 only: only watch_pred drifts.
    send(8.0, 9.0, 987_654_321.0);
    assert_eq!(drifting(&monitor()), (Some(false), Some(false), Some(true)));

    let st = Command::new("kill")
        .args(["-TERM", &server.id().to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    assert!(
        wait_until(Duration::from_secs(10), || server
            .try_wait()
            .unwrap()
            .is_some()),
        "server did not exit"
    );

    let log = std::fs::read_to_string(wd.path().join("serve.log")).unwrap();
    for (node, col) in [
        ("watch_raw", "x1"),
        ("watch_feat", "x2"),
        ("watch_pred", "prediction"),
    ] {
        let want_node = format!("node=\"{node}\"");
        let want_col = format!("column=\"{col}\"");
        assert!(
            log.lines().any(|l| l.contains("input drift detected")
                && l.contains(&want_node)
                && l.contains(&want_col)),
            "missing drift log for {node}/{col}:\n{log}"
        );
    }
    assert!(!log.contains("987654321"), "raw values in log:\n{log}");
}
