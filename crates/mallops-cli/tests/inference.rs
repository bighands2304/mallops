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
