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
