//! `mallops runs list|compare` and `runs/<id>/config.json` (issue #124). Cross-platform: the
//! pipeline is ingest.csv -> preprocess -> train.smartcore -> evaluate on the churn example data.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::fs;
use std::path::Path;

use common::{WorkDir, read_json, run_cli, stderr, stdout};
use serde_json::Value;

const SECRET: &str = "topsecret";

/// Pins the key order of a `--json` report: serde_json without `preserve_order` re-emits a `Value`
/// with sorted keys, so this fails if the report's keys are not alphabetical. Only keys are compared
/// (a float does not always survive the round trip through `Value`).
fn assert_sorted_pretty(out: &[u8]) {
    let keys = |t: &str| -> Vec<String> {
        t.lines()
            .filter_map(|l| l.trim_start().strip_prefix('"')?.split_once("\": "))
            .map(|(k, _)| k.to_owned())
            .collect()
    };
    let text = String::from_utf8_lossy(out);
    let v: Value = serde_json::from_str(&text).unwrap();
    let sorted = serde_json::to_string_pretty(&v).unwrap();
    assert!(!keys(&text).is_empty());
    assert_eq!(keys(&text), keys(&sorted));
}

fn pipeline(sink: &str, alpha: &str, extra: &str) -> String {
    format!(
        r#"version: 1
name: runs-test
store: {{ path: .mallops }}
lineage: [{{ sink: {sink} }}]
blocks:
  raw: {{ use: std/ingest.csv, with: {{ path: data/customers.csv }} }}
  features:
    use: std/preprocess.tabular
    in: {{ data: raw.dataset }}
    with:
      target: churned
      steps:
        - select: {{ columns: [tenure_months, monthly_charges, support_calls] }}
        - split: {{ test: 0.25, seed: 42 }}
        - scale: {{ method: standard }}
  model:
    use: std/train.smartcore
    in: {{ train: features.train }}
    with: {{ algorithm: logistic_regression, hyperparameters: {{ alpha: {alpha} }} }}
  eval:
    use: std/evaluate.classification
    in: {{ model: model.model, test: features.test }}
    with: {{}}
  tok: {{ use: core/noop, with: {{ token: "${{secret:TOK}}", note: "${{env:P}}" {extra} }} }}
"#
    )
}

fn workdir() -> WorkDir {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/churn/data/customers.csv");
    let wd = WorkDir::new();
    wd.write("data/customers.csv", &fs::read_to_string(src).unwrap());
    wd
}

/// Runs the pipeline in `wd` and returns its run id.
fn run(wd: &WorkDir, yaml: &str, env: &[(&str, &str)]) -> (String, std::process::Output) {
    wd.write("mallops.yaml", yaml);
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .envs([("P", "x"), ("TOK", "x"), ("MALLOPS_SECRET_TOK", SECRET)])
        .envs(env.iter().copied())
        .args(["run"])
        .output()
        .unwrap();
    let text = stdout(&out);
    let id = text
        .lines()
        .find_map(|l| l.strip_prefix("run "))
        .and_then(|l| l.split(':').next())
        .unwrap_or_else(|| panic!("no run line: {text}\n{}", stderr(&out)))
        .to_owned();
    (id, out)
}

fn config_json(wd: &WorkDir, run: &str) -> String {
    fs::read_to_string(
        wd.path()
            .join(format!(".mallops/meta/runs/{run}/config.json")),
    )
    .unwrap()
}

#[test]
fn compare_shows_hyperparameter_diff_and_metric_delta_for_both_sinks() {
    for sink in ["json", "sqlite"] {
        let wd = workdir();
        let (a, out) = run(&wd, &pipeline(sink, "0.0", ""), &[]);
        assert_eq!(out.status.code(), Some(0), "{sink}: {}", stderr(&out));
        let (b, _) = run(&wd, &pipeline(sink, "1000.0", ""), &[]);

        let out = run_cli(wd.path(), &["runs", "compare", &a, &b]);
        assert_eq!(out.status.code(), Some(0), "{sink}: {}", stderr(&out));
        let text = stdout(&out);
        assert!(
            text.contains("model.with.hyperparameters.alpha: 0.0 -> 1000.0"),
            "{sink}: {text}"
        );
        assert!(
            text.lines()
                .any(|l| l.contains("eval.") && l.contains("->") && l.contains("(")),
            "{sink}: {text}"
        );

        let out = run_cli(wd.path(), &["runs", "compare", &a, &b, "--json"]);
        assert_sorted_pretty(&out.stdout);
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["a"], a.as_str());
        assert_eq!(v["config"][0]["key"], "model.with.hyperparameters.alpha");
        let mut nonzero = false;
        for m in v["metrics"].as_array().unwrap() {
            let (x, y) = (m["a"].as_f64().unwrap(), m["b"].as_f64().unwrap());
            assert_eq!(m["delta"].as_f64().unwrap(), y - x, "{sink}: {m}");
            if y != x {
                nonzero = true;
                // Text: `name: a -> b (delta)` with the sign of b - a.
                let sign = if y > x { "(+" } else { "(-" };
                let line = text
                    .lines()
                    .find(|l| {
                        l.trim_start()
                            .starts_with(&format!("{}:", m["name"].as_str().unwrap()))
                    })
                    .unwrap_or_else(|| panic!("{sink}: no line for {m} in {text}"));
                assert!(line.contains(sign), "{sink}: {line}");
            }
        }
        assert!(nonzero, "{sink}: some metric must change: {v}");
        let arts = v["artifacts"].as_array().unwrap();
        let nodes: Vec<&str> = arts.iter().map(|x| x["node"].as_str().unwrap()).collect();
        assert!(nodes.contains(&"model"), "{sink}: {v}");
        assert!(nodes.windows(2).all(|w| w[0] < w[1]), "sorted: {nodes:?}");
        for x in arts {
            assert_ne!(x["a"], x["b"], "{sink}: {x}");
            let ids = |k| {
                x[k].as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let line = format!(
                "  {}: {} -> {}",
                x["node"].as_str().unwrap(),
                ids("a"),
                ids("b")
            );
            assert!(text.contains(&line), "{sink}: {line} not in {text}");
        }

        let out = run_cli(wd.path(), &["runs", "list"]);
        let text = stdout(&out);
        assert!(text.starts_with("RUN"), "{text}");
        assert!(
            text.contains("runs-test") && text.contains("succeeded"),
            "{text}"
        );
        let pos = |id: &str| text.find(id).unwrap();
        assert!(pos(&b) < pos(&a), "newest first: {text}");

        let out = run_cli(wd.path(), &["runs", "list", "--json"]);
        assert_sorted_pretty(&out.stdout);
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v.as_array().unwrap().len(), 2);
        assert_eq!(v[0]["run"], b.as_str());
        assert_eq!(v[0]["pipeline"], "runs-test");
        assert!(!v[0]["metrics"].as_object().unwrap().is_empty());

        let out = run_cli(wd.path(), &["runs", "compare", &a, "nope"]);
        assert_eq!(out.status.code(), Some(1));
        assert!(
            stderr(&out).contains("run not found: nope"),
            "{}",
            stderr(&out)
        );
    }
}

#[test]
fn env_values_are_recorded_and_secrets_never_reach_config_or_compare() {
    let wd = workdir();
    let yaml = pipeline("json", "0.0", "");
    let (a, _) = run(&wd, &yaml, &[("P", "p-one"), ("TOK", SECRET)]);
    let yaml_b = pipeline("json", "0.0", ", q: \"${env:Q}\"");
    let (b, _) = run(
        &wd,
        &yaml_b,
        &[("P", "p-two"), ("TOK", SECRET), ("Q", "q-val")],
    );
    for (id, p) in [(&a, "p-one"), (&b, "p-two")] {
        let cfg = config_json(&wd, id);
        assert!(
            cfg.contains("${env:P}") && cfg.contains("${secret:TOK}"),
            "{cfg}"
        );
        let v: Value = serde_json::from_str(&cfg).unwrap();
        assert_eq!(v["env"]["P"], p, "{cfg}");
        assert!(!cfg.contains(SECRET), "{cfg}");
    }
    let out = run_cli(wd.path(), &["runs", "compare", &a, &b]);
    let text = stdout(&out);
    assert!(text.contains("env:\n  P: p-one -> p-two"), "{text}");
    assert!(text.contains("  Q: <absent> -> q-val"), "{text}");
    assert!(
        !text.contains("config differs") && !text.contains(SECRET),
        "{text}"
    );
    let json = stdout(&run_cli(wd.path(), &["runs", "compare", &a, &b, "--json"]));
    assert_sorted_pretty(json.as_bytes());
    let v: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(
        v["env"][0],
        serde_json::json!({"name": "P", "a": "p-one", "b": "p-two"})
    );
    assert!(v["env_changed"].as_array().unwrap().is_empty());
    let list = stdout(&run_cli(wd.path(), &["runs", "list", "--json"]));
    assert!(list.contains("p-one") && !list.contains(SECRET), "{list}");
    let v: Value = serde_json::from_str(&list).unwrap();
    assert_eq!(v[0]["env"]["P"], "p-two");
}

#[test]
fn env_in_with_changes_data_and_shows_in_compare_for_both_sinks() {
    for sink in ["json", "sqlite"] {
        let wd = workdir();
        let csv = fs::read_to_string(wd.path().join("data/customers.csv")).unwrap();
        wd.write(
            "data/small.csv",
            &csv.lines().take(120).collect::<Vec<_>>().join("\n"),
        );
        let yaml =
            pipeline(sink, "0.0", "").replace("data/customers.csv", "\"data/${env:DATA}.csv\"");
        let (a, out) = run(&wd, &yaml, &[("DATA", "customers"), ("UNUSED", "u")]);
        assert_eq!(out.status.code(), Some(0), "{sink}: {}", stderr(&out));
        let (b, _) = run(&wd, &yaml, &[("DATA", "small"), ("UNUSED", "u")]);
        let text = stdout(&run_cli(wd.path(), &["runs", "compare", &a, &b]));
        assert!(
            text.contains("env:\n  DATA: customers -> small"),
            "{sink}: {text}"
        );
        assert!(
            text.lines()
                .any(|l| l.contains("eval.") && l.contains("->") && l.contains("(")),
            "{sink}: {text}"
        );
        let json = stdout(&run_cli(wd.path(), &["runs", "compare", &a, &b, "--json"]));
        assert_sorted_pretty(json.as_bytes());
        let v: Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            v["env"][0],
            serde_json::json!({"name": "DATA", "a": "customers", "b": "small"})
        );
        assert!(v["env_changed"].as_array().unwrap().is_empty());
        let cfg: Value = serde_json::from_str(&config_json(&wd, &a)).unwrap();
        assert!(cfg["env"].as_object().unwrap().contains_key("P"), "{cfg}");
        assert!(
            !cfg["env"].as_object().unwrap().contains_key("UNUSED"),
            "{cfg}"
        );
    }
}

#[test]
fn only_with_env_is_recorded_and_secret_named_env_is_dropped() {
    let wd = workdir();
    // `SP` is only used in `store.path`, `MALLOPS_SECRET_TOK` is a secret named as env.
    let yaml = pipeline("json", "0.0", ", leak: \"${env:MALLOPS_SECRET_TOK}\"")
        .replace("path: .mallops", "path: \"${env:SP}\"");
    wd.write("mallops.yaml", &yaml);
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .envs([
            ("P", "x"),
            ("TOK", "x"),
            ("SP", ".mallops"),
            ("MALLOPS_SECRET_TOK", SECRET),
        ])
        .arg("run")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let err = stderr(&out);
    for part in [
        "${env:MALLOPS_SECRET_TOK} is not recorded in the configuration of the run",
        "its value is in the package if the block is also in `inference`",
        "${secret:",
    ] {
        assert!(err.contains(part), "{err}");
    }
    assert!(!err.contains(SECRET), "{err}");
    let id = stdout(&out)
        .lines()
        .find_map(|l| l.strip_prefix("run "))
        .and_then(|l| l.split(':').next())
        .unwrap()
        .to_owned();
    let cfg = config_json(&wd, &id);
    let v: Value = serde_json::from_str(&cfg).unwrap();
    assert_eq!(v["env"], serde_json::json!({"P": "x"}), "{cfg}");
    assert!(!cfg.contains(SECRET), "{cfg}");
    // A second run, then every reader: the secret value is nowhere.
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .envs([
            ("P", "y"),
            ("TOK", "x"),
            ("SP", ".mallops"),
            ("MALLOPS_SECRET_TOK", SECRET),
        ])
        .arg("run")
        .output()
        .unwrap();
    let id2 = stdout(&out)
        .lines()
        .find_map(|l| l.strip_prefix("run "))
        .and_then(|l| l.split(':').next())
        .unwrap()
        .to_owned();
    let read = |args: &[&str]| {
        let out = std::process::Command::new(common::BIN)
            .current_dir(wd.path())
            .env("SP", ".mallops")
            .args(args)
            .output()
            .unwrap();
        format!("{}{}", stdout(&out), stderr(&out))
    };
    let texts = [
        read(&["runs", "compare", &id, &id2]),
        read(&["runs", "compare", &id, &id2, "--json"]),
        read(&["runs", "list", "--json"]),
    ];
    assert!(texts[0].contains("P: x -> y"), "{}", texts[0]);
    for t in &texts {
        assert!(!t.contains(SECRET), "{t}");
    }
}

#[test]
fn old_config_json_without_env_falls_back_to_config_differs() {
    let wd = workdir();
    let yaml = pipeline("json", "0.0", "");
    let (a, _) = run(&wd, &yaml, &[("P", "p-one")]);
    let (b, _) = run(&wd, &yaml, &[("P", "p-two")]);
    for id in [&a, &b] {
        let path = wd
            .path()
            .join(format!(".mallops/meta/runs/{id}/config.json"));
        let mut v: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        v.as_object_mut().unwrap().remove("env");
        fs::write(&path, v.to_string()).unwrap();
    }
    let text = stdout(&run_cli(wd.path(), &["runs", "compare", &a, &b]));
    assert!(text.contains("tok: config differs"), "{text}");
    let json = stdout(&run_cli(wd.path(), &["runs", "compare", &a, &b, "--json"]));
    assert_sorted_pretty(json.as_bytes());
    assert!(!json.contains("\"env_changed\": []"), "{json}");
    let list = stdout(&run_cli(wd.path(), &["runs", "list", "--json"]));
    let v: Value = serde_json::from_str(&list).unwrap();
    assert!(v[0]["env"].is_null());
}

#[test]
fn failed_run_still_has_config_json() {
    let wd = workdir();
    let yaml =
        pipeline("json", "0.0", "").replace("path: data/customers.csv", "path: data/missing.csv");
    let (id, out) = run(&wd, &yaml, &[("P", "x")]);
    assert_eq!(out.status.code(), Some(1));
    assert!(config_json(&wd, &id).contains("core/noop"));
    let out = run_cli(wd.path(), &["runs", "list"]);
    assert!(stdout(&out).contains("failed"), "{}", stdout(&out));
}

#[test]
fn runs_work_with_pipeline_in_subdirectory_and_need_a_sink() {
    let wd = workdir();
    fs::create_dir_all(wd.path().join("sub")).unwrap();
    wd.write(
        "sub/data/customers.csv",
        &fs::read_to_string(wd.path().join("data/customers.csv")).unwrap(),
    );
    wd.write("sub/mallops.yaml", &pipeline("sqlite", "0.0", ""));
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .envs([("P", "x"), ("TOK", "x")])
        .args(["run", "-f", "sub/mallops.yaml"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let out = run_cli(wd.path(), &["runs", "list", "-f", "sub/mallops.yaml"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(stdout(&out).contains("runs-test"), "{}", stdout(&out));
    assert!(read_json(&wd.path().join("sub/.mallops/meta/runs/latest.json"))["run"].is_string());

    wd.write(
        "off.yaml",
        &pipeline("json", "0.0", "").replace("[{ sink: json }]", "off"),
    );
    let out = run_cli(wd.path(), &["runs", "list", "-f", "off.yaml"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("mallops runs needs a `json` or `sqlite` lineage sink"),
        "{}",
        stderr(&out)
    );
}

fn cli(wd: &WorkDir, args: &[&str]) -> std::process::Output {
    std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .envs([("P", "x"), ("TOK", "x")])
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn runs_ignore_remote_sinks_with_unset_env() {
    let wd = workdir();
    let (id, _) = run(&wd, &pipeline("json", "0.0", ""), &[]);
    let yaml = pipeline("json", "0.0", "").replace(
        "[{ sink: json }]",
        r#"[{ sink: json }, { sink: openlineage, with: { url: "${env:OL_URL}" } }, { sink: mlflow, with: { tracking_uri: "${env:MLFLOW_URI}" } }]"#,
    );
    wd.write("remote.yaml", &yaml);
    let out = cli(&wd, &["runs", "list", "-f", "remote.yaml"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(stdout(&out).contains(&id), "{}", stdout(&out));
}

#[test]
fn runs_reject_memory_store() {
    let wd = workdir();
    wd.write(
        "mem.yaml",
        &pipeline("json", "0.0", "")
            .replace("store: { path: .mallops }", "store: { kind: memory }"),
    );
    let out = cli(&wd, &["runs", "list", "-f", "mem.yaml"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("runs needs a persistent store"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn compare_without_config_json_notes_it_and_truncated_runs_are_skipped() {
    let wd = workdir();
    let (a, _) = run(&wd, &pipeline("json", "0.0", ""), &[]);
    let (b, _) = run(&wd, &pipeline("json", "1000.0", ""), &[]);
    fs::remove_file(
        wd.path()
            .join(format!(".mallops/meta/runs/{a}/config.json")),
    )
    .unwrap();
    // A lineage file cut before `run_started`.
    wd.write(
        ".mallops/meta/runs/01TRUNCATED/lineage.json",
        r#"{"v":1,"run":"01TRUNCATED","events":[{"event":"block_finished","run":"01TRUNCATED","node":"x"}]}"#,
    );
    let out = run_cli(wd.path(), &["runs", "compare", &a, &b]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let err = stderr(&out);
    assert!(
        err.contains(&format!("note: run {a} has no config.json")),
        "{err}"
    );
    assert!(err.contains("warning: skipping run 01TRUNCATED"), "{err}");
    let text = stdout(&out);
    assert!(
        !text.contains("hyperparameters.alpha"),
        "no config section: {text}"
    );
    let out = run_cli(wd.path(), &["runs", "list", "--json"]);
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v.as_array().unwrap().len(), 2);
    let ra = v
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["run"] == a.as_str())
        .unwrap();
    assert!(ra["pipeline"].is_null());
}

#[test]
fn sqlite_sink_wins_over_json() {
    let wd = workdir();
    let (id, out) = run(&wd, &pipeline("json }, { sink: sqlite", "0.0", ""), &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    fs::remove_file(
        wd.path()
            .join(format!(".mallops/meta/runs/{id}/lineage.json")),
    )
    .unwrap();
    wd.write("only-json.yaml", &pipeline("json", "0.0", ""));
    let out = cli(&wd, &["runs", "list", "-f", "only-json.yaml"]);
    assert!(
        !stdout(&out).contains(&id),
        "json source must be empty: {}",
        stdout(&out)
    );
    let out = cli(&wd, &["runs", "list"]);
    assert!(
        stdout(&out).contains(&id),
        "sqlite source: {}",
        stdout(&out)
    );
}

/// `(path, body)` of every request the mock received.
type Seen = std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>;

/// Minimal MLflow mock on loopback: returns its tracking URI and the bodies of every request.
fn mlflow_mock() -> (String, Seen) {
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("http://{}/mlflow", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
    let log = Arc::clone(&seen);
    let ids = Arc::new(AtomicUsize::new(0));
    std::thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let (log, ids) = (Arc::clone(&log), Arc::clone(&ids));
            std::thread::spawn(move || {
                let mut rd = BufReader::new(conn.try_clone().unwrap());
                let mut conn = conn;
                let mut line = String::new();
                rd.read_line(&mut line).unwrap();
                let path = line.split(' ').nth(1).unwrap_or_default().to_owned();
                let mut len = 0;
                loop {
                    line.clear();
                    rd.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; len];
                rd.read_exact(&mut body).unwrap();
                log.lock()
                    .unwrap()
                    .push((path.clone(), String::from_utf8_lossy(&body).into_owned()));
                let (status, reply) = if path.contains("get-by-name") {
                    (
                        404,
                        r#"{"error_code":"RESOURCE_DOES_NOT_EXIST"}"#.to_owned(),
                    )
                } else if path.contains("experiments/create") {
                    (200, r#"{"experiment_id":"1"}"#.to_owned())
                } else if path.contains("runs/create") {
                    let n = ids.fetch_add(1, Ordering::SeqCst);
                    (200, format!(r#"{{"run":{{"info":{{"run_id":"r{n}"}}}}}}"#))
                } else {
                    (200, "{}".to_owned())
                };
                let _ = write!(
                    conn,
                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
            });
        }
    });
    (uri, seen)
}

#[test]
fn mlflow_receives_env_run_params_and_raw_node_params_never_secrets() {
    let wd = workdir();
    let (uri, seen) = mlflow_mock();
    let sentinel = "sentinel-env-value-9f3";
    wd.write(
        "mallops.yaml",
        &format!(
            r#"version: 1
name: mlflow-raw
store: {{ path: .mallops }}
lineage: [{{ sink: mlflow, with: {{ tracking_uri: "{uri}" }} }}]
blocks:
  tok: {{ use: core/noop, with: {{ token: "${{secret:TOK}}", note: "${{env:P}}", leak: "${{env:MALLOPS_SECRET_TOK}}" }} }}
"#
        ),
    );
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .envs([("P", sentinel), ("MALLOPS_SECRET_TOK", SECRET)])
        .arg("run")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let reqs = seen.lock().unwrap();
    let batches: Vec<&str> = reqs
        .iter()
        .filter(|(p, _)| p.contains("log-batch"))
        .map(|(_, b)| b.as_str())
        .collect();
    assert!(
        batches
            .iter()
            .any(|b| b.contains("${env:P}") && b.contains("${secret:TOK}")),
        "literal references expected in {batches:?}"
    );
    // Node params stay literal; the env value travels only in a run-level batch.
    let with_sentinel: Vec<&&str> = batches.iter().filter(|b| b.contains(sentinel)).collect();
    assert_eq!(with_sentinel.len(), 1, "{batches:?}");
    assert!(
        with_sentinel[0].contains("\"env.P\"") && !with_sentinel[0].contains("${env:P}"),
        "{with_sentinel:?}"
    );
    // The env batch targets the parent run (named after the pipeline), not the nested run.
    let creates: Vec<Value> = reqs
        .iter()
        .filter(|(p, _)| p.contains("runs/create"))
        .map(|(_, b)| serde_json::from_str(b).unwrap())
        .collect();
    let parent = creates
        .iter()
        .position(|c| c["run_name"] == "mlflow-raw")
        .unwrap();
    let nested = creates.iter().position(|c| c["run_name"] == "tok").unwrap();
    let env_batch: Value = serde_json::from_str(with_sentinel[0]).unwrap();
    assert_eq!(env_batch["run_id"], format!("r{parent}"));
    assert_ne!(env_batch["run_id"], format!("r{nested}"));
    for (path, body) in reqs.iter() {
        assert!(!body.contains(SECRET), "{path}: {body}");
    }
}
