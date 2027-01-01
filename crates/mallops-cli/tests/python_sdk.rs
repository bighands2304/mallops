//! `examples/python-sdk` and `examples/own-code` end to end: `std/external` blocks written with
//! the Python SDK, run, cached, and served live. Skipped when Python (or `pyarrow`) is not found.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::fs;
use std::path::Path;
use std::process::Command;

use common::{BIN, WorkDir, stderr, stdout};

const PYTHON: &str = if cfg!(windows) { "python" } else { "python3" };

fn python_available() -> bool {
    let ok = Command::new(PYTHON)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("skipped: `{PYTHON}` not found in PATH");
    }
    ok
}

/// Runs the CLI with an absolute `PYTHONPATH` to the SDK (the child env is cleared otherwise).
fn run(cwd: &Path) -> std::process::Output {
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/src");
    Command::new(BIN)
        .current_dir(cwd)
        .args(["run", "-f", "mallops.yaml"])
        .env("PYTHONPATH", sdk)
        .output()
        .expect("failed to execute mallops binary")
}

#[test]
fn python_sdk_example_run_and_cache() {
    if !python_available() {
        return;
    }
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/python-sdk");
    let wd = WorkDir::new();
    for rel in ["make.py", "stats.py"] {
        wd.write(rel, &fs::read_to_string(src.join(rel)).unwrap());
    }
    let yaml = fs::read_to_string(src.join("mallops.yaml")).unwrap();
    wd.write("mallops.yaml", &yaml.replace("python3", PYTHON));

    let first = run(wd.path());
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert!(
        stdout(&first).contains("2 executed, 0 cached"),
        "{}",
        stdout(&first)
    );
    let second = run(wd.path());
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert!(
        stdout(&second).contains("0 executed, 2 cached"),
        "{}",
        stdout(&second)
    );
}

#[cfg(unix)]
fn python_has(module: &str) -> bool {
    Command::new(PYTHON)
        .args(["-c", &format!("import {module}")])
        .output()
        .is_ok_and(|o| o.status.success())
}

#[cfg(unix)]
#[test]
fn own_code_example_run_and_serve_live() {
    use std::io::{BufRead as _, BufReader};
    use std::process::Stdio;

    use common::{Kill, http, read_json};
    use mallops_core::{ArtifactId, ArtifactStore, LocalStore};
    use mallops_std::predictor::{PredictInput, Predictor, SmartcorePredictor};
    use serde_json::{Value, json};

    if !python_available() {
        return;
    }
    if !python_has("pyarrow") {
        eprintln!("skipped: `pyarrow` not found in `{PYTHON}`");
        return;
    }

    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/own-code");
    let wd = WorkDir::new();
    for rel in ["prep.py", "data/readings.csv"] {
        wd.write(rel, &fs::read_to_string(src.join(rel)).unwrap());
    }
    let need_pythonpath = !python_has("mallops.external");
    let mut yaml = fs::read_to_string(src.join("mallops.yaml"))
        .unwrap()
        .replace("python3", PYTHON);
    if need_pythonpath {
        yaml = yaml.replace(
            "      files: [prep.py]\n",
            "      files: [prep.py]\n      env: [PYTHONPATH]\n",
        );
    }
    wd.write("mallops.yaml", &yaml);

    let out = run(wd.path());
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));

    // Read build outputs (`prep.train`, `prep.test`, `model.model`) and evaluate the trained
    // model directly on the features computed during `build`.
    let store_root = wd.path().join(".mallops/own-code");
    let latest = read_json(&store_root.join("meta/runs/latest.json"));
    let id = |node: &str, port: &str| -> ArtifactId {
        latest["outputs"][node][port]
            .as_str()
            .unwrap()
            .parse()
            .unwrap()
    };
    let train_id = id("prep", "train");
    let test_id = id("prep", "test");
    let model_id = id("model", "model");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let expected: Vec<f64> = rt.block_on(async {
        let store = LocalStore::new(&store_root).unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let train_dir = tmp.path().join("train");
        let test_dir = tmp.path().join("test");
        let model_dir = tmp.path().join("model");
        store.fetch(&train_id, &train_dir).await.unwrap();
        store.fetch(&test_id, &test_dir).await.unwrap();
        store.fetch(&model_id, &model_dir).await.unwrap();

        let py = Command::new(PYTHON)
            .args([
                "-c",
                "import json, sys, pyarrow.parquet as pq; \
                 rows = []; \
                 [rows.extend(pq.read_table(p).to_pylist()) for p in sys.argv[1:]]; \
                 print(json.dumps(rows))",
            ])
            .arg(train_dir.join("data.parquet"))
            .arg(test_dir.join("data.parquet"))
            .output()
            .unwrap();
        assert!(py.status.success(), "{}", stderr(&py));
        let build_rows: Vec<Value> = serde_json::from_slice(&py.stdout).unwrap();
        let inputs: Vec<PredictInput> = build_rows
            .into_iter()
            .map(|mut v| {
                v.as_object_mut().unwrap().remove("wear");
                PredictInput::Json(v)
            })
            .collect();

        let model_art = store.get(&model_id).await.unwrap().unwrap();
        let loaded = SmartcorePredictor::new()
            .load(&model_art, &model_dir)
            .await
            .unwrap();
        loaded
            .predict_batch(inputs)
            .await
            .unwrap()
            .into_iter()
            .map(|o| match o {
                PredictInput::Json(v) => v["prediction"].as_f64().unwrap(),
                _ => panic!("expected JSON prediction"),
            })
            .collect()
    });

    // Parse raw readings from `data/readings.csv` (without `wear`) in the same order as `build`.
    let csv = fs::read_to_string(wd.path().join("data/readings.csv")).unwrap();
    let mut raw_rows: Vec<(i64, String, Value)> = csv
        .lines()
        .skip(1)
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            let cols: Vec<&str> = line.split(',').collect();
            let machine = cols[0].to_owned();
            let kind = cols[1];
            let hour: i64 = cols[2].parse().unwrap();
            let temp: f64 = cols[3].parse().unwrap();
            (
                hour,
                machine.clone(),
                json!({ "machine": machine, "kind": kind, "hour": hour, "temp": temp }),
            )
        })
        .collect();
    raw_rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let body = serde_json::to_string(
        &raw_rows
            .into_iter()
            .map(|(_, _, row)| row)
            .collect::<Vec<_>>(),
    )
    .unwrap();

    // Serve `examples/own-code` live and send the raw rows to `/predict`.
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/src");
    let mut cmd = Command::new(BIN);
    cmd.current_dir(wd.path())
        .args(["serve", "--trust-unsafe-flavors", "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if need_pythonpath {
        cmd.arg("--trust-package-io").env("PYTHONPATH", &sdk);
    }
    let mut child = Kill(cmd.spawn().unwrap());
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let addr = line
        .trim()
        .split_once(" on http://")
        .unwrap_or_else(|| panic!("stdout: {line:?}"))
        .1
        .to_owned();

    let res = http(
        &addr,
        &format!(
            "POST /predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    let (head, resp_body) = res.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{res}");
    let answers: Vec<Value> = serde_json::from_str(resp_body).unwrap();
    assert_eq!(answers.len(), 120);

    let not_ready = answers.iter().filter(|v| v.is_null()).count();
    assert_eq!(not_ready, 8, "first 2 hours for 4 machines must be null");
    let live: Vec<f64> = answers
        .into_iter()
        .filter(|v| !v.is_null())
        .map(|v| v["prediction"].as_f64().unwrap())
        .collect();
    assert_eq!(live.len(), expected.len());
    for (i, (got, want)) in live.iter().zip(&expected).enumerate() {
        assert!(
            (got - want).abs() < 1e-9,
            "row {i}: live prediction {got} != build prediction {want}"
        );
    }
}
