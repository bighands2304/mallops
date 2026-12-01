//! `examples/churn/mallops.smartcore.yaml` end to end (issue #18): validate, run, cached rerun,
//! serve over raw HTTP, and the skipped quality gate. Cross-platform: no Unix signals.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::fs;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use common::{WorkDir, read_json, run_cli, stderr, stdout};

const YAML: &str = "mallops.smartcore.yaml";
const NODES: [&str; 8] = [
    "raw", "holdout", "validate", "features", "model", "eval", "package", "score",
];

/// Copies only the pipeline and its two CSV files (never a local `.mallops/`) into a tempdir.
fn example() -> WorkDir {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/churn");
    let wd = WorkDir::new();
    for rel in [YAML, "data/customers.csv", "data/holdout.csv"] {
        wd.write(rel, &fs::read_to_string(src.join(rel)).unwrap());
    }
    wd
}

fn latest_path(wd: &WorkDir) -> std::path::PathBuf {
    wd.path().join(".mallops/smartcore/meta/runs/latest.json")
}

#[test]
fn churn_smartcore_validate_run_cache_serve() {
    let wd = example();
    let out = run_cli(wd.path(), &["validate", "-f", YAML]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));

    let first = run_cli(wd.path(), &["run", "-f", YAML]);
    assert_eq!(first.status.code(), Some(0), "{}", stderr(&first));
    assert!(
        stdout(&first).contains("8 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled"),
        "{}",
        stdout(&first)
    );

    let second = run_cli(wd.path(), &["run", "-f", YAML]);
    assert_eq!(second.status.code(), Some(0), "{}", stderr(&second));
    assert!(
        stdout(&second).contains("0 executed, 8 cached"),
        "{}",
        stdout(&second)
    );
    let latest = read_json(&latest_path(&wd));
    let run = latest["run"].as_str().unwrap();
    assert!(
        stdout(&second).contains(run),
        "latest.json is not the second run"
    );
    let lineage = read_json(
        &wd.path()
            .join(format!(".mallops/smartcore/meta/runs/{run}/lineage.json")),
    );
    let mut finished: Vec<(&str, bool)> = lineage["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "block_finished")
        .map(|e| (e["node"].as_str().unwrap(), e["cached"] == true))
        .collect();
    finished.sort_unstable();
    let mut expected: Vec<(&str, bool)> = NODES.iter().map(|n| (*n, true)).collect();
    expected.sort_unstable();
    assert_eq!(finished, expected);

    // No `--trust-unsafe-flavors`: smartcore models are not code-executing.
    let mut child = Command::new(common::BIN)
        .current_dir(wd.path())
        .args(["serve", "-f", YAML, "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let result = std::panic::catch_unwind(|| {
        let addr = line
            .trim()
            .strip_prefix("serving ")
            .and_then(|r| r.split_once(" on http://"))
            .unwrap_or_else(|| panic!("stdout: {line:?}"))
            .1;
        let health = http(addr, "GET /health", "");
        assert!(health.starts_with("HTTP/1.1 200"), "GET /health is not 200");

        let body =
            r#"{"tenure_months":3,"monthly_charges":89.5,"support_calls":4,"contract":"month"}"#;
        let resp = http(addr, "POST /predict", body);
        assert!(resp.starts_with("HTTP/1.1 200"), "POST /predict is not 200");
        let json: serde_json::Value =
            serde_json::from_str(resp.split_once("\r\n\r\n").unwrap().1).unwrap();
        let p = json["prediction"].as_i64();
        assert!(matches!(p, Some(0 | 1)), "prediction: {json}");
        let prob = json["probability"].as_f64().unwrap();
        assert!((0.0..=1.0).contains(&prob), "probability: {json}");
    });
    child.kill().unwrap();
    child.wait().unwrap();
    if let Err(e) = result {
        std::panic::resume_unwind(e);
    }
}

/// Raw HTTP/1.1 request; the response is read to EOF (`Connection: close`).
fn http(addr: &str, request_line: &str, body: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let req = format!(
        "{request_line} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

#[test]
fn churn_smartcore_gate_skip_skips_package_and_score() {
    let wd = example();
    let yaml = fs::read_to_string(wd.path().join(YAML)).unwrap();
    assert!(yaml.contains("min: 0.6"));
    wd.write(YAML, &yaml.replace("min: 0.6", "min: 1.01"));

    let out = run_cli(wd.path(), &["run", "-f", YAML]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let so = stdout(&out);
    for needle in [
        "eval skipped",
        "package skipped",
        "metrics gate failed",
        "score skipped",
    ] {
        assert!(so.contains(needle), "missing {needle:?} in: {so}");
    }
    assert!(
        !latest_path(&wd).exists(),
        "skipped run updated latest.json"
    );
}
