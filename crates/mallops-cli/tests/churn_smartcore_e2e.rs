//! `examples/churn/mallops.smartcore.yaml` end to end (issue #18): validate, run, cached rerun,
//! serve over raw HTTP, and the skipped quality gate. Cross-platform: no Unix signals.

#[allow(dead_code)] // `main` is only used when run as an example
#[path = "../examples/churn_data.rs"]
mod churn_data;
#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::fs;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::{WorkDir, read_json, run_cli, stderr, stdout};

const YAML: &str = "mallops.smartcore.yaml";
const NODES: [&str; 8] = [
    "eval", "features", "holdout", "model", "package", "raw", "score", "validate",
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
    assert_eq!(finished, NODES.map(|n| (n, true)));

    // No `--trust-unsafe-flavors`: smartcore models are not code-executing.
    let mut child = Command::new(common::BIN)
        .current_dir(wd.path())
        .args(["serve", "-f", YAML, "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(fs::File::create(wd.path().join("serve.err")).unwrap())
        .spawn()
        .unwrap();
    let stdout_pipe = child.stdout.take().unwrap();
    let _guard = Kill(child);
    let mut line = String::new();
    BufReader::new(stdout_pipe).read_line(&mut line).unwrap();
    let addr = line
        .trim()
        .strip_prefix("serving ")
        .and_then(|r| r.split_once(" on http://"))
        .unwrap_or_else(|| {
            let err = fs::read_to_string(wd.path().join("serve.err")).unwrap_or_default();
            panic!("stdout: {line:?}, stderr: {err}")
        })
        .1;
    let health = http(addr, "GET /health", "");
    assert!(health.starts_with("HTTP/1.1 200"), "GET /health is not 200");

    let body = r#"{"tenure_months":3,"monthly_charges":89.5,"support_calls":4,"contract":"month"}"#;
    let resp = http(addr, "POST /predict", body);
    assert!(resp.starts_with("HTTP/1.1 200"), "POST /predict is not 200");
    let json: serde_json::Value =
        serde_json::from_str(resp.split_once("\r\n\r\n").unwrap().1).unwrap();
    let p = json["prediction"].as_i64();
    assert!(matches!(p, Some(0 | 1)), "prediction: {json}");
    let prob = json["probability"].as_f64().unwrap();
    assert!((0.0..=1.0).contains(&prob), "probability: {json}");
}

/// Kills and reaps the server on drop, so a failing assert never leaks the child.
struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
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
    assert!(yaml.contains("min: 0.65"));
    wd.write(YAML, &yaml.replace("min: 0.65", "min: 1.01"));

    let out = run_cli(wd.path(), &["run", "-f", YAML]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let so = stdout(&out);
    for needle in ["eval skipped", "score skipped"] {
        assert!(so.contains(needle), "missing {needle:?} in: {so}");
    }
    assert!(
        so.lines()
            .any(|l| l.starts_with("package skipped") && l.ends_with("metrics gate failed")),
        "package not skipped by the gate in: {so}"
    );
    assert!(
        !latest_path(&wd).exists(),
        "skipped run updated latest.json"
    );
}

#[test]
fn committed_churn_csvs_match_generator() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/churn/data");
    let (train, hold) = churn_data::generate();
    for (name, want) in [("customers.csv", train), ("holdout.csv", hold)] {
        // normalize CRLF: Windows checkouts with autocrlf
        let got = fs::read_to_string(dir.join(name))
            .unwrap()
            .replace("\r\n", "\n");
        assert!(
            got == want,
            "{name} differs from the generator; regenerate it"
        );
    }
}
