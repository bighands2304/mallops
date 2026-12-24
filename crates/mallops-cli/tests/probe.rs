//! Hidden `mallops __probe-sources` (issue #252): fingerprints of the source nodes.

mod common;

use std::process::Command;

use common::{BIN, WorkDir, stderr, stdout};
use serde_json::Value;

const YAML: &str = r#"version: 1
name: probe
store:
  kind: local
  path: ./.mallops
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data.csv
  nocache:
    use: std/ingest.csv
    cache: false
    with:
      path: data.csv
  unwatched:
    use: std/external
    with:
      command: ["true"]
      inputs: {}
      outputs: { out: blob }
  missing:
    use: std/ingest.csv
    with:
      path: nope.csv
  next:
    use: core/noop
    in: { in: unwatched.out }
"#;

/// Probes `file` from `cwd`, with the temp dir (probe workdirs) set to `tmp`.
fn probe(cwd: &std::path::Path, file: &str, tmp: &std::path::Path) -> std::process::Output {
    Command::new(BIN)
        .current_dir(cwd)
        .env("TMPDIR", tmp)
        .env("TEMP", tmp)
        .args(["-f", file, "__probe-sources"])
        .output()
        .unwrap()
}

#[test]
fn probe_reports_fingerprints_from_another_cwd_and_leaves_no_workdir() {
    let proj = WorkDir::new();
    let elsewhere = WorkDir::new();
    let tmp = WorkDir::new();
    proj.write("sub/data.csv", "a,b\n1,2\n");
    let yaml = proj.write("sub/mallops.yaml", YAML);

    let run = |cwd: &std::path::Path, file: &str| {
        let out = probe(cwd, file, tmp.path());
        assert!(out.status.success(), "{}", stderr(&out));
        let v: Value = serde_json::from_str(stdout(&out).trim()).unwrap();
        v["sources"].clone()
    };
    // Relative `-f sub/mallops.yaml` from a different cwd resolves relative `path: data.csv`.
    let first = run(proj.path(), "sub/mallops.yaml");
    assert_eq!(first["raw"]["error"], Value::Null);
    let fp = first["raw"]["fingerprint"].as_str().unwrap().to_string();
    assert_eq!(fp.len(), 64);
    assert_eq!(first["raw"]["key"].as_str().unwrap().len(), 64);
    // Only nodes without inputs.
    assert!(first.get("next").is_none());

    // Unchanged from yet another cwd: same fingerprint; changed CSV: another one, same key.
    assert_eq!(
        run(elsewhere.path(), yaml.to_str().unwrap())["raw"]["fingerprint"],
        fp.as_str()
    );
    proj.write("sub/data.csv", "a,b\n1,3\n");
    let third = run(proj.path(), "sub/mallops.yaml");
    assert_ne!(third["raw"]["fingerprint"], fp.as_str());
    assert_eq!(third["raw"]["key"], first["raw"]["key"]);
    assert_ne!(first["raw"]["key"], first["missing"]["key"]);

    assert_eq!(first["nocache"]["fingerprint"], Value::Null);
    assert_eq!(first["nocache"]["error"], "cache disabled");
    assert_eq!(first["unwatched"]["fingerprint"], Value::Null);
    assert!(first["unwatched"]["error"].as_str().unwrap().len() > 5);
    assert_eq!(first["missing"]["fingerprint"], Value::Null);
    assert!(first["missing"]["error"].is_string());

    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[test]
fn probe_of_an_invalid_file_fails() {
    let proj = WorkDir::new();
    let tmp = WorkDir::new();
    let yaml = proj.write("mallops.yaml", "version: 1\nblocks: [\n");
    let out = probe(proj.path(), yaml.to_str().unwrap(), tmp.path());
    assert!(!out.status.success());
    assert!(stdout(&out).is_empty());
    let missing = probe(proj.path(), "nope.yaml", tmp.path());
    assert!(!missing.status.success());
}
