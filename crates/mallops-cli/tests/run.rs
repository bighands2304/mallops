//! Integration tests for `mallops run` and `mallops store verify` (task 10.2).

mod common;

use std::fs;
use std::io::Read as _;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::{Kill, WorkDir, make_tree_writable, run_cli, stderr, stdout};
use serde_json::Value;

/// Two-node DAG where `z` runs before `a` (topological order != alphabetical order).
const TWO_NODE_PIPELINE: &str = r#"version: 1
name: two-node
blocks:
  z:
    use: core/noop
  a:
    use: core/noop
    in:
      in: z.out
"#;

#[test]
fn run_init_validate_run_and_cached_rerun() {
    let wd = WorkDir::new();

    let init = run_cli(wd.path(), &["init"]);
    assert_eq!(init.status.code(), Some(0), "stderr: {}", stderr(&init));

    let validate = run_cli(wd.path(), &["validate"]);
    assert_eq!(
        validate.status.code(),
        Some(0),
        "stderr: {}",
        stderr(&validate)
    );

    let first = run_cli(wd.path(), &["run"]);
    assert_eq!(first.status.code(), Some(0), "stderr: {}", stderr(&first));
    assert!(
        stdout(&first).contains(": 2 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled"),
        "stdout:\n{}",
        stdout(&first)
    );

    let second = run_cli(wd.path(), &["run"]);
    assert_eq!(second.status.code(), Some(0), "stderr: {}", stderr(&second));
    assert!(
        stdout(&second).contains(": 0 executed, 2 cached, 0 failed, 0 skipped, 0 cancelled"),
        "stdout:\n{}",
        stdout(&second)
    );
}

#[test]
fn run_executes_and_second_run_uses_cache() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);

    let first = run_cli(wd.path(), &["run"]);
    assert!(
        first.status.success(),
        "first run failed: {}",
        stderr(&first)
    );
    let out1 = stdout(&first);
    let lines1: Vec<&str> = out1.lines().collect();
    assert_eq!(lines1.len(), 3, "stdout:\n{out1}");
    // Topological order: `z` precedes `a`.
    assert!(lines1[0].starts_with("z succeeded "), "stdout:\n{out1}");
    assert!(!lines1[0].contains("(cached)"), "stdout:\n{out1}");
    assert!(lines1[1].starts_with("a succeeded "), "stdout:\n{out1}");
    assert!(!lines1[1].contains("(cached)"), "stdout:\n{out1}");
    assert!(
        lines1[2].starts_with("run ")
            && lines1[2].ends_with(": 2 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled"),
        "stdout:\n{out1}"
    );

    let second = run_cli(wd.path(), &["run"]);
    assert!(
        second.status.success(),
        "second run failed: {}",
        stderr(&second)
    );
    let out2 = stdout(&second);
    let lines2: Vec<&str> = out2.lines().collect();
    assert_eq!(lines2.len(), 3, "stdout:\n{out2}");
    assert!(
        lines2[0].starts_with("z succeeded (cached) "),
        "stdout:\n{out2}"
    );
    assert!(
        lines2[1].starts_with("a succeeded (cached) "),
        "stdout:\n{out2}"
    );
    assert!(
        lines2[2].starts_with("run ")
            && lines2[2].ends_with(": 0 executed, 2 cached, 0 failed, 0 skipped, 0 cancelled"),
        "stdout:\n{out2}"
    );
}

#[test]
fn run_no_cache_and_jobs_one() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);

    let first = run_cli(wd.path(), &["run", "--jobs", "1"]);
    assert!(first.status.success(), "stderr: {}", stderr(&first));

    let second = run_cli(wd.path(), &["run", "--no-cache", "--jobs", "1"]);
    assert!(second.status.success(), "stderr: {}", stderr(&second));
    let out = stdout(&second);
    assert!(!out.contains("(cached)"), "stdout:\n{out}");
    assert!(
        out.contains(": 2 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled"),
        "stdout:\n{out}"
    );
}

#[test]
fn run_records_latest() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);

    let ok_run = run_cli(wd.path(), &["run"]);
    assert!(ok_run.status.success(), "stderr: {}", stderr(&ok_run));

    let latest_path = wd.path().join(".mallops/meta/runs/latest.json");
    let before_bytes = fs::read(&latest_path).expect("runs/latest.json must exist");
    let latest: Value = serde_json::from_slice(&before_bytes).unwrap();
    assert_eq!(latest["v"], 1);
    assert_eq!(latest["pipeline"], "two-node");
    let run_id = latest["run"].as_str().expect("run id string");
    assert!(!run_id.is_empty());
    assert!(
        stdout(&ok_run).contains(&format!("run {run_id}:")),
        "stdout: {}",
        stdout(&ok_run)
    );

    let outputs = latest["outputs"].as_object().expect("outputs object");
    assert_eq!(outputs.len(), 2);
    for node in ["a", "z"] {
        let id = outputs[node]["out"]
            .as_str()
            .expect("artifact id for out port");
        let verify = run_cli(wd.path(), &["store", "verify", id]);
        assert!(
            verify.status.success(),
            "verify {node}.out ({id}) failed: {}",
            stderr(&verify)
        );
        assert_eq!(stdout(&verify).trim(), format!("ok: {id}"));
    }

    // A run with a skipped node exits 0 but must leave runs/latest.json unchanged.
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: two-node
blocks:
  z:
    use: core/noop
    with:
      skip: "gate closed"
  a:
    use: core/noop
    in:
      in: z.out
"#,
    );
    let skipped = run_cli(wd.path(), &["run"]);
    assert_eq!(
        skipped.status.code(),
        Some(0),
        "stderr: {}",
        stderr(&skipped)
    );
    let skip_out = stdout(&skipped);
    assert!(
        skip_out.contains("z skipped ") && skip_out.contains("gate closed"),
        "stdout:\n{skip_out}"
    );
    assert!(
        skip_out.contains(": 0 executed, 1 cached, 0 failed, 1 skipped, 0 cancelled"),
        "stdout:\n{skip_out}"
    );
    assert!(
        skip_out.contains("latest.json not updated: 1 skipped"),
        "stdout:\n{skip_out}"
    );
    assert_eq!(
        before_bytes,
        fs::read(&latest_path).unwrap(),
        "skipped run must leave runs/latest.json unchanged"
    );

    // A run with a failing node and a downstream cancelled node exits 1 and leaves latest.json unchanged.
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: two-node
blocks:
  z:
    use: core/noop
    with:
      fail: "boom"
  a:
    use: core/noop
    in:
      in: z.out
"#,
    );
    let failed = run_cli(wd.path(), &["run"]);
    assert_eq!(failed.status.code(), Some(1), "stderr: {}", stderr(&failed));
    let fail_out = stdout(&failed);
    assert!(fail_out.contains("z failed "), "stdout:\n{fail_out}");
    assert!(fail_out.contains("boom"), "stdout:\n{fail_out}");
    assert!(fail_out.contains("a cancelled "), "stdout:\n{fail_out}");
    assert!(
        fail_out.contains(": 0 executed, 0 cached, 1 failed, 0 skipped, 1 cancelled"),
        "stdout:\n{fail_out}"
    );
    assert!(
        stderr(&failed).contains("run failed"),
        "{}",
        stderr(&failed)
    );

    let after_bytes = fs::read(&latest_path).expect("runs/latest.json must remain");
    assert_eq!(
        before_bytes, after_bytes,
        "failed run must leave runs/latest.json unchanged"
    );
}

#[test]
fn run_store_verify_ok_and_detects_tampering() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);

    // Before any run, `store verify` on a missing local store fails without creating `.mallops`.
    let missing_id = "0".repeat(64);
    let no_store = run_cli(wd.path(), &["store", "verify", &missing_id]);
    assert_eq!(no_store.status.code(), Some(1));
    assert!(
        stderr(&no_store).contains("store not found:"),
        "stderr: {}",
        stderr(&no_store)
    );
    assert!(
        !wd.path().join(".mallops").exists(),
        "store verify must not create a missing local store directory"
    );

    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));

    let latest: Value = serde_json::from_slice(
        &fs::read(wd.path().join(".mallops/meta/runs/latest.json")).unwrap(),
    )
    .unwrap();
    let id = latest["outputs"]["z"]["out"].as_str().unwrap();

    // Intact artifact verifies cleanly.
    let ok = run_cli(wd.path(), &["store", "verify", id]);
    assert!(ok.status.success(), "stderr: {}", stderr(&ok));
    assert_eq!(stdout(&ok).trim(), format!("ok: {id}"));

    // Invalid ArtifactId exits 1.
    let invalid = run_cli(wd.path(), &["store", "verify", "not-a-valid-id"]);
    assert_eq!(invalid.status.code(), Some(1));

    // Missing ArtifactId in an existing store exits 1.
    let missing = run_cli(wd.path(), &["store", "verify", &missing_id]);
    assert_eq!(missing.status.code(), Some(1));

    // Tamper with payload/data on disk (stored read-only 0444 on Unix).
    let payload_file = wd
        .path()
        .join(".mallops/artifacts")
        .join(id)
        .join("payload/data");
    make_tree_writable(&payload_file);
    fs::write(&payload_file, b"tampered").unwrap();

    let tampered = run_cli(wd.path(), &["store", "verify", id]);
    assert!(
        !tampered.status.success(),
        "verify must fail after tampering; stdout: {}",
        stdout(&tampered)
    );
}

/// Unix only: on Windows `Command::new("git")` resolves only `git.exe`, not a script shim.
#[cfg(unix)]
#[test]
fn run_spawns_git() {
    let wd = WorkDir::new();
    let fake_bin = wd.path().join("fake-bin");
    fs::create_dir_all(&fake_bin).unwrap();
    let marker = wd.path().join("git-ran.marker");
    let fake_commit = "0123456789abcdef0123456789abcdef01234567";

    {
        use std::os::unix::fs::PermissionsExt;
        let script = fake_bin.join("git");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\necho ran > \"{}\"\necho {fake_commit}\n",
                marker.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    // Place mallops.yaml in a nested directory to also verify relative store.path resolution.
    let yaml = wd.write("proj/mallops.yaml", TWO_NODE_PIPELINE);
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .env("PATH", &fake_bin)
        .args(["-f", yaml.to_str().unwrap(), "run"])
        .output()
        .expect("failed to execute mallops binary");
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert!(marker.exists(), "expected fake git marker to be created");

    let latest_path = wd.path().join("proj/.mallops/meta/runs/latest.json");
    let latest: Value = serde_json::from_slice(&fs::read(&latest_path).unwrap()).unwrap();
    let run_id = latest["run"].as_str().unwrap();

    let lineage_path = wd
        .path()
        .join(format!("proj/.mallops/meta/runs/{run_id}/lineage.json"));
    let lineage: Value = serde_json::from_slice(&fs::read(&lineage_path).unwrap()).unwrap();
    let events = lineage["events"].as_array().unwrap();
    let started = events
        .iter()
        .find(|e| e["event"] == "run_started")
        .expect("run_started event");
    assert_eq!(started["git_commit"], fake_commit);
}

#[test]
fn run_lineage_off_writes_no_lineage_file() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: no-lineage
lineage: off
blocks:
  only:
    use: core/noop
"#,
    );

    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));

    let latest_path = wd.path().join(".mallops/meta/runs/latest.json");
    let latest: Value = serde_json::from_slice(&fs::read(&latest_path).unwrap()).unwrap();
    let run_id = latest["run"].as_str().unwrap();
    let lineage_path = wd
        .path()
        .join(format!(".mallops/meta/runs/{run_id}/lineage.json"));
    assert!(
        !lineage_path.exists(),
        "lineage: off must not write lineage.json"
    );
}

#[test]
fn run_memory_store_succeeds_without_creating_disk_store() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: mem-only
store:
  kind: memory
blocks:
  only:
    use: core/noop
"#,
    );

    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert!(
        stdout(&out).contains(": 1 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled"),
        "stdout: {}",
        stdout(&out)
    );
    assert!(!wd.path().join(".mallops").exists());
}

#[test]
fn run_rejects_unknown_store_and_lineage_backends() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: bad-store
store:
  kind: s3
blocks:
  only:
    use: core/noop
"#,
    );

    let run_out = run_cli(wd.path(), &["run"]);
    assert_eq!(run_out.status.code(), Some(1));
    assert!(stderr(&run_out).contains("s3"), "{}", stderr(&run_out));

    let fake_id = "0".repeat(64);
    let verify_out = run_cli(wd.path(), &["store", "verify", &fake_id]);
    assert_eq!(verify_out.status.code(), Some(1));
    assert!(
        stderr(&verify_out).contains("s3"),
        "{}",
        stderr(&verify_out)
    );

    wd.write(
        "mallops.yaml",
        r#"version: 1
name: bad-lineage
lineage:
  - sink: kafka
blocks:
  only:
    use: core/noop
"#,
    );
    let lineage_out = run_cli(wd.path(), &["run"]);
    assert_eq!(lineage_out.status.code(), Some(1));
    assert!(
        stderr(&lineage_out).contains("openlineage"),
        "{}",
        stderr(&lineage_out)
    );
}

#[cfg(feature = "store-remote")]
#[test]
fn run_object_store_url_with_credentials_is_rejected_without_echo() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &TWO_NODE_PIPELINE.replace(
            "blocks:",
            "store: { kind: object, path: \"${env:STORE_URL}\" }\nblocks:",
        ),
    );
    let out = std::process::Command::new(common::BIN)
        .current_dir(wd.path())
        .env("STORE_URL", "s3://AKIDEXAMPLE:topsecret@bucket/p")
        .arg("run")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let all = format!("{}{}", stdout(&out), stderr(&out));
    assert!(all.contains("credentials"), "{all}");
    assert!(
        !all.contains("topsecret") && !all.contains("AKIDEXAMPLE"),
        "{all}"
    );
    assert!(!wd.path().join(".mallops").exists());
}

fn sqlite_pipeline(extra_store: &str, with: &str) -> String {
    format!(
        "version: 1\nname: sq\n{extra_store}lineage:\n  - sink: sqlite\n{with}blocks:\n  only:\n    use: core/noop\n"
    )
}

#[test]
fn run_sqlite_sink_writes_default_database_in_store() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &sqlite_pipeline("", ""));

    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let text = stdout(&out);
    let run_id = text
        .lines()
        .find_map(|l| l.strip_prefix("run ")?.split(':').next())
        .expect("run summary line")
        .to_owned();
    let db = fs::read(wd.path().join(".mallops/lineage.db")).unwrap_or_default();
    let wal = fs::read(wd.path().join(".mallops/lineage.db-wal")).unwrap_or_default();
    let has = |b: &[u8]| b.windows(run_id.len()).any(|w| w == run_id.as_bytes());
    assert!(
        has(&db) || has(&wal),
        "run id {run_id} not found in lineage.db"
    );
    // the json sink is not implied by `sqlite`
    assert!(
        !wd.path()
            .join(format!(".mallops/meta/runs/{run_id}/lineage.json"))
            .exists()
    );
}

#[test]
fn run_sqlite_sink_custom_path_and_open_failure() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &sqlite_pipeline("", "    with: { path: lin.db }\n"),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert!(wd.path().join("lin.db").exists());

    wd.write(
        "mallops.yaml",
        &sqlite_pipeline("", "    with: { path: missing/lin.db }\n"),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("lineage sink sqlite: missing/lin.db"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn validate_rejects_bad_sqlite_sink_config() {
    let wd = WorkDir::new();
    let cases = [
        ("store:\n  kind: memory\n", "", "needs `with.path`"),
        ("", "    with: { file: x }\n", "with.file"),
        ("", "    with: { path: \"\" }\n", "must not be empty"),
        ("", "    with: { path: \"  \" }\n", "must not be empty"),
        ("", "    with: 42\n", "must be a mapping"),
        #[cfg(feature = "store-remote")]
        ("store:\n  kind: object\n", "", "needs `with.path`"),
        ("", "    with: { path: \"${secret:P}\" }\n", "secret"),
    ];
    for (store, with, needle) in cases {
        wd.write("mallops.yaml", &sqlite_pipeline(store, with));
        let out = run_cli(wd.path(), &["validate"]);
        assert_eq!(out.status.code(), Some(1), "{needle}");
        assert!(stderr(&out).contains(needle), "{needle}: {}", stderr(&out));
    }
}

const OL_TOKEN: &str = "tok-SECRET-9c1e";

fn openlineage_pipeline() -> String {
    // Nothing listens on port 9: delivery fails, which must never matter.
    "version: 1\nname: ol\nlineage:\n  - sink: openlineage\n    with:\n      url: http://127.0.0.1:9/api/v1/lineage\n      api_key_secret: OL_KEY\n      timeout_secs: 1\nblocks:\n  only:\n    use: core/noop\n".to_owned()
}

fn run_with_key(wd: &WorkDir, args: &[&str], key: Option<&str>) -> std::process::Output {
    let mut cmd = std::process::Command::new(common::BIN);
    cmd.current_dir(wd.path())
        .args(args)
        .env_remove("MALLOPS_SECRET_OL_KEY");
    if let Some(key) = key {
        cmd.env("MALLOPS_SECRET_OL_KEY", key);
    }
    cmd.output().unwrap()
}

#[test]
fn run_openlineage_missing_secret_is_startup_error() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &openlineage_pipeline());
    let out = run_with_key(&wd, &["run"], None);
    assert_eq!(out.status.code(), Some(1));
    let err = stderr(&out);
    assert!(err.contains("lineage sink openlineage:"), "{err}");
    assert!(err.contains("MALLOPS_SECRET_OL_KEY"), "{err}");
    assert!(
        !stdout(&out).contains("only"),
        "a node ran: {}",
        stdout(&out)
    );
}

#[test]
fn run_openlineage_with_secret_runs_even_when_endpoint_is_down() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &openlineage_pipeline());
    let out = run_with_key(&wd, &["run"], Some(OL_TOKEN));
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let all = format!("{}{}", stdout(&out), stderr(&out));
    assert!(!all.contains(OL_TOKEN), "{all}");
}

#[test]
fn validate_openlineage_does_not_need_the_secret() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &openlineage_pipeline());
    let out = run_with_key(&wd, &["validate"], None);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
}

fn mlflow_pipeline() -> String {
    // Nothing listens on port 9: delivery fails, which must never matter.
    "version: 1\nname: ml\nlineage:\n  - sink: mlflow\n    with:\n      tracking_uri: http://127.0.0.1:9\n      token_secret: OL_KEY\n      timeout_secs: 1\nblocks:\n  only:\n    use: core/noop\n".to_owned()
}

#[test]
fn run_mlflow_missing_secret_is_startup_error() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &mlflow_pipeline());
    let out = run_with_key(&wd, &["run"], None);
    assert_eq!(out.status.code(), Some(1));
    let err = stderr(&out);
    assert!(err.contains("lineage sink mlflow:"), "{err}");
    assert!(err.contains("MALLOPS_SECRET_OL_KEY"), "{err}");
    assert!(
        !stdout(&out).contains("only"),
        "a node ran: {}",
        stdout(&out)
    );
}

#[test]
fn run_mlflow_with_secret_runs_even_when_server_is_down() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &mlflow_pipeline());
    let out = run_with_key(&wd, &["run"], Some(OL_TOKEN));
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let all = format!("{}{}", stdout(&out), stderr(&out));
    assert!(!all.contains(OL_TOKEN), "{all}");
}

#[test]
fn validate_mlflow_does_not_need_the_secret() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &mlflow_pipeline());
    let out = run_with_key(&wd, &["validate"], None);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
}

fn metric<'a>(text: &'a str, series: &str) -> Option<&'a str> {
    text.lines()
        .find_map(|l| l.strip_prefix(series).and_then(|r| r.strip_prefix(' ')))
}

fn no_temp_files(dir: &std::path::Path) {
    let names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(names.iter().all(|n| !n.ends_with(".tmp")), "{names:?}");
}

#[test]
fn run_metrics_file_on_success_and_cached_rerun() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);
    let out_dir = WorkDir::new();
    let path = out_dir.path().join("m.prom");
    let arg = path.to_str().unwrap();

    let first = run_cli(wd.path(), &["run", "--metrics-file", arg]);
    assert!(first.status.success(), "stderr: {}", stderr(&first));
    let text = fs::read_to_string(&path).unwrap();
    assert_eq!(
        metric(&text, r#"mallops_run_success{pipeline="two-node"}"#),
        Some("1")
    );
    for node in ["z", "a"] {
        let d =
            format!(r#"mallops_run_node_duration_seconds{{pipeline="two-node",node="{node}"}}"#);
        assert!(metric(&text, &d).is_some(), "{text}");
        let c = format!(r#"mallops_run_node_cached{{pipeline="two-node",node="{node}"}}"#);
        assert_eq!(metric(&text, &c), Some("0"), "{text}");
    }
    assert_eq!(
        metric(
            &text,
            r#"mallops_run_nodes{pipeline="two-node",status="succeeded"}"#
        ),
        Some("2")
    );
    no_temp_files(out_dir.path());

    // Atomic write: a hard link to the old file keeps the old content.
    let old = out_dir.path().join("old.txt");
    fs::hard_link(&path, &old).unwrap();
    let first_text = text;

    let second = run_cli(wd.path(), &["run", "--metrics-file", arg]);
    assert!(second.status.success(), "stderr: {}", stderr(&second));
    let text = fs::read_to_string(&path).unwrap();
    for node in ["z", "a"] {
        let c = format!(r#"mallops_run_node_cached{{pipeline="two-node",node="{node}"}}"#);
        assert_eq!(metric(&text, &c), Some("1"), "{text}");
    }
    assert_eq!(
        metric(
            &text,
            r#"mallops_run_nodes{pipeline="two-node",status="cached"}"#
        ),
        Some("2")
    );
    assert_eq!(fs::read_to_string(&old).unwrap(), first_text);
    no_temp_files(out_dir.path());
}

#[test]
fn run_metrics_file_is_written_when_the_run_fails() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        r#"version: 1
name: two-node
blocks:
  z:
    use: core/noop
    with:
      fail: "boom"
  a:
    use: core/noop
    in:
      in: z.out
"#,
    );
    // A relative path resolves against the invoking directory, not the pipeline's.
    let elsewhere = WorkDir::new();
    let yaml = wd.path().join("mallops.yaml");
    let failed = run_cli(
        elsewhere.path(),
        &[
            "-f",
            yaml.to_str().unwrap(),
            "run",
            "--metrics-file",
            "m.prom",
        ],
    );
    assert_eq!(failed.status.code(), Some(1), "stderr: {}", stderr(&failed));
    assert!(!wd.path().join("m.prom").exists());
    let text = fs::read_to_string(elsewhere.path().join("m.prom")).unwrap();
    assert_eq!(
        metric(&text, r#"mallops_run_success{pipeline="two-node"}"#),
        Some("0")
    );
    assert_eq!(
        metric(
            &text,
            r#"mallops_run_nodes{pipeline="two-node",status="failed"}"#
        ),
        Some("1")
    );
    for (st, n) in [("cancelled", "1"), ("skipped", "0"), ("succeeded", "0")] {
        let series = format!(r#"mallops_run_nodes{{pipeline="two-node",status="{st}"}}"#);
        assert_eq!(metric(&text, &series), Some(n), "{text}");
    }
    assert!(!text.contains("boom"), "{text}");
    no_temp_files(elsewhere.path());
}

#[test]
fn run_metrics_write_error_is_a_warning() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);
    let out = run_cli(wd.path(), &["run", "--metrics-file", "no-such-dir/m.prom"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert!(stderr(&out).contains("warning: cannot write metrics file"));
}

/// Runs `TWO_NODE_PIPELINE` once and returns its lock file, locked by the test.
fn hold_lock(wd: &WorkDir) -> fs::File {
    wd.write("mallops.yaml", TWO_NODE_PIPELINE);
    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let path = fs::read_dir(wd.path().join(".mallops"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "lock"))
        .expect("lock file");
    let file = fs::File::options().append(true).open(path).unwrap();
    file.try_lock().unwrap();
    file
}

fn spawn_waiting(wd: &WorkDir, args: &[&str]) -> Kill {
    Kill(
        Command::new(common::BIN)
            .current_dir(wd.path())
            .args(["run", "--wait-lock"])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    )
}

/// Waits a few seconds at most for `child` to end and returns its status, stdout and stderr.
fn finish(mut child: Kill) -> (Option<i32>, String, String) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "run did not end");
        thread::sleep(Duration::from_millis(50));
    }
    let (mut out, mut err) = (String::new(), String::new());
    let pipe = child.stdout.take().unwrap();
    { pipe }.read_to_string(&mut out).unwrap();
    let pipe = child.stderr.take().unwrap();
    { pipe }.read_to_string(&mut err).unwrap();
    (child.wait().unwrap().code(), out, err)
}

#[test]
fn run_refuses_a_locked_pipeline_but_not_another_one() {
    let wd = WorkDir::new();
    let _held = hold_lock(&wd);

    let same = run_cli(wd.path(), &["run"]);
    assert_eq!(same.status.code(), Some(1));
    assert!(
        stderr(&same).contains("another run of pipeline `two-node` is active"),
        "stderr: {}",
        stderr(&same)
    );
    assert!(stdout(&same).is_empty(), "stdout: {}", stdout(&same));

    wd.write(
        "other.yaml",
        &TWO_NODE_PIPELINE.replace("two-node", "team/other"),
    );
    let other = run_cli(wd.path(), &["-f", "other.yaml", "run"]);
    assert!(other.status.success(), "stderr: {}", stderr(&other));
}

#[test]
fn run_wait_lock_runs_once_the_lock_is_released() {
    let wd = WorkDir::new();
    let held = hold_lock(&wd);
    let mut child = spawn_waiting(&wd, &[]);
    thread::sleep(Duration::from_millis(1500));
    assert!(child.try_wait().unwrap().is_none(), "run did not wait");
    drop(held);
    let (code, out, err) = finish(child);
    assert_eq!(code, Some(0), "stderr: {err}");
    assert!(out.contains("2 cached"), "stdout: {out}");
}

#[test]
fn run_wait_lock_is_ended_by_a_cancel() {
    let wd = WorkDir::new();
    let _held = hold_lock(&wd);
    let mut child = spawn_waiting(&wd, &["--cancel-on-stdin-close"]);
    drop(child.stdin.take());
    let (code, out, err) = finish(child);
    assert_eq!(code, Some(1), "stderr: {err}");
    assert!(err.contains("cancelled while waiting"), "stderr: {err}");
    assert!(out.is_empty(), "stdout: {out}");
}
