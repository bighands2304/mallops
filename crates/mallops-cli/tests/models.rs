//! `mallops models` end to end (issue #115): register two runs' packages, promote, roll back.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use common::{WorkDir, csv_shift as csv, ok, read_json, run_cli, stderr, stdout};

const PIPELINE: &str = r#"version: 1
name: models-e2e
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
serve: { package: package.package }
"#;

/// Runs the pipeline on `data` and returns `(run, dataset, package)` from `runs/latest.json`.
fn run(wd: &WorkDir, data: &str) -> (String, String, String) {
    wd.write("d.csv", data);
    ok(wd, &["run"]);
    let latest = read_json(&wd.path().join(".mallops/meta/runs/latest.json"));
    let s = |v: &serde_json::Value| v.as_str().unwrap().to_owned();
    (
        s(&latest["run"]),
        s(&latest["outputs"]["raw"]["dataset"]),
        s(&latest["outputs"]["package"]["package"]),
    )
}

#[test]
fn models_register_promote_show_and_rollback() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", PIPELINE);

    let (run1, data1, pkg1) = run(&wd, &csv(0.0));
    assert!(ok(&wd, &["models", "register", "churn"]).contains("registered version 1"));
    let (_, _, pkg2) = run(&wd, &csv(0.5));
    assert_ne!(pkg1, pkg2);
    ok(&wd, &["models", "register", "churn"]);
    assert_eq!(ok(&wd, &["models", "list"]), "churn\n");

    ok(&wd, &["models", "promote", "churn", "1", "production"]);
    ok(&wd, &["models", "promote", "churn", "2", "production"]);
    let show = ok(&wd, &["models", "show", "churn"]);
    assert!(
        show.contains(&format!("production: 2 (package {pkg2})")),
        "{show}"
    );
    assert!(
        show.contains(&format!("version 1: stage archived, run {run1}, ")),
        "{show}"
    );
    assert!(
        show.contains(&format!("  input {data1} (dataset)")),
        "{show}"
    );

    // Rollback is one command.
    ok(&wd, &["models", "promote", "churn", "1", "production"]);
    let show = ok(&wd, &["models", "show", "churn"]);
    assert!(
        show.contains(&format!("production: 1 (package {pkg1})")),
        "{show}"
    );
    assert_eq!(show.matches(" -> production").count(), 3, "{show}");

    // Explicit package not produced by the latest run: no run recorded.
    ok(&wd, &["models", "register", "other", "--package", &pkg1]);
    // `--run` wins over the latest run.
    ok(&wd, &["models", "register", "other", "--run", &run1]);
    let show = ok(&wd, &["models", "show", "other"]);
    assert!(show.contains("version 1: stage none, run -, "), "{show}");
    assert!(
        show.contains(&format!("version 2: stage none, run {run1}, ")),
        "{show}"
    );
    assert!(show.contains("production: none"), "{show}");
}

#[test]
fn models_errors() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", PIPELINE);
    std::fs::create_dir(wd.path().join(".mallops")).unwrap();
    let err = |args: &[&str]| {
        let out = run_cli(wd.path(), args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        stderr(&out)
    };
    assert!(err(&["models", "show", "nope"]).contains("model `nope` not found"));
    assert!(err(&["models", "register", "churn"]).contains("no successful run"));
    assert!(
        err(&[
            "models",
            "register",
            "churn",
            "--package",
            &"0".repeat(64),
            "--run",
            "bad"
        ])
        .contains("invalid run id `bad`")
    );
    assert!(err(&["models", "promote", "churn", "1", "live"]).contains("invalid stage"));
    assert!(
        err(&["models", "register", "Bad", "--package", &"0".repeat(64)])
            .contains("invalid model name")
    );

    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &PIPELINE.replace("blocks:", "store: { kind: memory }\nblocks:"),
    );
    let out = run_cli(wd.path(), &["models", "list"]);
    assert!(
        stderr(&out).contains("the model registry needs a persistent store"),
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
    let out = run_cli(wd.path(), &["models", "list"]);
    assert!(
        stderr(&out).contains("the model registry needs a persistent store"),
        "{}",
        stderr(&out)
    );

    let wd = WorkDir::new();
    let no_serve = PIPELINE.replace("serve: { package: package.package }\n", "");
    assert_ne!(no_serve, PIPELINE);
    wd.write("mallops.yaml", &no_serve);
    std::fs::create_dir(wd.path().join(".mallops")).unwrap();
    let out = run_cli(wd.path(), &["models", "register", "churn"]);
    assert!(
        stderr(&out).contains("no `serve:` section"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn register_names_the_inference_section_in_the_new_form() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        "version: 1\nname: p\nblocks: {}\nbuild: {}\n",
    );
    std::fs::create_dir(wd.path().join(".mallops")).unwrap();
    let out = run_cli(wd.path(), &["models", "register", "churn"]);
    assert!(
        stderr(&out).contains("no `inference` section"),
        "{}",
        stderr(&out)
    );

    // With the section the default is `inference.package` of the latest run.
    wd.write(
        "mallops.yaml",
        "version: 1\nname: p\nblocks: {}\ninference: {}\n",
    );
    std::fs::create_dir_all(wd.path().join(".mallops/meta/runs")).unwrap();
    wd.write(
        ".mallops/meta/runs/latest.json",
        r#"{"v":1,"pipeline":"p","run":"r","outputs":{}}"#,
    );
    let out = run_cli(wd.path(), &["models", "register", "churn"]);
    assert!(
        stderr(&out).contains("no output `inference.package`"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn run_registers_package_once_per_distinct_package() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &format!("{PIPELINE}register: {{ model: churn }}\n"),
    );
    let reg = |data: &str| {
        wd.write("d.csv", data);
        let out = run_cli(wd.path(), &["run"]);
        assert!(out.status.success(), "{}", stderr(&out));
        stdout(&out)
    };
    let (a, b) = (csv(0.0), csv(0.5));
    assert!(reg(&a).contains("churn: registered version 1"));
    let latest = read_json(&wd.path().join(".mallops/meta/runs/latest.json"));
    let show = ok(&wd, &["models", "show", "churn"]);
    assert!(
        show.contains(&format!("run {}", latest["run"].as_str().unwrap())),
        "{show}"
    );
    assert!(reg(&a).contains("package already version 1, not registered"));
    assert!(reg(&b).contains("churn: registered version 2"));
    assert!(reg(&a).contains("package already version 1, not registered"));
    assert!(!ok(&wd, &["models", "show", "churn"]).contains("version 3"));
}

#[test]
fn register_skipped_node_and_memory_store() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &format!("{PIPELINE}register: {{ model: churn }}\n")
            .replace("blocks:", "store: { kind: memory }\nblocks:"),
    );
    wd.write("d.csv", &csv(0.0));
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1));
    let e = stderr(&out);
    assert!(e.contains("register: needs a persistent store"), "{e}");
    assert!(!stdout(&out).contains("raw"), "no node must run");

    let wd = WorkDir::new();
    // A gate skip skips the package: nothing is registered.
    let yaml = format!("{PIPELINE}register: {{ model: churn }}\n")
        .replace(
            "  package:",
            "  eval:\n    use: std/evaluate.classification\n    in: { model: model.model, test: features.test }\n    with: { gate: { metric: f1, min: 1.01 } }\n  package:",
        )
        .replace("preprocess: features.transform }", "preprocess: features.transform, metrics: eval.metrics }");
    wd.write("mallops.yaml", &yaml);
    wd.write("d.csv", &csv(0.0));
    let out = run_cli(wd.path(), &["run"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("skipped"), "{}", stdout(&out));
    assert!(!stdout(&out).contains("registered version"));

    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &PIPELINE.replace("serve:", "register: { model: Bad }\nserve:"),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert!(stderr(&out).contains("register.model"), "{}", stderr(&out));
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &PIPELINE.replace(
            "serve: { package: package.package }\n",
            "register: { model: churn }\n",
        ),
    );
    let out = run_cli(wd.path(), &["run"]);
    assert!(
        stderr(&out).contains("needs a `serve:`"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn run_register_failure_keeps_latest_and_exits_1() {
    let wd = WorkDir::new();
    wd.write(
        "mallops.yaml",
        &format!("{PIPELINE}register: {{ model: churn }}\n"),
    );
    wd.write("d.csv", &csv(0.0));
    // A malformed registry entry makes the register step fail after a successful run.
    let dir = wd.path().join(".mallops/meta/registry/churn");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("1.json"), "{not json").unwrap();
    let out = run_cli(wd.path(), &["run"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("run succeeded but register of model `churn` failed"),
        "{}",
        stderr(&out)
    );
    assert!(wd.path().join(".mallops/meta/runs/latest.json").exists());
}

/// Replaces variable values (64-hex artifact ids, 26-char run ids, RFC 3339 timestamps) with
/// stable placeholders.
fn redact(s: &str) -> String {
    s.split('"')
        .map(|t| {
            if t.len() == 64 && t.bytes().all(|b| b.is_ascii_hexdigit()) {
                "[ID]"
            } else if t.len() == 26 && t.bytes().all(|b| b.is_ascii_alphanumeric()) {
                "[RUN]"
            } else if t.len() > 18 && t.as_bytes()[4] == b'-' && t.ends_with('Z') {
                "[TS]"
            } else {
                t
            }
        })
        .collect::<Vec<_>>()
        .join("\"")
}

#[test]
fn models_json_snapshots() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", PIPELINE);
    let (_, _, pkg1) = run(&wd, &csv(0.0));
    // Empty registry.
    assert_eq!(
        ok(&wd, &["models", "list", "--json"]),
        "{\n  \"models\": []\n}\n"
    );
    ok(&wd, &["models", "register", "churn"]);
    ok(&wd, &["models", "promote", "churn", "1", "production"]);
    // No stage, no run, no production.
    run(&wd, &csv(0.5));
    ok(&wd, &["models", "register", "other", "--package", &pkg1]);
    let other: serde_json::Value =
        serde_json::from_str(&ok(&wd, &["models", "show", "other", "--json"])).unwrap();
    assert!(other["production"].is_null());
    assert!(other["versions"][0]["stage"].is_null());
    assert!(other["versions"][0]["run"].is_null());
    insta::assert_snapshot!(
        "models_list_json",
        redact(&ok(&wd, &["models", "list", "--json"]))
    );
    insta::assert_snapshot!(
        "models_show_json",
        redact(&ok(&wd, &["models", "show", "churn", "--json"]))
    );
}
