//! `mallops models` end to end (issue #115): register two runs' packages, promote, roll back.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use common::{WorkDir, read_json, run_cli, stderr, stdout};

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

fn csv(shift: f64) -> String {
    let mut s = String::from("x1,x2,y\n");
    for i in 0..40 {
        let y = i % 2;
        s += &format!(
            "{},{},{y}\n",
            f64::from(y) * 2.0 + f64::from(i) / 40.0 + shift,
            f64::from(i % 7) / 7.0
        );
    }
    s
}

fn ok(wd: &WorkDir, args: &[&str]) -> String {
    let out = run_cli(wd.path(), args);
    assert!(out.status.success(), "{args:?}: {}", stderr(&out));
    stdout(&out)
}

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
