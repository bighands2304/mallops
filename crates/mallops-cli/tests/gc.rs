//! `mallops gc` end to end (issue #130): roots, retention, grace, fail-closed, cache cleanup.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::collections::BTreeSet;
use std::fs;

use common::{WorkDir, read_json, run_cli, stderr, stdout};

fn pipeline(lineage: &str) -> String {
    format!(
        r#"version: 1
name: gc-e2e
lineage: {lineage}
blocks:
  raw: {{ use: std/ingest.csv, with: {{ path: d.csv }} }}
  features:
    use: std/preprocess.tabular
    in: {{ data: raw.dataset }}
    with: {{ target: y, steps: [ {{ split: {{ test: 0.25, seed: 1 }} }} ] }}
  model:
    use: std/train.smartcore
    in: {{ train: features.train }}
    with: {{ algorithm: logistic_regression, target: y }}
  package:
    use: std/package
    in: {{ model: model.model, preprocess: features.transform }}
serve: {{ package: package.package }}
"#
    )
}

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

/// Runs the pipeline on `data`; returns `(dataset, package)` of the run.
fn run(wd: &WorkDir, data: &str) -> (String, String) {
    wd.write("d.csv", data);
    ok(wd, &["run"]);
    let latest = read_json(&wd.path().join(".mallops/meta/runs/latest.json"));
    let s = |v: &serde_json::Value| v.as_str().unwrap().to_owned();
    (
        s(&latest["outputs"]["raw"]["dataset"]),
        s(&latest["outputs"]["package"]["package"]),
    )
}

fn artifacts(wd: &WorkDir) -> BTreeSet<String> {
    fs::read_dir(wd.path().join(".mallops/artifacts"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect()
}

fn cache_entries(wd: &WorkDir) -> usize {
    fs::read_dir(wd.path().join(".mallops/meta/cache"))
        .unwrap()
        .count()
}

#[test]
fn gc_keeps_roots_and_deletes_the_rest() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    // Run 1's package is promoted, run 2's is "deployed"; run 3 is the latest.
    let (data1, pkg1) = run(&wd, &csv(0.0));
    ok(&wd, &["models", "register", "m"]);
    ok(&wd, &["models", "promote", "m", "1", "production"]);
    let (data2, pkg2) = run(&wd, &csv(0.5));
    wd.write(
        ".mallops-deploy/t.json",
        &format!(r#"{{"target":"local","name":"t","package":"{pkg2}","endpoint":"x"}}"#),
    );
    let (data3, pkg3) = run(&wd, &csv(1.0));
    let all = artifacts(&wd);
    let cache_before = cache_entries(&wd);

    // Default and `--dry-run` delete nothing, even with a zero grace period.
    for extra in [&[][..], &["--dry-run"]] {
        let mut args = vec!["gc", "--keep-last", "1", "--grace", "0s"];
        args.extend(extra);
        let out = ok(&wd, &args);
        assert!(out.contains(&format!("would delete {data1}")), "{out}");
        assert_eq!(artifacts(&wd), all);
        assert_eq!(cache_entries(&wd), cache_before);
    }
    // The grace period protects fresh artifacts.
    ok(&wd, &["gc", "--keep-last", "1", "--delete"]);
    assert_eq!(artifacts(&wd), all);
    // `--dry-run` and `--delete` exclude each other.
    assert!(
        !run_cli(wd.path(), &["gc", "--dry-run", "--delete"])
            .status
            .success()
    );

    ok(
        &wd,
        &["gc", "--keep-last", "1", "--grace", "0s", "--delete"],
    );
    let left = artifacts(&wd);
    for gone in [&data1, &data2] {
        assert!(!left.contains(gone), "{gone} survived");
    }
    for kept in [&pkg1, &pkg2, &data3, &pkg3] {
        assert!(left.contains(kept), "{kept} was deleted");
    }
    assert!(cache_entries(&wd) < cache_before);
    ok(&wd, &["store", "verify", &pkg1]);

    // The latest run is intact: a rerun is fully cached.
    let out = ok(&wd, &["run"]);
    assert_eq!(out.matches("(cached)").count(), 4, "{out}");
    // The deleted dataset is a cache miss.
    wd.write("d.csv", &csv(0.0));
    let out = ok(&wd, &["run"]);
    let raw = out.lines().find(|l| l.contains("raw")).unwrap();
    assert!(!raw.contains("(cached)"), "{out}");
}

#[test]
fn gc_without_retention_options_keeps_every_run() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    run(&wd, &csv(0.0));
    run(&wd, &csv(0.5));
    let all = artifacts(&wd);
    ok(&wd, &["gc", "--grace", "0s", "--delete"]);
    assert_eq!(artifacts(&wd), all);
}

#[test]
fn gc_fails_closed_on_unreadable_lineage() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    run(&wd, &csv(0.0));
    run(&wd, &csv(0.5));
    wd.write(".mallops/meta/runs/01BAD/lineage.json", "{not json");
    let all = artifacts(&wd);

    let out = run_cli(wd.path(), &["gc", "--keep-last", "1", "--grace", "0s"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stderr(&out).contains("warning"), "{}", stderr(&out));

    let out = run_cli(
        wd.path(),
        &["gc", "--keep-last", "1", "--grace", "0s", "--delete"],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("nothing deleted"), "{}", stderr(&out));
    assert_eq!(artifacts(&wd), all);
}

#[test]
fn gc_reads_runs_of_the_json_sink_when_sqlite_is_configured() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    let (data1, _) = run(&wd, &csv(0.0));
    // The sink changed: run 1 exists only as a json document.
    wd.write("mallops.yaml", &pipeline("[{ sink: sqlite }]"));
    let (data2, _) = run(&wd, &csv(0.5));
    ok(&wd, &["gc", "--grace", "0s", "--delete"]);
    let left = artifacts(&wd);
    assert!(left.contains(&data1) && left.contains(&data2));
}

#[test]
fn gc_purges_old_staging_entries() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    run(&wd, &csv(0.0));
    let stage = wd.path().join(".mallops/.tmp/stage-dead");
    wd.write(".mallops/.tmp/stage-dead/f", "x");
    ok(&wd, &["gc", "--delete"]);
    assert!(
        stage.exists(),
        "fresh staging entries are in the grace period"
    );
    ok(&wd, &["gc", "--grace", "0s", "--delete"]);
    assert!(!stage.exists());
}

#[test]
fn gc_rejects_bad_durations_and_memory_stores() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    let out = run_cli(wd.path(), &["gc", "--grace", "soon"]);
    assert_eq!(out.status.code(), Some(2));
    wd.write(
        "mem.yaml",
        &pipeline("[{ sink: json }]").replace("blocks:", "store: { kind: memory }\nblocks:"),
    );
    let out = run_cli(wd.path(), &["gc", "-f", "mem.yaml"]);
    assert!(
        stderr(&out).contains("persistent store"),
        "{}",
        stderr(&out)
    );
}
