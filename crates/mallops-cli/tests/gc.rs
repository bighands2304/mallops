//! `mallops gc` end to end (issue #130): roots, retention, grace, fail-closed, cache cleanup.

#[allow(dead_code)] // only part of the shared helpers is used here
mod common;

use std::collections::BTreeSet;
use std::fs;

use common::{WorkDir, csv_shift as csv, ok, read_json, run_cli, stderr};

fn pipeline_seed(lineage: &str, seed: u32) -> String {
    format!(
        r#"version: 1
name: gc-e2e
lineage: {lineage}
blocks:
  raw: {{ use: std/ingest.csv, with: {{ path: d.csv }} }}
  features:
    use: std/preprocess.tabular
    in: {{ data: raw.dataset }}
    with: {{ target: y, steps: [ {{ split: {{ test: 0.25, seed: {seed} }} }} ] }}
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

fn pipeline(lineage: &str) -> String {
    pipeline_seed(lineage, 1)
}

/// `gc --grace 0s --delete` plus `extra`.
fn gc_delete(wd: &WorkDir, extra: &[&str]) -> String {
    let mut args = vec!["gc", "--grace", "0s", "--delete"];
    args.extend(extra);
    ok(wd, &args)
}

fn latest(wd: &WorkDir) -> serde_json::Value {
    read_json(&wd.path().join(".mallops/meta/runs/latest.json"))
}

/// Every artifact id of the latest run, and the id of that run.
fn latest_run(wd: &WorkDir) -> (BTreeSet<String>, String) {
    let l = latest(wd);
    let ids = l["outputs"]
        .as_object()
        .unwrap()
        .values()
        .flat_map(|ports| ports.as_object().unwrap().values())
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    (ids, l["run"].as_str().unwrap().to_owned())
}

/// Makes the json lineage of `run` say it started in 2000.
fn age(wd: &WorkDir, run: &str) {
    let path = wd
        .path()
        .join(format!(".mallops/meta/runs/{run}/lineage.json"));
    let mut doc = read_json(&path);
    doc["events"][0]["timestamp"] = "2000-01-01T00:00:00.000Z".into();
    fs::write(path, doc.to_string()).unwrap();
}

/// Runs the pipeline on `data`; returns `(dataset, package)` of the run.
fn run(wd: &WorkDir, data: &str) -> (String, String) {
    wd.write("d.csv", data);
    ok(wd, &["run"]);
    let latest = latest(wd);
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
    // Run 1's package is production, run 2's is "deployed", run 3's is a non-production
    // version; run 4 is the latest.
    let (data1, pkg1) = run(&wd, &csv(0.0));
    ok(&wd, &["models", "register", "m"]);
    ok(&wd, &["models", "promote", "m", "1", "production"]);
    let (data2, pkg2) = run(&wd, &csv(0.5));
    wd.write(
        ".mallops-deploy/t.json",
        &format!(r#"{{"target":"local","name":"t","package":"{pkg2}","endpoint":"x"}}"#),
    );
    let (data3, pkg3) = run(&wd, &csv(1.0));
    ok(&wd, &["models", "register", "m"]);
    let (data4, pkg4) = run(&wd, &csv(1.5));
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

    gc_delete(&wd, &["--keep-last", "1"]);
    let left = artifacts(&wd);
    for gone in [&data1, &data2, &data3] {
        assert!(!left.contains(gone), "{gone} survived");
    }
    for kept in [&pkg1, &pkg2, &pkg3, &data4, &pkg4] {
        assert!(left.contains(kept), "{kept} was deleted");
    }
    assert!(cache_entries(&wd) < cache_before);
    ok(&wd, &["store", "verify", &pkg1]);

    // `runs/latest.json` alone keeps the latest run (no retained run, nothing else to keep it).
    gc_delete(&wd, &["--keep-last", "0"]);
    assert_eq!(artifacts(&wd), left);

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
fn gc_keeps_what_a_discarded_run_shares_with_a_retained_one() {
    let wd = WorkDir::new();
    // Same data, a different downstream `with:`: only the ingested dataset is shared.
    wd.write("mallops.yaml", &pipeline_seed("[{ sink: json }]", 1));
    run(&wd, &csv(0.0));
    let (old, _) = latest_run(&wd);
    wd.write("mallops.yaml", &pipeline_seed("[{ sink: json }]", 2));
    ok(&wd, &["run"]);
    let (new, _) = latest_run(&wd);
    let shared: BTreeSet<_> = old.intersection(&new).cloned().collect();
    let old_only: BTreeSet<_> = old.difference(&new).cloned().collect();
    assert!(!shared.is_empty() && !old_only.is_empty());

    gc_delete(&wd, &["--keep-last", "1"]);
    let left = artifacts(&wd);
    assert!(shared.is_subset(&left));
    assert!(old_only.is_disjoint(&left));
}

#[test]
fn gc_without_retention_options_keeps_every_run_and_fails_closed() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    run(&wd, &csv(0.0));
    run(&wd, &csv(0.5));
    let all = artifacts(&wd);
    gc_delete(&wd, &[]);
    assert_eq!(artifacts(&wd), all);

    let fails = |what: &str| {
        let out = run_cli(
            wd.path(),
            &["gc", "--keep-last", "1", "--grace", "0s", "--delete"],
        );
        assert_eq!(out.status.code(), Some(1), "{what}");
        assert!(
            stderr(&out).contains("nothing deleted"),
            "{what}: {}",
            stderr(&out)
        );
        assert_eq!(artifacts(&wd), all, "{what}");
    };
    // Without `--delete` an unreadable record is only a warning.
    let bad = wd.write(".mallops/meta/runs/01BAD/lineage.json", "{not json");
    let out = run_cli(wd.path(), &["gc", "--keep-last", "1", "--grace", "0s"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stderr(&out).contains("warning"), "{}", stderr(&out));

    let started = r#"{"event":"run_started","run":"R","timestamp":"2000-01-01T00:00:00.000Z"}"#;
    for (what, doc) in [
        ("not json", "{not json".to_owned()),
        ("no events", "{}".to_owned()),
        ("events not an array", r#"{"events":"bad"}"#.to_owned()),
        (
            "event without a name",
            r#"{"events":[{"run":"R"}]}"#.to_owned(),
        ),
        (
            "run_finished without a status",
            format!(r#"{{"events":[{started},{{"event":"run_finished","run":"R"}}]}}"#),
        ),
        (
            "run without run_started",
            r#"{"events":[{"event":"run_finished","run":"R","status":"succeeded"}]}"#.to_owned(),
        ),
    ] {
        fs::write(&bad, doc).unwrap();
        fails(what);
    }
    fs::remove_file(&bad).unwrap();

    // A malformed `runs/latest.json`.
    let latest_path = wd.path().join(".mallops/meta/runs/latest.json");
    let good = fs::read_to_string(&latest_path).unwrap();
    for (what, doc) in [
        ("latest not json", "{x"),
        ("latest without outputs", "{}"),
        ("latest outputs not an object", r#"{"outputs":[]}"#),
        ("latest node not an object", r#"{"outputs":{"n":1}}"#),
        ("latest bad id", r#"{"outputs":{"n":{"p":"zz"}}}"#),
    ] {
        fs::write(&latest_path, doc).unwrap();
        fails(what);
    }
    fs::write(&latest_path, good).unwrap();

    // A malformed deploy record, and one that does not name a package.
    let record = wd.write(".mallops-deploy/bad.json", "{nope");
    fails("deploy record not json");
    fs::write(&record, r#"{"name":"bad"}"#).unwrap();
    fails("deploy record without package");
    fs::remove_file(&record).unwrap();

    // A malformed model registry entry.
    ok(&wd, &["models", "register", "m"]);
    let reg = wd.path().join(".mallops/meta/registry/m/1.json");
    let good = fs::read_to_string(&reg).unwrap();
    fs::write(&reg, "{nope").unwrap();
    fails("registry entry");
    fs::write(&reg, good).unwrap();

    gc_delete(&wd, &["--keep-last", "1"]);
    assert!(artifacts(&wd).len() < all.len());
}

#[test]
fn gc_reads_runs_of_both_sinks_when_sqlite_is_configured() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    let (data1, _) = run(&wd, &csv(0.0));
    // The sink changed: run 1 exists only as a json document.
    wd.write("mallops.yaml", &pipeline("[{ sink: sqlite }]"));
    let (data2, _) = run(&wd, &csv(0.5));
    let (data3, _) = run(&wd, &csv(1.0));
    gc_delete(&wd, &[]);
    let left = artifacts(&wd);
    assert!(left.contains(&data1) && left.contains(&data2) && left.contains(&data3));

    // Run 2 is only in the database and not in `latest.json`: `--keep-last 2` keeps it, and
    // drops the json run.
    gc_delete(&wd, &["--keep-last", "2"]);
    let left = artifacts(&wd);
    assert!(!left.contains(&data1), "{data1} survived");
    assert!(left.contains(&data2) && left.contains(&data3));
}

#[test]
fn gc_retention_older_than_and_unfinished_runs() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    let (data1, _) = run(&wd, &csv(0.0));
    let (_, run1) = latest_run(&wd);
    let (data2, _) = run(&wd, &csv(0.5));
    let (_, run2) = latest_run(&wd);
    let (data3, _) = run(&wd, &csv(1.0));
    age(&wd, &run1);

    // `--older-than` alone: only the old run is dropped.
    gc_delete(&wd, &["--older-than", "1d"]);
    let left = artifacts(&wd);
    assert!(!left.contains(&data1), "{data1} survived");
    assert!(left.contains(&data2) && left.contains(&data3));

    // With `--keep-last`, a run is dropped only when it fails both.
    age(&wd, &run2);
    gc_delete(&wd, &["--keep-last", "2", "--older-than", "1d"]);
    assert!(artifacts(&wd).contains(&data2), "kept by --keep-last");
    gc_delete(&wd, &["--keep-last", "1", "--older-than", "1d"]);
    let left = artifacts(&wd);
    assert!(!left.contains(&data2), "{data2} survived");
    assert!(left.contains(&data3));
}

#[test]
fn gc_keeps_the_artifacts_of_a_run_that_never_finished() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    let (data1, _) = run(&wd, &csv(0.0));
    let (_, run1) = latest_run(&wd);
    let (data2, _) = run(&wd, &csv(0.5));
    // Run 1 looks like it is still going: no `run_finished`.
    let path = wd
        .path()
        .join(format!(".mallops/meta/runs/{run1}/lineage.json"));
    let mut doc = read_json(&path);
    doc["events"]
        .as_array_mut()
        .unwrap()
        .retain(|e| e["event"] != "run_finished");
    fs::write(&path, doc.to_string()).unwrap();

    gc_delete(&wd, &["--keep-last", "0"]);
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
    // A dry run does not touch them.
    ok(&wd, &["gc", "--grace", "0s"]);
    assert!(stage.exists());
    gc_delete(&wd, &[]);
    assert!(!stage.exists());
}

#[test]
fn gc_removes_cache_entries_of_missing_artifacts() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    run(&wd, &csv(0.0));
    let before = cache_entries(&wd);
    // Already orphaned before gc runs: its artifact was never in the store.
    let orphan = wd.write(
        ".mallops/meta/cache/orphan.json",
        &format!(r#"{{"v":1,"outputs":{{"dataset":"{}"}}}}"#, "0".repeat(64)),
    );
    let out = ok(&wd, &["gc"]);
    assert!(out.contains("would remove 1 cache"), "{out}");
    assert!(orphan.exists());
    gc_delete(&wd, &[]);
    assert!(!orphan.exists());
    assert_eq!(cache_entries(&wd), before);
}

#[test]
fn gc_removes_signatures_of_deleted_and_missing_artifacts() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    let sign = |wd: &WorkDir| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_mallops"))
            .current_dir(wd.path())
            .env(
                "MALLOPS_SECRET_K",
                include_str!("../../mallops-std/tests/fixtures/signing/a.pem"),
            )
            .args(["sign", "--key-secret", "K"])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
    };
    let (_, old) = run(&wd, &csv(0.0));
    sign(&wd);
    let (_, kept) = run(&wd, &csv(0.5));
    sign(&wd);
    let signatures = wd.path().join(".mallops/meta/signatures");
    let files = |id: &str| fs::read_dir(signatures.join(id)).map_or(0, Iterator::count);
    let key_file = fs::read_dir(signatures.join(&old))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .file_name()
        .into_string()
        .unwrap();
    let missing = "0".repeat(64);
    wd.write(
        &format!(".mallops/meta/signatures/{missing}/{key_file}"),
        "{}",
    );
    let unknown = wd.write(&format!(".mallops/meta/signatures/{missing}/note.txt"), "x");

    let out = ok(&wd, &["gc", "--keep-last", "1", "--grace", "0s"]);
    assert!(out.contains("and 2 signature(s)"), "{out}");
    assert_eq!((files(&old), files(&missing), files(&kept)), (1, 2, 1));

    gc_delete(&wd, &["--keep-last", "1"]);
    assert_eq!((files(&old), files(&missing), files(&kept)), (0, 1, 1));
    assert!(unknown.exists(), "an unrecognized key was deleted");
}

#[test]
fn gc_rejects_bad_durations_lineage_off_and_memory_stores() {
    let wd = WorkDir::new();
    wd.write("mallops.yaml", &pipeline("[{ sink: json }]"));
    for bad in ["soon", "+5s", "5é"] {
        let out = run_cli(wd.path(), &["gc", "--grace", bad]);
        assert_eq!(out.status.code(), Some(2), "{bad}");
    }
    wd.write("off.yaml", &pipeline("off"));
    let out = run_cli(wd.path(), &["gc", "-f", "off.yaml"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("mallops gc needs a `json` or `sqlite` lineage sink"),
        "{}",
        stderr(&out)
    );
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
