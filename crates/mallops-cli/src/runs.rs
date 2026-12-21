//! `mallops runs list|compare`: past runs from the lineage sink (`json` or `sqlite`) and the
//! `runs/<id>/config.json` written by `mallops run` (issue #124).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Context as _;
use clap::Subcommand;
use mallops_core::config::PipelineConfig;
use mallops_core::{ArtifactId, ArtifactStore, RelPath};
use serde::Serialize;
use serde_json::Value;

use crate::inspect::print_json;
use crate::run::{base_dir, events_source, open_existing_store, require_persistent};

/// Subcommands of `mallops runs`.
#[derive(Subcommand)]
pub(crate) enum Cmd {
    /// List past runs, newest first, with their metrics.
    List {
        /// Print JSON instead of a table.
        #[arg(long)]
        json: bool,
    },
    /// Compare the configuration, artifacts and metrics of two runs (delta = B - A).
    Compare {
        a: String,
        b: String,
        /// Print JSON instead of text.
        #[arg(long)]
        json: bool,
    },
}

// Report fields are declared in alphabetical order: that is the key order the former `json!` output
// had (no `preserve_order`), and `tests/runs.rs` pins it.
/// One row of `mallops runs list --json`.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct RunRow {
    env: Value,
    metrics: BTreeMap<String, f64>,
    pipeline: Option<String>,
    run: String,
    started_at: String,
    status: String,
}

/// A changed configuration leaf.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ConfigDiff {
    a: Option<Value>,
    b: Option<Value>,
    key: String,
}

/// A changed environment variable.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct EnvDiff {
    a: Option<String>,
    b: Option<String>,
    name: String,
}

/// A node whose artifacts differ.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ArtifactDiff {
    a: BTreeSet<String>,
    b: BTreeSet<String>,
    node: String,
}

/// A metric in either run.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct MetricDiff {
    a: Option<f64>,
    b: Option<f64>,
    delta: Option<f64>,
    name: String,
}

/// `mallops runs compare --json`.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct CompareReport {
    a: String,
    artifacts: Vec<ArtifactDiff>,
    b: String,
    config: Vec<ConfigDiff>,
    env: Vec<EnvDiff>,
    env_changed: Vec<String>,
    metrics: Vec<MetricDiff>,
}

/// What the lineage says about one run.
#[derive(Default)]
pub(crate) struct Run {
    pub(crate) id: String,
    /// Empty until the `run_started` event is seen.
    pub(crate) started_at: String,
    /// `running` until the `run_finished` event is seen.
    pub(crate) status: String,
    /// `config_hash` of every started node.
    pub(crate) hashes: BTreeMap<String, String>,
    /// Artifact ids per node.
    pub(crate) artifacts: BTreeMap<String, BTreeSet<String>>,
}

/// Runs `cmd` against the store and lineage sink configured by `file`.
pub(crate) fn runs(file: &Path, cmd: Cmd) -> anyhow::Result<()> {
    // Unset variables stay literal: listing past runs must not need the run's environment.
    let cfg = PipelineConfig::from_yaml_file(file, &|n| {
        Some(std::env::var(n).unwrap_or_else(|_| format!("${{env:{n}}}")))
    })?;
    require_persistent(&cfg, "runs")?;
    let source = events_source(&cfg, "runs")?;
    let base = base_dir(file);
    let store = open_existing_store(base, &cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        let (all, _) = load_runs(&*store, source.map(|p| base.join(p)).as_deref(), false).await?;
        match cmd {
            Cmd::List { json } => {
                let rows = list_report(&*store, &all).await?;
                if json {
                    print_json(&rows)
                } else {
                    print!("{}", render_list(&rows));
                    Ok(())
                }
            }
            Cmd::Compare { a, b, json } => {
                let report = compare_report(&*store, &all, &a, &b).await?;
                if json {
                    print_json(&report)
                } else {
                    print!("{}", render_compare(&report));
                    Ok(())
                }
            }
        }
    })
}

/// Every run of the lineage source, folded in one pass, and how many records were skipped
/// (malformed documents or events, runs without a `run_started` event; each also warned about). `sqlite` is the database (when
/// configured); the `json` documents of the store are read when there is no database, or always
/// with `union` (`gc` must not miss a run because the sink changed), deduplicated by run id.
pub(crate) async fn load_runs(
    store: &dyn ArtifactStore,
    sqlite: Option<&Path>,
    union: bool,
) -> anyhow::Result<(Vec<Run>, usize)> {
    let mut events = Vec::new();
    let mut skipped = 0;
    if let Some(path) = sqlite {
        for body in mallops_std::read_events(path)? {
            match serde_json::from_str::<Value>(&body) {
                Ok(v) => events.push(v),
                Err(e) => {
                    skipped += 1;
                    eprintln!("warning: skipping a malformed lineage event: {e}");
                }
            }
        }
    }
    if sqlite.is_none() || union {
        for key in store.list_meta(&RelPath::parse("runs")?).await? {
            let is_run = key
                .as_str()
                .strip_prefix("runs/")
                .and_then(|k| k.strip_suffix("/lineage.json"))
                .is_some_and(|id| !id.contains('/'));
            if !is_run {
                continue;
            }
            let Some(bytes) = store.get_meta(&key).await? else {
                continue;
            };
            match serde_json::from_slice::<Value>(&bytes) {
                Ok(doc) => match doc["events"].as_array() {
                    Some(evs) => events.extend(evs.iter().cloned()),
                    None => {
                        skipped += 1;
                        eprintln!("warning: skipping {key}: no `events` array");
                    }
                },
                Err(e) => {
                    skipped += 1;
                    eprintln!("warning: skipping {key}: {e}");
                }
            }
        }
    }
    let mut runs: BTreeMap<String, Run> = BTreeMap::new();
    for ev in &events {
        let Some(id) = ev["run"].as_str() else {
            skipped += 1;
            continue;
        };
        let Some(kind) = ev["event"].as_str() else {
            skipped += 1;
            eprintln!("warning: skipping an event of run {id} without an `event` name");
            continue;
        };
        let str_of = |k: &str| ev[k].as_str().unwrap_or_default().to_owned();
        let run = runs.entry(id.to_owned()).or_insert_with(|| Run {
            id: id.to_owned(),
            status: "running".into(),
            ..Run::default()
        });
        match kind {
            "run_started" => run.started_at = str_of("timestamp"),
            "run_finished" => match ev["status"].as_str() {
                Some(status) => run.status = status.to_owned(),
                None => {
                    skipped += 1;
                    eprintln!("warning: run {id}: run_finished without a `status`");
                }
            },
            "block_started" => {
                run.hashes.insert(str_of("node"), str_of("config_hash"));
            }
            "artifact_produced" => {
                run.artifacts
                    .entry(str_of("node"))
                    .or_default()
                    .insert(str_of("artifact"));
            }
            _ => {}
        }
    }
    let runs: Vec<Run> = runs
        .into_values()
        .filter(|r| {
            let started = !r.started_at.is_empty();
            if !started {
                skipped += 1;
                eprintln!("warning: skipping run {}: no run_started event", r.id);
            }
            started
        })
        .collect();
    Ok((runs, skipped))
}

/// `<node>.<metric>` numbers of the `kind: metrics` artifacts of `run`.
async fn metrics(store: &dyn ArtifactStore, run: &Run) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for (node, ids) in &run.artifacts {
        for id in ids {
            let Ok(id) = id.parse::<ArtifactId>() else {
                continue;
            };
            match mallops_std::read_metrics(store, &id).await {
                Ok(ms) => out.extend(ms.into_iter().map(|(k, v)| (format!("{node}.{k}"), v))),
                Err(e) => eprintln!("warning: run {}: cannot read metrics of {id}: {e}", run.id),
            }
        }
    }
    out
}

/// `runs/<id>/config.json`, `None` when missing or unreadable.
async fn config(store: &dyn ArtifactStore, run: &str) -> anyhow::Result<Option<Value>> {
    let key = RelPath::parse(&format!("runs/{run}/config.json"))?;
    Ok(store
        .get_meta(&key)
        .await?
        .and_then(|b| serde_json::from_slice(&b).ok()))
}

/// The rows of `runs list`, newest first.
pub(crate) async fn list_report(
    store: &dyn ArtifactStore,
    all: &[Run],
) -> anyhow::Result<Vec<RunRow>> {
    let mut all: Vec<&Run> = all.iter().collect();
    all.sort_by(|a, b| (&b.started_at, &b.id).cmp(&(&a.started_at, &a.id)));
    let mut rows = Vec::new();
    // ponytail: metrics are read per run and per artifact on every list (O(run x metrics
    // artifacts)); upgrade = cache them in config.json or a SQLite column.
    for run in all {
        let c = config(store, &run.id).await?;
        let pipeline = c
            .as_ref()
            .and_then(|c| c["pipeline"].as_str().map(str::to_owned));
        let env = c.map_or(Value::Null, |c| c["env"].clone());
        rows.push(RunRow {
            run: run.id.clone(),
            started_at: run.started_at.clone(),
            status: run.status.clone(),
            pipeline,
            env,
            metrics: metrics(store, run).await,
        });
    }
    Ok(rows)
}

fn render_list(rows: &[RunRow]) -> String {
    let cells: Vec<[String; 5]> = rows
        .iter()
        .map(|r| {
            let ms = r
                .metrics
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>();
            [
                r.run.clone(),
                r.started_at.clone(),
                r.status.clone(),
                r.pipeline.clone().unwrap_or_else(|| "-".into()),
                if ms.is_empty() {
                    "-".into()
                } else {
                    ms.join(" ")
                },
            ]
        })
        .collect();
    let head = ["RUN", "STARTED", "STATUS", "PIPELINE", "METRICS"].map(String::from);
    let mut width = [0; 4];
    for row in std::iter::once(&head).chain(&cells) {
        for (w, c) in width.iter_mut().zip(row) {
            *w = (*w).max(c.len());
        }
    }
    let mut out = String::new();
    for row in std::iter::once(&head).chain(&cells) {
        for (c, w) in row.iter().zip(width) {
            out += &format!("{c:w$}  ");
        }
        out += &row[4];
        out.push('\n');
    }
    out
}

/// Leaves of `v` as `<prefix>.<path>` (objects are descended, an empty one has none; anything
/// else is a leaf).
fn flatten(prefix: &str, v: &Value, out: &mut BTreeMap<String, Value>) {
    match v {
        Value::Object(map) => {
            for (k, v) in map {
                flatten(&format!("{prefix}.{k}"), v, out);
            }
        }
        _ => {
            out.insert(prefix.to_owned(), v.clone());
        }
    }
}

fn leaves(config: &Value) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    if let Some(blocks) = config["blocks"].as_object() {
        for (node, block) in blocks {
            flatten(node, block, &mut out);
        }
    }
    out
}

fn show(v: Option<&Value>) -> String {
    v.map_or_else(|| "<absent>".into(), Value::to_string)
}

fn num(v: Option<f64>) -> String {
    v.map_or_else(|| "<absent>".into(), |f| f.to_string())
}

/// Differences between runs `a` and `b` (delta = B - A).
pub(crate) async fn compare_report(
    store: &dyn ArtifactStore,
    all: &[Run],
    a: &str,
    b: &str,
) -> anyhow::Result<CompareReport> {
    let find = |id: &str| {
        all.iter()
            .find(|r| r.id == id)
            .ok_or_else(|| anyhow::anyhow!("run not found: {id}"))
    };
    let (ra, rb) = (find(a)?, find(b)?);
    let (ca, cb) = (config(store, a).await?, config(store, b).await?);
    for (id, c) in [(a, &ca), (b, &cb)] {
        if c.is_none() {
            eprintln!("note: run {id} has no config.json");
        }
    }

    let mut config_diff: Vec<ConfigDiff> = Vec::new();
    let mut env_changed = Vec::new();
    // Only configs written with an `env` map can explain a changed hash by an env value.
    let envs = match (&ca, &cb) {
        (Some(x), Some(y)) => x["env"].as_object().zip(y["env"].as_object()),
        _ => None,
    };
    let env_diff: Vec<EnvDiff> = envs.map_or_else(Vec::new, |(ea, eb)| {
        let val = |m: &serde_json::Map<String, Value>, k: &str| {
            m.get(k)
                .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
        };
        ea.keys()
            .chain(eb.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|k| EnvDiff {
                name: k.clone(),
                a: val(ea, k),
                b: val(eb, k),
            })
            .filter(|d| d.a != d.b)
            .collect()
    });
    if let (Some(ca), Some(cb)) = (&ca, &cb) {
        let (la, lb) = (leaves(ca), leaves(cb));
        config_diff = la
            .keys()
            .chain(lb.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|k| la.get(*k) != lb.get(*k))
            .map(|k| ConfigDiff {
                key: k.clone(),
                a: la.get(k).cloned(),
                b: lb.get(k).cloned(),
            })
            .collect();
        if envs.is_none() {
            env_changed = ra
                .hashes
                .iter()
                .filter(|(node, ha)| {
                    let touched = config_diff
                        .iter()
                        .any(|d| d.key.split('.').next() == Some(node.as_str()));
                    !touched && rb.hashes.get(*node).is_some_and(|hb| hb != *ha)
                })
                .map(|(node, _)| node.clone())
                .collect();
        }
    }

    let empty = BTreeSet::new();
    let artifacts: Vec<ArtifactDiff> = ra
        .artifacts
        .keys()
        .chain(rb.artifacts.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|n| ArtifactDiff {
            node: n.clone(),
            a: ra.artifacts.get(n).unwrap_or(&empty).clone(),
            b: rb.artifacts.get(n).unwrap_or(&empty).clone(),
        })
        .filter(|d| d.a != d.b)
        .collect();

    let (ma, mb) = (metrics(store, ra).await, metrics(store, rb).await);
    let metrics: Vec<MetricDiff> = ma
        .keys()
        .chain(mb.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|n| {
            let (x, y) = (ma.get(n).copied(), mb.get(n).copied());
            MetricDiff {
                name: n.clone(),
                a: x,
                b: y,
                delta: x.zip(y).map(|(x, y)| y - x),
            }
        })
        .collect();

    Ok(CompareReport {
        a: a.to_owned(),
        b: b.to_owned(),
        config: config_diff,
        env: env_diff,
        env_changed,
        artifacts,
        metrics,
    })
}

fn render_compare(r: &CompareReport) -> String {
    use std::fmt::Write as _;
    let mut out = String::from("config:\n");
    let _ = (|| -> std::fmt::Result {
        for d in &r.config {
            writeln!(
                out,
                "  {}: {} -> {}",
                d.key,
                show(d.a.as_ref()),
                show(d.b.as_ref())
            )?;
        }
        for node in &r.env_changed {
            writeln!(
                out,
                "  {node}: config differs (values from ${{env:…}} are not recorded)"
            )?;
        }
        writeln!(out, "env:")?;
        for d in &r.env {
            let s = |v: &Option<String>| v.clone().unwrap_or_else(|| "<absent>".into());
            writeln!(out, "  {}: {} -> {}", d.name, s(&d.a), s(&d.b))?;
        }
        writeln!(out, "artifacts:")?;
        for d in &r.artifacts {
            let ids = |s: &BTreeSet<String>| {
                if s.is_empty() {
                    "<absent>".to_owned()
                } else {
                    s.iter().cloned().collect::<Vec<_>>().join(", ")
                }
            };
            writeln!(out, "  {}: {} -> {}", d.node, ids(&d.a), ids(&d.b))?;
        }
        writeln!(out, "metrics:")?;
        for m in &r.metrics {
            let d = m.delta.map_or_else(String::new, |d| format!(" ({d:+})"));
            writeln!(out, "  {}: {} -> {}{d}", m.name, num(m.a), num(m.b))?;
        }
        Ok(())
    })();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flatten_descends_objects_and_skips_empty_maps() {
        let mut out = BTreeMap::new();
        flatten(
            "n",
            &serde_json::json!({"with": {}, "seed": 1, "in": {"x": "a.b"}, "list": [1, 2]}),
            &mut out,
        );
        let keys: Vec<&str> = out.keys().map(String::as_str).collect();
        assert_eq!(keys, ["n.in.x", "n.list", "n.seed"]);
    }
}
