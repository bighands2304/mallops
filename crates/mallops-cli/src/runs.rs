//! `mallops runs list|compare`: past runs from the lineage sink (`json` or `sqlite`) and the
//! `runs/<id>/config.json` written by `mallops run` (issue #124).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Context as _;
use clap::Subcommand;
use mallops_core::config::PipelineConfig;
use mallops_core::{ArtifactId, ArtifactStore, RelPath};
use serde_json::{Value, json};

use crate::run::require_persistent;
use crate::run::{EventsSource, base_dir, check_backends, events_source, open_existing_store};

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

/// What the lineage says about one run.
struct Run {
    id: String,
    started_at: String,
    status: String,
    /// `config_hash` of every started node.
    hashes: BTreeMap<String, String>,
    /// Artifact ids per node.
    artifacts: BTreeMap<String, BTreeSet<String>>,
}

/// Runs `cmd` against the store and lineage sink configured by `file`.
pub(crate) fn runs(file: &Path, cmd: Cmd) -> anyhow::Result<()> {
    // Unset variables stay literal: listing past runs must not need the run's environment.
    let cfg = PipelineConfig::from_yaml_file(file, &|n| {
        Some(std::env::var(n).unwrap_or_else(|_| format!("${{env:{n}}}")))
    })?;
    check_backends(&cfg)?;
    require_persistent(&cfg, "runs")?;
    let source = events_source(&cfg)?;
    let base = base_dir(file);
    let store = open_existing_store(base, &cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        let all = load_runs(&*store, &source, base).await?;
        match cmd {
            Cmd::List { json } => list(&*store, all, json).await,
            Cmd::Compare { a, b, json } => compare(&*store, &all, &a, &b, json).await,
        }
    })
}

/// Lineage events of every run, as raw JSON values.
async fn read_events(
    store: &dyn ArtifactStore,
    source: &EventsSource,
    base: &Path,
) -> anyhow::Result<Vec<Value>> {
    let mut events = Vec::new();
    match source {
        EventsSource::Sqlite(path) => {
            for body in mallops_std::read_events(&base.join(path))? {
                match serde_json::from_str::<Value>(&body) {
                    Ok(v) => events.push(v),
                    Err(e) => eprintln!("warning: skipping a malformed lineage event: {e}"),
                }
            }
        }
        EventsSource::Json => {
            for key in store.list_meta(&RelPath::parse("runs")?).await? {
                let key = key.as_str();
                let parts: Vec<&str> = key.split('/').collect();
                if parts.len() != 3 || parts[2] != "lineage.json" {
                    continue;
                }
                let Some(bytes) = store.get_meta(&RelPath::parse(key)?).await? else {
                    continue;
                };
                match serde_json::from_slice::<Value>(&bytes) {
                    Ok(doc) => {
                        events.extend(doc["events"].as_array().cloned().unwrap_or_default());
                    }
                    Err(e) => eprintln!("warning: skipping {key}: {e}"),
                }
            }
        }
    }
    Ok(events)
}

async fn load_runs(
    store: &dyn ArtifactStore,
    source: &EventsSource,
    base: &Path,
) -> anyhow::Result<Vec<Run>> {
    let mut by_run: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for ev in read_events(store, source, base).await? {
        if let Some(run) = ev["run"].as_str() {
            by_run.entry(run.to_owned()).or_default().push(ev);
        }
    }
    let mut out = Vec::new();
    for (id, events) in by_run {
        let Some(started) = events.iter().find(|e| e["event"] == "run_started") else {
            eprintln!("warning: skipping run {id}: no run_started event");
            continue;
        };
        let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
        let mut run = Run {
            started_at: text(&started["timestamp"]),
            status: "running".into(),
            hashes: BTreeMap::new(),
            artifacts: BTreeMap::new(),
            id,
        };
        for ev in &events {
            match ev["event"].as_str() {
                Some("run_finished") => run.status = text(&ev["status"]),
                Some("block_started") => {
                    run.hashes
                        .insert(text(&ev["node"]), text(&ev["config_hash"]));
                }
                Some("artifact_produced") => {
                    run.artifacts
                        .entry(text(&ev["node"]))
                        .or_default()
                        .insert(text(&ev["artifact"]));
                }
                _ => {}
            }
        }
        out.push(run);
    }
    Ok(out)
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

async fn list(store: &dyn ArtifactStore, mut all: Vec<Run>, as_json: bool) -> anyhow::Result<()> {
    all.sort_by(|a, b| (&b.started_at, &b.id).cmp(&(&a.started_at, &a.id)));
    let mut rows = Vec::new();
    // ponytail: metrics are read per run and per artifact on every list (O(run x metrics
    // artifacts)); upgrade = cache them in config.json or a SQLite column.
    for run in &all {
        let pipeline = config(store, &run.id)
            .await?
            .and_then(|c| c["pipeline"].as_str().map(str::to_owned));
        rows.push((run, pipeline, metrics(store, run).await));
    }
    if as_json {
        let doc: Vec<Value> = rows
            .iter()
            .map(|(r, p, m)| {
                json!({"run": r.id, "started_at": r.started_at, "status": r.status,
                       "pipeline": p, "metrics": m})
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&doc)?);
        return Ok(());
    }
    let cells: Vec<[String; 5]> = rows
        .iter()
        .map(|(r, p, m)| {
            let ms = m
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>();
            [
                r.id.clone(),
                r.started_at.clone(),
                r.status.clone(),
                p.clone().unwrap_or_else(|| "-".into()),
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
    for row in std::iter::once(&head).chain(&cells) {
        let mut line = String::new();
        for (c, w) in row.iter().zip(width) {
            line += &format!("{c:w$}  ");
        }
        line += &row[4];
        println!("{line}");
    }
    Ok(())
}

/// Leaves of `v` as `<prefix>.<path>` (objects are descended, anything else is a leaf).
fn flatten(prefix: &str, v: &Value, out: &mut BTreeMap<String, Value>) {
    match v {
        Value::Object(map) if !map.is_empty() => {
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

async fn compare(
    store: &dyn ArtifactStore,
    all: &[Run],
    a: &str,
    b: &str,
    as_json: bool,
) -> anyhow::Result<()> {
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

    let mut cfg_diff: Vec<(String, Option<Value>, Option<Value>)> = Vec::new();
    let mut env_changed = Vec::new();
    if let (Some(ca), Some(cb)) = (&ca, &cb) {
        let (la, lb) = (leaves(ca), leaves(cb));
        let keys: BTreeSet<&String> = la.keys().chain(lb.keys()).collect();
        for k in keys {
            if la.get(k) != lb.get(k) {
                cfg_diff.push((k.clone(), la.get(k).cloned(), lb.get(k).cloned()));
            }
        }
        for (node, ha) in &ra.hashes {
            let touched = cfg_diff
                .iter()
                .any(|(k, ..)| k.split('.').next() == Some(node));
            if !touched && rb.hashes.get(node).is_some_and(|hb| hb != ha) {
                env_changed.push(node.clone());
            }
        }
    }

    let nodes: BTreeSet<&String> = ra.artifacts.keys().chain(rb.artifacts.keys()).collect();
    let empty = BTreeSet::new();
    let mut arts = Vec::new();
    for node in nodes {
        let (xa, xb) = (
            ra.artifacts.get(node).unwrap_or(&empty),
            rb.artifacts.get(node).unwrap_or(&empty),
        );
        if xa != xb {
            arts.push((node.clone(), xa.clone(), xb.clone()));
        }
    }

    let (ma, mb) = (metrics(store, ra).await, metrics(store, rb).await);
    let names: BTreeSet<&String> = ma.keys().chain(mb.keys()).collect();
    let mets: Vec<(String, Option<f64>, Option<f64>)> = names
        .into_iter()
        .map(|n| (n.clone(), ma.get(n).copied(), mb.get(n).copied()))
        .collect();
    let delta = |x: Option<f64>, y: Option<f64>| Some(y? - x?);

    if as_json {
        let doc = json!({
            "a": a, "b": b,
            "config": cfg_diff.iter().map(|(k, x, y)| json!({"key": k, "a": x, "b": y})).collect::<Vec<_>>(),
            "env_changed": env_changed,
            "artifacts": arts.iter().map(|(n, x, y)| json!({"node": n, "a": x, "b": y})).collect::<Vec<_>>(),
            "metrics": mets.iter().map(|(n, x, y)| json!({"name": n, "a": x, "b": y, "delta": delta(*x, *y)})).collect::<Vec<_>>(),
        });
        println!("{}", serde_json::to_string_pretty(&doc)?);
        return Ok(());
    }

    println!("config:");
    for (k, x, y) in &cfg_diff {
        println!("  {k}: {} -> {}", show(x.as_ref()), show(y.as_ref()));
    }
    for node in &env_changed {
        println!("  {node}: config differs (values from ${{env:…}} are not recorded)");
    }
    println!("artifacts:");
    for (node, x, y) in &arts {
        let ids = |s: &BTreeSet<String>| {
            if s.is_empty() {
                "<absent>".to_owned()
            } else {
                s.iter().cloned().collect::<Vec<_>>().join(", ")
            }
        };
        println!("  {node}: {} -> {}", ids(x), ids(y));
    }
    println!("metrics:");
    for (name, x, y) in &mets {
        let d = delta(*x, *y).map_or_else(String::new, |d| format!(" ({d:+})"));
        println!("  {name}: {} -> {}{d}", num(*x), num(*y));
    }
    Ok(())
}
