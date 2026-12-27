//! `mallops gc`: delete the artifacts nothing refers to any more (issue #130, ADR-0013).
//!
//! Roots (never deleted): the artifacts of the retained runs, `runs/latest.json`, the package of
//! every model version of the registry and of every `.mallops-deploy/*.json` record. Cache entries
//! are not roots (every cacheable output has one): after a deletion the entries that point to a
//! missing artifact are removed instead. Without `--delete` nothing is touched.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, SystemTime};

use anyhow::Context as _;
use clap::Args as ClapArgs;
use mallops_core::config::PipelineConfig;
use mallops_core::{ArtifactId, ArtifactStore, Digest, LocalStore, RelPath, Timestamp, models};
use serde_json::Value;

use crate::deploy::state_dir;
use crate::run::{LATEST_PATH, base_dir, events_source, open_existing_store, require_persistent};
use crate::runs::{Run, load_runs};

/// Options of `mallops gc`.
#[derive(ClapArgs)]
pub(crate) struct Args {
    /// Keep the artifacts of the newest N runs.
    #[arg(long, value_name = "N")]
    keep_last: Option<usize>,
    /// Keep the artifacts of the runs started less than DUR ago (`<n>s|m|h|d`). With
    /// `--keep-last`, a run is dropped only when it fails both.
    #[arg(long, value_name = "DUR", value_parser = parse_dur)]
    older_than: Option<Duration>,
    /// Never delete an artifact written less than DUR ago (`<n>s|m|h|d`).
    #[arg(long, value_name = "DUR", value_parser = parse_dur, default_value = "1h")]
    grace: Duration,
    /// Print what would be deleted and delete nothing (the default).
    #[arg(long, conflicts_with = "delete")]
    dry_run: bool,
    /// Really delete. Fails, deleting nothing, if any lineage, registry or deploy record is
    /// unreadable.
    #[arg(long)]
    delete: bool,
}

/// `<n>s`, `<n>m`, `<n>h` or `<n>d` (`<n>` is ASCII digits only).
fn parse_dur(s: &str) -> Result<Duration, String> {
    let bad = || format!("invalid duration `{s}`: expected <n>s|m|h|d, e.g. 90s, 30m, 1h, 7d");
    let (n, unit) = s.split_at(s.char_indices().last().map_or(0, |(i, _)| i));
    let mult = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return Err(bad()),
    };
    if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let n: u64 = n.parse().map_err(|_| bad())?;
    n.checked_mul(mult).map(Duration::from_secs).ok_or_else(bad)
}

/// Runs `mallops gc` for the pipeline `file`.
pub(crate) fn gc(file: &Path, args: &Args) -> anyhow::Result<()> {
    // Unset variables stay literal: gc must not need the run's environment.
    let cfg = PipelineConfig::from_yaml_file(file, &|n| {
        Some(std::env::var(n).unwrap_or_else(|_| format!("${{env:{n}}}")))
    })?;
    require_persistent(&cfg, "gc")?;
    let sqlite = events_source(&cfg, "gc")?;
    let base = base_dir(file);
    let store = open_existing_store(base, &cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    let sqlite = sqlite.map(|p| base.join(p));
    rt.block_on(sweep(file, &*store, sqlite.as_deref(), args))?;
    // ponytail: `.tmp/` is purged only on `--delete` (a dry run does not count it) and only for
    // `local`; payload keys left by an interrupted `put` on `object` are not cleaned.
    if args.delete && cfg.store.kind == "local" {
        let n = LocalStore::new(base.join(&cfg.store.path))?.purge_tmp(args.grace)?;
        println!("purged {n} staging entries");
    }
    Ok(())
}

/// Whether `run` keeps its artifacts (D1): a run that never finished is always kept.
fn retained(run: &Run, rank: usize, args: &Args, cutoff: &str) -> bool {
    run.status == "running"
        || (args.keep_last.is_none() && args.older_than.is_none())
        || args.keep_last.is_some_and(|n| rank < n)
        || args.older_than.is_some() && run.started_at.as_str() >= cutoff
}

/// The artifacts that must not be deleted, and what could not be read to know them.
#[derive(Default)]
struct Roots {
    ids: BTreeSet<ArtifactId>,
    problems: Vec<String>,
}

impl Roots {
    /// Adds `id`; an unparsable one is a problem.
    fn add(&mut self, what: &str, id: &str) {
        match id.parse() {
            Ok(id) => {
                self.ids.insert(id);
            }
            Err(e) => self
                .problems
                .push(format!("{what}: invalid artifact id `{id}`: {e}")),
        }
    }
}

/// The ids of the `outputs` of `runs/latest.json` (`{node: {port: id}}`), or why it is not that.
fn latest_ids(doc: &Value) -> Result<Vec<&str>, String> {
    let nodes = doc["outputs"]
        .as_object()
        .ok_or("`outputs` is not an object")?;
    let mut ids = Vec::new();
    for ports in nodes.values() {
        let ports = ports
            .as_object()
            .ok_or("a node of `outputs` is not an object")?;
        ids.extend(ports.values().map(|id| id.as_str().unwrap_or("")));
    }
    Ok(ids)
}

/// The package a deploy record points to.
fn deploy_package(path: &Path) -> anyhow::Result<String> {
    let doc: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    doc["package"]
        .as_str()
        .map(str::to_owned)
        .context("no `package`")
}

/// The artifact id of the signature stored at `key`, if `key` is one.
fn signed_id(key: &str) -> Option<ArtifactId> {
    let (id, file) = key.strip_prefix("signatures/")?.split_once('/')?;
    file.strip_suffix(".json")?.parse::<Digest>().ok()?;
    id.parse().ok()
}

async fn sweep(
    file: &Path,
    store: &dyn ArtifactStore,
    sqlite: Option<&Path>,
    args: &Args,
) -> anyhow::Result<()> {
    let mut roots = Roots::default();

    // Retained runs.
    let (mut runs, skipped) = load_runs(store, sqlite, true).await?;
    if skipped > 0 {
        roots
            .problems
            .push(format!("{skipped} lineage records were skipped"));
    }
    runs.sort_by(|a, b| (&b.started_at, &b.id).cmp(&(&a.started_at, &a.id)));
    let cutoff = match args.older_than {
        Some(d) => Timestamp::new(
            SystemTime::now()
                .checked_sub(d)
                .unwrap_or(SystemTime::UNIX_EPOCH),
        )
        .to_rfc3339()?,
        None => String::new(),
    };
    let mut kept_runs = 0;
    for (rank, run) in runs.iter().enumerate() {
        if retained(run, rank, args, &cutoff) {
            kept_runs += 1;
            for id in run.artifacts.values().flatten() {
                roots.add(&format!("run {}", run.id), id);
            }
        }
    }

    // `runs/latest.json`.
    match store.get_meta(&RelPath::parse(LATEST_PATH)?).await {
        Ok(None) => {}
        Ok(Some(bytes)) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(doc) => match latest_ids(&doc) {
                Ok(ids) => ids.into_iter().for_each(|id| roots.add(LATEST_PATH, id)),
                Err(e) => roots.problems.push(format!("{LATEST_PATH}: {e}")),
            },
            Err(e) => roots.problems.push(format!("{LATEST_PATH}: {e}")),
        },
        Err(e) => roots.problems.push(format!("{LATEST_PATH}: {e}")),
    }

    // Model registry, every stage.
    match models::list(store).await {
        Ok(names) => {
            for name in names {
                match models::load(store, &name).await {
                    Ok(Some(model)) => roots.ids.extend(model.versions.iter().map(|v| v.package)),
                    Ok(None) => {}
                    Err(e) => roots.problems.push(format!("model `{name}`: {e}")),
                }
            }
        }
        Err(e) => roots.problems.push(format!("model registry: {e}")),
    }

    // Deploy records of this pipeline.
    let dir = state_dir(file)?;
    match std::fs::read_dir(&dir) {
        Ok(entries) => {
            for entry in entries {
                let path = match entry {
                    Ok(entry) => entry.path(),
                    Err(e) => {
                        roots.problems.push(format!("{}: {e}", dir.display()));
                        continue;
                    }
                };
                if path.extension().is_none_or(|e| e != "json") {
                    continue;
                }
                let what = path.display().to_string();
                match deploy_package(&path) {
                    Ok(id) => roots.add(&what, &id),
                    Err(e) => roots.problems.push(format!("{what}: {e:#}")),
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => roots.problems.push(format!("{}: {e}", dir.display())),
    }
    let Roots {
        ids: roots,
        problems,
    } = roots;

    // Fail closed: with `--delete` one unreadable record means nothing is deleted.
    for p in &problems {
        eprintln!("warning: {p}");
    }
    if args.delete && !problems.is_empty() {
        anyhow::bail!(
            "{} unreadable record(s) above: nothing deleted (roots are unknown)",
            problems.len()
        );
    }

    // Candidates: not a root, and older than the grace period.
    let now = SystemTime::now();
    let (mut victims, mut graced) = (Vec::new(), 0);
    for (id, written) in store.list().await? {
        if roots.contains(&id) {
            continue;
        }
        // A write time in the future counts as recent.
        if now
            .duration_since(written)
            .is_ok_and(|age| age >= args.grace)
        {
            victims.push(id);
        } else {
            graced += 1;
        }
    }
    let (verb, removed) = if args.delete {
        ("deleted", "removed")
    } else {
        ("would delete", "would remove")
    };
    for id in &victims {
        if args.delete {
            store.delete(id).await?;
        }
        println!("{verb} {id}");
    }

    // Cache entries pointing to a missing (or just deleted) artifact are dead weight.
    let victim_set: BTreeSet<&ArtifactId> = victims.iter().collect();
    let mut dangling = 0;
    for key in store.list_meta(&RelPath::parse("cache")?).await? {
        let Some(bytes) = store.get_meta(&key).await? else {
            continue;
        };
        // An unreadable entry is already a cache miss: leave it.
        let Ok(doc) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        let mut dead = false;
        for id in doc["outputs"]
            .as_object()
            .into_iter()
            .flat_map(|o| o.values())
        {
            if let Some(id) = id.as_str().and_then(|s| s.parse::<ArtifactId>().ok())
                && (victim_set.contains(&id) || !store.exists(&id).await?)
            {
                dead = true;
                break;
            }
        }
        if dead {
            dangling += 1;
            if args.delete {
                store.delete_meta(&key).await?;
            }
        }
    }

    // Signatures of a missing (or just deleted) artifact, `signatures/<id>/<key-id>.json`.
    let mut unsigned = 0;
    for key in store.list_meta(&RelPath::parse("signatures")?).await? {
        // Anything else under the prefix is not ours: leave it.
        let Some(id) = signed_id(key.as_str()) else {
            continue;
        };
        if victim_set.contains(&id) || !store.exists(&id).await? {
            unsigned += 1;
            if args.delete {
                store.delete_meta(&key).await?;
            }
        }
    }

    println!(
        "{verb} {} artifact(s); kept {} root(s), {kept_runs} run(s), {graced} within the grace period; {removed} {dangling} cache entr(ies) and {unsigned} signature(s)",
        victims.len(),
        roots.len(),
    );
    if !args.delete {
        println!("dry run: pass --delete to delete");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_dur("90s"), Ok(Duration::from_secs(90)));
        assert_eq!(parse_dur("30m"), Ok(Duration::from_secs(1800)));
        assert_eq!(parse_dur("2h"), Ok(Duration::from_secs(7200)));
        assert_eq!(parse_dur("7d"), Ok(Duration::from_secs(604_800)));
        assert_eq!(parse_dur("0s"), Ok(Duration::ZERO));
        for bad in [
            "",
            "s",
            "5",
            "5x",
            "-1h",
            "+5s",
            "1.5h",
            "5é",
            "é",
            "99999999999999999999d",
        ] {
            assert!(parse_dur(bad).is_err(), "{bad}");
        }
    }
}
