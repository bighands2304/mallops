//! `mallops models`: model registry over the pipeline's store (issue #115).

use std::collections::{BTreeSet, VecDeque};
use std::path::Path;

use anyhow::Context as _;
use clap::Subcommand;
use mallops_core::config::PipelineConfig;
use mallops_core::models::{self, Stage};
use mallops_core::{ArtifactId, ArtifactStore, RelPath, RunId};

use crate::run::{LATEST_PATH, base_dir, check_backends, open_existing_store};
use crate::serve::latest_package;

/// Subcommands of `mallops models`.
#[derive(Subcommand)]
pub(crate) enum Cmd {
    /// Register a package as the next version of NAME.
    Register {
        name: String,
        /// Package artifact id (default: the `serve.package` output of the latest successful run).
        #[arg(long)]
        package: Option<String>,
        /// Run that produced the package (default: the latest run, if the package is among its
        /// outputs).
        #[arg(long)]
        run: Option<String>,
    },
    /// List registered models.
    List,
    /// Show versions, stages, runs, inputs and stage history of NAME.
    Show { name: String },
    /// Move VERSION of NAME to STAGE (staging, production, archived); rollback = promote an
    /// older version to production.
    Promote {
        name: String,
        version: u64,
        stage: String,
    },
}

/// Runs `cmd` against the store configured by `file`.
pub(crate) fn models(file: &Path, cmd: Cmd) -> anyhow::Result<()> {
    let cfg = PipelineConfig::from_yaml_file(file, &|n| std::env::var(n).ok())?;
    check_backends(&cfg)?;
    if cfg.store.kind == "memory"
        || (cfg.store.kind == "object" && cfg.store.path.starts_with("memory://"))
    {
        anyhow::bail!("the model registry needs a persistent store");
    }
    let store = open_existing_store(base_dir(file), &cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(dispatch(&*store, &cfg, cmd))
}

async fn dispatch(store: &dyn ArtifactStore, cfg: &PipelineConfig, cmd: Cmd) -> anyhow::Result<()> {
    match cmd {
        Cmd::Register { name, package, run } => {
            let latest = store.get_meta(&RelPath::parse(LATEST_PATH)?).await?;
            let package: ArtifactId = match package {
                Some(s) => s
                    .parse()
                    .with_context(|| format!("invalid artifact id `{s}`"))?,
                None => {
                    let serve = cfg.serve.as_ref().context(
                        "no `serve:` section in the pipeline file (add one or pass --package)",
                    )?;
                    latest_package(&cfg.name, &serve.package, latest.as_deref())?
                }
            };
            let run = match run {
                Some(s) => Some(s.parse::<RunId>()?),
                None => latest_run(latest.as_deref(), &package),
            };
            let n = models::register(store, &name, &package, run).await?;
            println!("{name}: registered version {n} (package {package})");
        }
        Cmd::List => {
            for name in models::list(store).await? {
                println!("{name}");
            }
        }
        Cmd::Show { name } => show(store, &name).await?,
        Cmd::Promote {
            name,
            version,
            stage,
        } => {
            let stage: Stage = stage.parse()?;
            models::promote(store, &name, version, stage).await?;
            println!("{name}: version {version} -> {stage}");
        }
    }
    Ok(())
}

/// Run of `latest` (`runs/latest.json`) if `package` is among its outputs. After a cache hit this
/// is the latest run that reused the package, not the one that built it.
fn latest_run(latest: Option<&[u8]>, package: &ArtifactId) -> Option<RunId> {
    let doc: serde_json::Value = serde_json::from_slice(latest?).ok()?;
    let hex = package.to_hex();
    let produced = doc["outputs"]
        .as_object()?
        .values()
        .filter_map(serde_json::Value::as_object)
        .flat_map(|ports| ports.values())
        .any(|id| id.as_str() == Some(hex.as_str()));
    produced.then(|| doc["run"].as_str()?.parse().ok())?
}

async fn show(store: &dyn ArtifactStore, name: &str) -> anyhow::Result<()> {
    let model = models::load(store, name)
        .await?
        .with_context(|| format!("model `{name}` not found"))?;
    println!("model: {name}");
    match model.production() {
        Some(v) => println!("production: {} (package {})", v.number, v.package),
        None => println!("production: none"),
    }
    for v in &model.versions {
        let stage = v.stage.map_or("none", |s| s.as_str());
        let run = v.run.map_or_else(|| "-".to_owned(), |r| r.to_string());
        println!(
            "version {}: stage {stage}, run {run}, registered {}",
            v.number, v.registered_at
        );
        println!("  package {}", v.package);
        for (id, kind) in inputs(store, &v.package).await? {
            println!("  input {id} ({kind})");
        }
    }
    println!("history:");
    for t in &model.history {
        println!("  {} version {} -> {}", t.at, t.version, t.stage);
    }
    Ok(())
}

/// Transitive `parents` of `package` (breadth-first, read from manifests only).
async fn inputs(
    store: &dyn ArtifactStore,
    package: &ArtifactId,
) -> anyhow::Result<Vec<(ArtifactId, String)>> {
    let mut seen = BTreeSet::from([*package]);
    let mut queue = VecDeque::from([*package]);
    let mut out = Vec::new();
    while let Some(id) = queue.pop_front() {
        let Some(artifact) = store.get(&id).await? else {
            continue;
        };
        if id != *package {
            out.push((id, artifact.manifest().kind.to_string()));
        }
        for parent in &artifact.manifest().parents {
            if seen.insert(*parent) {
                queue.push_back(*parent);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latest_run_only_when_package_is_an_output() {
        let id = ArtifactId::from_bytes([1; 32]);
        let run = RunId::new();
        let doc = format!(
            r#"{{"run":"{run}","outputs":{{"p":{{"package":"{}"}}}}}}"#,
            id.to_hex()
        );
        assert_eq!(latest_run(Some(doc.as_bytes()), &id), Some(run));
        assert_eq!(
            latest_run(Some(doc.as_bytes()), &ArtifactId::from_bytes([2; 32])),
            None
        );
        assert_eq!(latest_run(None, &id), None);
    }
}
