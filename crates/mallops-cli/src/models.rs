//! `mallops models`: model registry over the pipeline's store (issue #115).

use std::collections::{BTreeSet, VecDeque};
use std::path::Path;

use anyhow::Context as _;
use clap::Subcommand;
use mallops_core::config::PipelineConfig;
use mallops_core::models::{self, ModelStage};
use mallops_core::{ArtifactId, ArtifactStore, RelPath, RunId};
use serde::Serialize;

use crate::inspect::print_json;
use crate::run::{
    LATEST_PATH, base_dir, check_backends, latest_package, open_existing_store, parse_latest,
    require_persistent,
};

/// Subcommands of `mallops models`.
#[derive(Subcommand)]
pub(crate) enum Cmd {
    /// Register a package as the next version of NAME.
    Register {
        name: String,
        /// Package artifact id (default: the pipeline's package in the latest successful run:
        /// `inference.package`, or `serve.package` in the form of 0.2).
        #[arg(long)]
        package: Option<String>,
        /// Run that produced the package (default: the latest run, if the package is among its
        /// outputs).
        #[arg(long)]
        run: Option<String>,
    },
    /// List registered models.
    List {
        /// Print JSON instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Show versions, stages, runs, inputs and stage history of NAME.
    Show {
        name: String,
        /// Print JSON instead of text.
        #[arg(long)]
        json: bool,
    },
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
    require_persistent(&cfg, "the model registry")?;
    let store = open_existing_store(base_dir(file), &cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(dispatch(&*store, &cfg, cmd))
}

async fn dispatch(store: &dyn ArtifactStore, cfg: &PipelineConfig, cmd: Cmd) -> anyhow::Result<()> {
    match cmd {
        Cmd::Register { name, package, run } => {
            let package = package
                .map(|s| {
                    s.parse()
                        .with_context(|| format!("invalid artifact id `{s}`"))
                })
                .transpose()?;
            let run = run.map(|s| s.parse::<RunId>()).transpose()?;
            let (n, package, _) = register(store, cfg, &name, package, run).await?;
            println!("{name}: registered version {n} (package {package})");
        }
        Cmd::List { json } => {
            let report = list_report(store).await?;
            if json {
                print_json(&report)?;
            } else {
                print!("{}", render_list(&report));
            }
        }
        Cmd::Show { name, json } => {
            let report = show_report(store, &name)
                .await?
                .with_context(|| format!("model `{name}` not found"))?;
            if json {
                print_json(&report)?;
            } else {
                print!("{}", render_show(&report));
            }
        }
        Cmd::Promote {
            name,
            version,
            stage,
        } => {
            let stage: ModelStage = stage.parse()?;
            models::promote(store, &name, version, stage).await?;
            println!("{name}: version {version} -> {stage}");
        }
    }
    Ok(())
}

/// No package to register: none given and no default (not a failure of the store).
#[derive(Debug)]
pub(crate) struct Unresolved(String);

impl std::fmt::Display for Unresolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unresolved {}

/// Registers `name`'s next version, shared by `models register` and `POST /v1/models/{name}/versions`:
/// without `package` the pipeline's package in the latest run, without `run` the latest run
/// if the package is among its outputs. Returns `(version, package, run)`.
pub(crate) async fn register(
    store: &dyn ArtifactStore,
    cfg: &PipelineConfig,
    name: &str,
    package: Option<ArtifactId>,
    run: Option<RunId>,
) -> anyhow::Result<(u64, ArtifactId, Option<RunId>)> {
    // Read only when a default is needed.
    let latest = if package.is_none() || run.is_none() {
        parse_latest(
            store
                .get_meta(&RelPath::parse(LATEST_PATH)?)
                .await?
                .as_deref(),
        )?
    } else {
        None
    };
    let package = match package {
        Some(p) => p,
        None => cfg
            .package_ref()
            .context(if cfg.has_sections() {
                "no `inference` section in the pipeline file (add one or pass --package)"
            } else {
                "no `serve:` section in the pipeline file (add one or pass --package)"
            })
            .and_then(|r| latest_package(&cfg.name, r, latest.as_ref()))
            .map_err(|e| Unresolved(format!("{e:#}")))?,
    };
    let run = run.or_else(|| latest.as_ref().and_then(|doc| latest_run(doc, &package)));
    let n = models::register(store, name, &package, run).await?;
    Ok((n, package, run))
}

/// Run of `doc` (parsed `runs/latest.json`) if `package` is among its outputs. After a cache hit this
/// is the latest run that reused the package, not the one that built it.
fn latest_run(doc: &serde_json::Value, package: &ArtifactId) -> Option<RunId> {
    let hex = package.to_hex();
    let produced = doc["outputs"]
        .as_object()?
        .values()
        .filter_map(serde_json::Value::as_object)
        .flat_map(|ports| ports.values())
        .any(|id| id.as_str() == Some(hex.as_str()));
    produced.then(|| doc["run"].as_str()?.parse().ok())?
}

/// `mallops models list --json`.
#[derive(Serialize, schemars::JsonSchema, Default)]
pub(crate) struct ModelsListReport {
    /// Registered model names, sorted.
    models: Vec<String>,
}

/// An artifact a package was built from.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct InputReport {
    id: String,
    kind: String,
}

/// One registered version of a model.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct VersionReport {
    number: u64,
    /// `None` if never promoted.
    stage: Option<String>,
    /// `None` when the producing run is unknown.
    run: Option<String>,
    registered_at: String,
    package: String,
    /// Transitive parents of the package.
    inputs: Vec<InputReport>,
}

/// The version currently in production.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ProductionReport {
    number: u64,
    package: String,
}

/// One stage transition.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct HistoryReport {
    at: String,
    version: u64,
    stage: String,
}

/// `mallops models show --json`.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ModelReport {
    name: String,
    production: Option<ProductionReport>,
    versions: Vec<VersionReport>,
    history: Vec<HistoryReport>,
}

pub(crate) async fn list_report(store: &dyn ArtifactStore) -> anyhow::Result<ModelsListReport> {
    Ok(ModelsListReport {
        models: models::list(store).await?,
    })
}

fn render_list(report: &ModelsListReport) -> String {
    report.models.iter().map(|n| format!("{n}\n")).collect()
}

/// The registry state of `name`; `None` if the model is not registered.
pub(crate) async fn show_report(
    store: &dyn ArtifactStore,
    name: &str,
) -> anyhow::Result<Option<ModelReport>> {
    let Some(model) = models::load(store, name).await? else {
        return Ok(None);
    };
    let mut versions = Vec::new();
    for v in &model.versions {
        versions.push(VersionReport {
            number: v.number,
            stage: v.stage.map(|s| s.to_string()),
            run: v.run.map(|r| r.to_string()),
            registered_at: v.registered_at.clone(),
            package: v.package.to_string(),
            inputs: inputs(store, &v.package).await?,
        });
    }
    Ok(Some(ModelReport {
        name: name.to_owned(),
        production: model.production().map(|v| ProductionReport {
            number: v.number,
            package: v.package.to_string(),
        }),
        versions,
        history: model
            .history
            .iter()
            .map(|t| HistoryReport {
                at: t.at.clone(),
                version: t.version,
                stage: t.stage.to_string(),
            })
            .collect(),
    }))
}

fn render_show(r: &ModelReport) -> String {
    let mut out = format!("model: {}\n", r.name);
    match &r.production {
        Some(p) => out += &format!("production: {} (package {})\n", p.number, p.package),
        None => out += "production: none\n",
    }
    for v in &r.versions {
        let stage = v.stage.as_deref().unwrap_or("none");
        let run = v.run.as_deref().unwrap_or("-");
        out += &format!(
            "version {}: stage {stage}, run {run}, registered {}\n  package {}\n",
            v.number, v.registered_at, v.package
        );
        for i in &v.inputs {
            out += &format!("  input {} ({})\n", i.id, i.kind);
        }
    }
    out += "history:\n";
    for t in &r.history {
        out += &format!("  {} version {} -> {}\n", t.at, t.version, t.stage);
    }
    out
}

/// Transitive `parents` of `package` (breadth-first, read from manifests only).
async fn inputs(
    store: &dyn ArtifactStore,
    package: &ArtifactId,
) -> anyhow::Result<Vec<InputReport>> {
    let mut seen = BTreeSet::from([*package]);
    let mut queue = VecDeque::from([*package]);
    let mut out = Vec::new();
    while let Some(id) = queue.pop_front() {
        let Some(artifact) = store.get(&id).await? else {
            continue;
        };
        if id != *package {
            out.push(InputReport {
                id: id.to_string(),
                kind: artifact.manifest().kind.to_string(),
            });
        }
        for parent in &artifact.manifest().parents {
            if seen.insert(*parent) {
                queue.push_back(*parent);
            }
        }
    }
    Ok(out)
}
