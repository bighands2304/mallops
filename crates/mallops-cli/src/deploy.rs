//! `mallops deploy`: manage the deployments of `std/deploy.*` blocks (issue #117).

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use mallops_core::config::{PipelineConfig, Transport as ServeTransport};
use mallops_std::deploy::{Deployment, Launcher, Transport};
use serde::Serialize;

use crate::inspect::print_json;
use crate::run::base_dir;

/// Directory (next to the pipeline file) holding `<name>.json` / `<name>.log` of each deployment.
const STATE_DIR: &str = ".mallops-deploy";

/// Subcommands of `mallops deploy`.
#[derive(clap::Subcommand)]
pub(crate) enum Cmd {
    /// Stop the deployment NAME and remove its record.
    Stop { name: String },
    /// List the deployments recorded next to the pipeline file.
    List {
        /// Print JSON instead of text.
        #[arg(long)]
        json: bool,
    },
}

/// Absolute state directory of the deployments of the pipeline `file`.
pub(crate) fn state_dir(file: &Path) -> anyhow::Result<PathBuf> {
    Ok(std::path::absolute(base_dir(file))?.join(STATE_DIR))
}

/// How the deploy blocks start `mallops serve` for `pipeline`; without one (`blocks list`) a
/// launcher with no state directory, which makes the blocks fail only when run.
pub(crate) fn launcher(pipeline: Option<(&Path, &PipelineConfig)>) -> anyhow::Result<Launcher> {
    let program = std::env::current_exe().context("cannot locate the mallops binary")?;
    let Some((file, cfg)) = pipeline else {
        return Ok(Launcher::new(program, vec![], None, None));
    };
    let file = std::path::absolute(file)?;
    let store_dir = (cfg.store.kind == "local")
        .then(|| std::path::absolute(base_dir(&file).join(&cfg.store.path)))
        .transpose()?;
    let mut launcher = Launcher::new(
        program,
        vec!["-f".into(), file.to_string_lossy().into_owned()],
        Some(state_dir(&file)?),
        store_dir,
    );
    // `mqtt` has no deployable server: deploys stay on HTTP.
    if cfg
        .serve
        .as_ref()
        .is_some_and(|s| s.transport == ServeTransport::Grpc)
    {
        launcher.transport = Transport::Grpc;
    }
    Ok(launcher)
}

/// `mallops deploy list --json`.
#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ListReport {
    /// Recorded deployments, sorted by name.
    pub(crate) deployments: Vec<Deployment>,
}

/// The deployments recorded in `state_dir`.
pub(crate) async fn list_report(state_dir: &Path) -> anyhow::Result<ListReport> {
    Ok(ListReport {
        deployments: mallops_std::deploy::list(state_dir).await?,
    })
}

fn render_list(report: &ListReport) -> String {
    if report.deployments.is_empty() {
        return "no deployments\n".into();
    }
    let mut rows =
        vec![["NAME", "BLOCK", "PACKAGE", "ENDPOINT", "PID", "STATUS"].map(String::from)];
    for d in &report.deployments {
        let pid = d
            .pid
            .map(|p| p.to_string())
            .or_else(|| d.container.clone())
            .unwrap_or_else(|| "-".into());
        rows.push([
            d.name.clone(),
            d.block.clone(),
            d.package.clone(),
            d.endpoint.clone(),
            pid,
            d.status.as_str().into(),
        ]);
    }
    let widths: Vec<usize> = (0..6)
        .map(|c| rows.iter().map(|r| r[c].len()).max().unwrap_or(0))
        .collect();
    rows.iter()
        .map(|r| {
            let line: Vec<String> = r
                .iter()
                .zip(&widths)
                .map(|(v, w)| format!("{v:<w$}"))
                .collect();
            format!("{}\n", line.join("  ").trim_end())
        })
        .collect()
}

pub(crate) fn deploy(file: &Path, cmd: Cmd) -> anyhow::Result<()> {
    let dir = state_dir(file)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    match cmd {
        Cmd::Stop { name } => println!("{}", rt.block_on(mallops_std::deploy::stop(&dir, &name))?),
        Cmd::List { json } => {
            let report = rt.block_on(list_report(&dir))?;
            if json {
                print_json(&report)?;
            } else {
                print!("{}", render_list(&report));
            }
        }
    }
    Ok(())
}
