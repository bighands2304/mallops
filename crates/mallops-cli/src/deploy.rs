//! `mallops deploy`: manage the deployments of `std/deploy.*` blocks (issue #117).

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use mallops_core::config::PipelineConfig;
use mallops_std::deploy::Launcher;

use crate::run::base_dir;

/// Directory (next to the pipeline file) holding `<name>.json` / `<name>.log` of each deployment.
const STATE_DIR: &str = ".mallops-deploy";

/// Subcommands of `mallops deploy`.
#[derive(clap::Subcommand)]
pub(crate) enum Cmd {
    /// Stop the deployment NAME and remove its record.
    Stop { name: String },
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
        return Ok(Launcher::new(program, vec![], PathBuf::new(), None));
    };
    let file = std::path::absolute(file)?;
    let store_dir = (cfg.store.kind == "local")
        .then(|| std::path::absolute(base_dir(&file).join(&cfg.store.path)))
        .transpose()?;
    Ok(Launcher::new(
        program,
        vec!["-f".into(), file.to_string_lossy().into_owned()],
        state_dir(&file)?,
        store_dir,
    ))
}

pub(crate) fn deploy(file: &Path, cmd: Cmd) -> anyhow::Result<()> {
    let Cmd::Stop { name } = cmd;
    let dir = state_dir(file)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    println!("{}", rt.block_on(mallops_std::deploy::stop(&dir, &name))?);
    Ok(())
}
