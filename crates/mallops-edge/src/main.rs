//! `mallops-edge`: serve a packaged model on a device, without the training blocks.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use mallops_core::config::PipelineConfig;
use mallops_core::{ArtifactStore, LocalStore};
use tracing_subscriber::filter::LevelFilter;

/// Shown instead of the `mallops run` advice: pipelines do not run on the device.
const NO_RUN_ON_DEVICE: &str = "no successful run in this store: copy the store with its \
                                runs/latest.json to this device, or pass the package id";

#[derive(Parser)]
#[command(
    name = "mallops-edge",
    version,
    about = "Inference-only mallops for edge devices"
)]
struct Cli {
    /// Debug logging on stderr.
    #[arg(short, long, global = true)]
    verbose: bool,
    /// Pipeline definition (blocks are not validated).
    #[arg(
        short = 'f',
        long = "file",
        global = true,
        default_value = "mallops.yaml"
    )]
    file: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve a packaged model (Ctrl-C or SIGTERM stops; SIGHUP reloads on Unix).
    Serve(mallops_edge::Args),
}

/// Opens the existing local store of `cfg`, relative to the directory of `file`.
fn open_store(file: &Path, cfg: &PipelineConfig) -> anyhow::Result<Arc<dyn ArtifactStore>> {
    if cfg.store.kind != "local" {
        anyhow::bail!(
            "store kind `{}` is not supported by mallops-edge: only `local`",
            cfg.store.kind
        );
    }
    let path = mallops_edge::base_dir(file).join(&cfg.store.path);
    if !path.exists() {
        anyhow::bail!("store not found: {}", path.display());
    }
    Ok(Arc::new(LocalStore::new(path)?))
}

fn serve(file: &Path, mut args: mallops_edge::Args) -> anyhow::Result<()> {
    let cfg = PipelineConfig::from_yaml_file(file, &|n| std::env::var(n).ok())?;
    let store = open_store(file, &cfg)?;
    args.no_run_hint = Some(NO_RUN_ON_DEVICE);
    mallops_edge::serve(&cfg, store, &args)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(if cli.verbose {
            LevelFilter::DEBUG
        } else {
            LevelFilter::INFO
        })
        .init();
    let res = match cli.cmd {
        Cmd::Serve(args) => serve(&cli.file, args),
    };
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            mallops_edge::print_error(&e);
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_existing_local_store_is_opened() {
        let dir = tempfile_dir();
        let file = dir.join("mallops.yaml");
        let cfg = |store: &str| {
            let yaml = format!("version: 1\nname: p\nblocks: {{}}\nstore: {store}\n");
            PipelineConfig::from_yaml_str(&yaml, "t.yaml", &|_| None).unwrap()
        };
        let err = |store| open_store(&file, &cfg(store)).err().unwrap().to_string();
        assert!(err("{ kind: memory }").contains("only `local`"));
        assert!(err("{ path: missing }").contains("store not found"));
        assert!(!dir.join("missing").exists());
        assert!(open_store(&file, &cfg("{ path: . }")).is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A fresh directory, without a `tempfile` dependency.
    fn tempfile_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mallops-edge-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}
