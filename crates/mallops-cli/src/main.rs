//! `mallops` command-line interface over `mallops-core`.
//!
//! `validate` and `graph` never execute blocks or spawn processes (SPEC §4.1).

mod api;
mod cron;
mod deploy;
mod gc;
mod inspect;
mod models;
mod noop;
mod probe;
mod run;
mod runs;
mod serve;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use mallops_core::{BlockRegistry, RunId, ValidatedPipeline, config::PipelineConfig};

#[derive(Parser)]
#[command(name = "mallops", version, about = "Modular MLOps pipelines")]
struct Cli {
    /// Debug logging on stderr.
    #[arg(short, long, global = true)]
    verbose: bool,
    /// Pipeline definition.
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
    /// Scaffold a minimal runnable `mallops.yaml` in DIR (default: current directory).
    Init { dir: Option<PathBuf> },
    /// Parse and validate the pipeline without executing anything.
    Validate {
        /// Print `{"valid", "errors"}` as JSON on stdout.
        #[arg(long)]
        json: bool,
    },
    /// Execute the batch DAG.
    Run {
        /// Maximum concurrent blocks (default: available parallelism).
        #[arg(long)]
        jobs: Option<usize>,
        /// Bypass the cache.
        #[arg(long)]
        no_cache: bool,
        /// Write run metrics to PATH in the Prometheus text format (for the node_exporter
        /// textfile collector), at the end of the run, whether it succeeds or not.
        #[arg(long, value_name = "PATH")]
        metrics_file: Option<PathBuf>,
        /// Id of the run instead of a new one (`mallops api` knows it before the run starts).
        #[arg(long, hide = true)]
        run_id: Option<RunId>,
        /// Cancel the run, like Ctrl-C, when stdin reaches EOF (how `mallops api` cancels).
        #[arg(long, hide = true)]
        cancel_on_stdin_close: bool,
        /// Wait for a run of the same pipeline to end instead of failing (scheduled runs).
        #[arg(long, hide = true)]
        wait_lock: bool,
    },
    /// Serve a packaged model over HTTP (Ctrl-C or SIGTERM stops; SIGHUP reloads on Unix).
    Serve(serve::Args),
    /// HTTP control API for the pipeline (token always required; Ctrl-C or SIGTERM stops).
    Api(api::Args),
    /// Print the validated DAG without executing anything.
    Graph {
        #[arg(long, value_enum, default_value_t = GraphFormat::Mermaid)]
        format: GraphFormat,
    },
    /// Registered blocks.
    Blocks {
        #[command(subcommand)]
        cmd: BlocksCmd,
    },
    /// Model registry: named models, numbered versions, stages.
    Models {
        #[command(subcommand)]
        cmd: models::Cmd,
    },
    /// Past runs: list them or compare two.
    Runs {
        #[command(subcommand)]
        cmd: runs::Cmd,
    },
    /// Manage deployments made by `std/deploy.*` blocks.
    Deploy {
        #[command(subcommand)]
        cmd: deploy::Cmd,
    },
    /// Delete the artifacts no retained run, model version or deployment refers to (dry run unless
    /// `--delete`).
    Gc(gc::Args),
    /// Artifact store operations.
    Store {
        #[command(subcommand)]
        cmd: StoreCmd,
    },
    /// Fingerprints of the source nodes as JSON (how `mallops api --triggers` watches them).
    #[command(name = "__probe-sources", hide = true)]
    ProbeSources,
}

#[derive(Subcommand)]
enum BlocksCmd {
    /// List registered blocks.
    List {
        /// Print the blocks as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum StoreCmd {
    /// Verify the integrity of a stored artifact.
    Verify { id: String },
}

/// Output format of `mallops graph`.
#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum GraphFormat {
    Mermaid,
    Dot,
    Json,
}

/// Blocks available to the CLI without a pipeline (`blocks list`): the deploy blocks register
/// but fail when run.
pub(crate) fn registry() -> anyhow::Result<BlockRegistry> {
    registry_with(None)
}

/// `core/noop`, every standard block and the deploy blocks; `pipeline` (file and its parsed
/// config) tells the deploy blocks how to start `mallops serve` and where to keep their state.
pub(crate) fn registry_with(
    pipeline: Option<(&Path, &PipelineConfig)>,
) -> anyhow::Result<BlockRegistry> {
    let mut r = BlockRegistry::new();
    r.register(Arc::new(noop::Noop::new()))?;
    mallops_std::register_std(&mut r)?;
    mallops_std::deploy::register_deploy(&mut r, deploy::launcher(pipeline)?)?;
    Ok(r)
}

/// Parses `file` (with `${env:…}` interpolation) and validates it against [`registry_with`].
pub(crate) fn load(file: &Path) -> anyhow::Result<ValidatedPipeline> {
    let config = PipelineConfig::from_yaml_file(file, &|n| std::env::var(n).ok())?;
    validate_config(file, config)
}

/// Like [`load`] for the text `src` of `file` (JSON is YAML too), with `${env:…}` read through
/// `env`: errors are named after `file`.
pub(crate) fn load_str(
    src: &str,
    file: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> anyhow::Result<ValidatedPipeline> {
    let config = PipelineConfig::from_yaml_str(src, &file.display().to_string(), env)?;
    validate_config(file, config)
}

fn validate_config(file: &Path, config: PipelineConfig) -> anyhow::Result<ValidatedPipeline> {
    let registry = registry_with(Some((file, &config)))?;
    Ok(config.validate(&registry)?)
}

/// `SIGHUP` stream; on non-Unix it never fires.
pub(crate) struct Hangup(#[cfg(unix)] tokio::signal::unix::Signal);

impl Hangup {
    pub(crate) fn install() -> std::io::Result<Self> {
        #[cfg(unix)]
        return tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).map(Self);
        #[cfg(not(unix))]
        Ok(Self())
    }

    pub(crate) async fn recv(&mut self) -> Option<()> {
        #[cfg(unix)]
        return self.0.recv().await;
        #[cfg(not(unix))]
        std::future::pending().await
    }
}

/// Resolves on Ctrl-C or (Unix) SIGTERM. The SIGTERM handler is installed now (inside a tokio
/// runtime), the Ctrl-C one only when the future is first polled.
pub(crate) fn shutdown_signal() -> std::io::Result<impl Future<Output = ()> + Send + 'static> {
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    Ok(async move {
        #[cfg(unix)]
        let term = term.recv();
        #[cfg(not(unix))]
        let term = std::future::pending::<Option<()>>();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term => {}
        }
    })
}

/// Formats an `anyhow` error chain without repeating causes already present in the preceding message.
fn format_error_chain(err: &anyhow::Error) -> String {
    let mut parts: Vec<String> = Vec::new();
    for cause in err.chain() {
        let text = cause.to_string();
        if parts.last().is_some_and(|prev| prev.contains(&text)) {
            continue;
        }
        parts.push(text);
    }
    parts.join(": ")
}

fn print_error(err: &anyhow::Error) {
    if let Some(mallops_core::Error::Validation(errs)) = err.downcast_ref::<mallops_core::Error>() {
        for ve in errs {
            eprintln!("error: {ve}");
        }
        return;
    }
    eprintln!("error: {}", format_error_chain(err));
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(match (cli.verbose, matches!(cli.cmd, Cmd::Serve(_))) {
            (true, _) => tracing_subscriber::filter::LevelFilter::DEBUG,
            // `serve` logs one INFO line per request.
            (false, true) => tracing_subscriber::filter::LevelFilter::INFO,
            (false, false) => tracing_subscriber::filter::LevelFilter::WARN,
        })
        .init();
    let res = match cli.cmd {
        Cmd::Init { dir } => inspect::init(dir.as_deref().unwrap_or(Path::new("."))),
        Cmd::Validate { json } => match inspect::validate(&cli.file, json) {
            Ok(true) => Ok(()),
            Ok(false) => return ExitCode::FAILURE,
            Err(e) => Err(e),
        },
        Cmd::Run {
            jobs,
            no_cache,
            metrics_file,
            run_id,
            cancel_on_stdin_close,
            wait_lock,
        } => run::run(
            &cli.file,
            jobs,
            no_cache,
            metrics_file.as_deref(),
            run_id,
            cancel_on_stdin_close,
            wait_lock,
        ),
        Cmd::Serve(args) => serve::serve(&cli.file, &args),
        Cmd::Api(args) => api::api(&cli.file, &args),
        Cmd::Graph { format } => inspect::graph(&cli.file, format),
        Cmd::Blocks {
            cmd: BlocksCmd::List { json },
        } => inspect::blocks_list(json),
        Cmd::Models { cmd } => models::models(&cli.file, cmd),
        Cmd::Runs { cmd } => runs::runs(&cli.file, cmd),
        Cmd::Deploy { cmd } => deploy::deploy(&cli.file, cmd),
        Cmd::Gc(args) => gc::gc(&cli.file, &args),
        Cmd::Store {
            cmd: StoreCmd::Verify { id },
        } => run::verify(&cli.file, &id),
        Cmd::ProbeSources => probe::probe_sources(&cli.file),
    };
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            print_error(&e);
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mallops_core::{Error, StoreError};

    #[test]
    fn format_error_chain_skips_redundant_causes() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "missing file");
        let core_err: anyhow::Error = Error::Store(StoreError::Io(io_err)).into();
        let formatted = format_error_chain(&core_err);
        assert_eq!(formatted.matches("missing file").count(), 1, "{formatted}");

        let wrapped = core_err.context("outer context");
        let wrapped_fmt = format_error_chain(&wrapped);
        assert!(wrapped_fmt.starts_with("outer context: "), "{wrapped_fmt}");
        assert_eq!(
            wrapped_fmt.matches("missing file").count(),
            1,
            "{wrapped_fmt}"
        );
    }
}
