//! Inference-only edge build of mallops (ADR-0008 D2): the `serve` command shared by the
//! `mallops-edge` binary and the `mallops` CLI.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use mallops_core::config::{MqttConfig, PipelineConfig, Transport};
use mallops_core::models;
use mallops_core::{ArtifactId, ArtifactStore, EnvSecretProvider, RelPath, SecretProvider as _};
use mallops_std::predictor::{PredictorRegistry, register_std_predictors};
use mallops_std::serve::{ServeOptions, Server};
use mallops_std::signing::TrustedKeys;

/// Store metadata key of the latest successful run pointer (SPEC §4.1, ARCHITECTURE §6.1).
pub const LATEST_PATH: &str = "runs/latest.json";

/// Error of [`latest_package`] when this pipeline has no successful run.
pub const NO_RUN: &str = "no successful run: run `mallops run` first";

/// Parses the content of `runs/latest.json`, if any.
pub fn parse_latest(bytes: Option<&[u8]>) -> anyhow::Result<Option<serde_json::Value>> {
    bytes
        .map(serde_json::from_slice)
        .transpose()
        .context("cannot parse runs/latest.json")
}

/// Reads output `reference` of `latest` (parsed `runs/latest.json`) if it belongs to pipeline
/// `name`.
pub fn latest_package(
    name: &str,
    reference: &str,
    latest: Option<&serde_json::Value>,
) -> anyhow::Result<ArtifactId> {
    let doc = latest.context(NO_RUN)?;
    if doc["pipeline"] != name {
        anyhow::bail!(NO_RUN);
    }
    let (block, port) = reference
        .split_once('.')
        .with_context(|| format!("invalid package reference `{reference}`"))?;
    let id = doc["outputs"][block][port]
        .as_str()
        .with_context(|| format!("runs/latest.json has no output `{reference}`"))?;
    id.parse()
        .with_context(|| format!("invalid artifact id `{id}` in runs/latest.json"))
}

/// Directory containing `file`, defaulting to `.` when `file` has no parent component.
pub fn base_dir(file: &Path) -> &Path {
    match file.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// `SIGHUP` stream; on non-Unix it never fires.
pub struct Hangup(#[cfg(unix)] tokio::signal::unix::Signal);

impl Hangup {
    /// Installs the handler (on Unix, inside a tokio runtime).
    pub fn install() -> std::io::Result<Self> {
        #[cfg(unix)]
        return tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).map(Self);
        #[cfg(not(unix))]
        Ok(Self())
    }

    /// Waits for the next `SIGHUP`.
    pub async fn recv(&mut self) -> Option<()> {
        #[cfg(unix)]
        return self.0.recv().await;
        #[cfg(not(unix))]
        std::future::pending().await
    }
}

/// Resolves on Ctrl-C or (Unix) SIGTERM. The SIGTERM handler is installed now (inside a tokio
/// runtime), the Ctrl-C one only when the future is first polled.
pub fn shutdown_signal() -> std::io::Result<impl Future<Output = ()> + Send + 'static> {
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
pub fn format_error_chain(err: &anyhow::Error) -> String {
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

/// Prints `err` to stderr as `error: …`, one line per validation error.
pub fn print_error(err: &anyhow::Error) {
    if let Some(mallops_core::Error::Validation(errs)) = err.downcast_ref::<mallops_core::Error>() {
        for ve in errs {
            eprintln!("error: {ve}");
        }
        return;
    }
    eprintln!("error: {}", format_error_chain(err));
}

/// Flags of `mallops serve`.
#[derive(clap::Args, Debug)]
pub struct Args {
    /// Package artifact id, or `model:<name>@<version|stage>` for a registry model (stage:
    /// staging, production, archived; SIGHUP re-resolves it). Default: the pipeline's package in
    /// the latest successful run (`inference.package`, or `serve.package` in the form of 0.2).
    package_id: Option<String>,
    /// Bind host (default: `serve.host`, then 127.0.0.1; a graph package ignores `serve:`); with
    /// `--transport mqtt`, applies to `--metrics-port`.
    #[arg(long)]
    host: Option<String>,
    /// Bind port, 0 = OS-assigned (default: `serve.port`, then 8080; a graph package ignores
    /// `serve:`); not allowed with `--transport mqtt`.
    #[arg(long)]
    port: Option<u16>,
    #[cfg_attr(
        feature = "serve-grpc",
        doc = " Wire protocol: `http` (`POST /predict`), `grpc` (`mallops.v1.Predictor` + health) or `mqtt`",
        doc = " (MQTT 5, configured under `serve.mqtt`) (default: `serve.transport`, then http).",
        doc = " Not allowed with a graph package, which has its own source."
    )]
    #[cfg_attr(
        not(feature = "serve-grpc"),
        doc = " Wire protocol: `http` (`POST /predict`) or `mqtt`",
        doc = " (MQTT 5, configured under `serve.mqtt`) (default: `serve.transport`, then http).",
        doc = " Not allowed with a graph package, which has its own source."
    )]
    #[cfg_attr(feature = "serve-grpc", arg(long, value_parser = ["http", "grpc", "mqtt"]))]
    #[cfg_attr(not(feature = "serve-grpc"), arg(long, value_parser = ["http", "mqtt"]))]
    transport: Option<String>,
    /// Allow the package to run its own code: model flavors that execute it (e.g.
    /// `sklearn-pickle`) and the script nodes of a graph.
    #[arg(long)]
    trust_unsafe_flavors: bool,
    /// Allow a graph package that uses variables, secrets, connections or TLS files of this
    /// machine, also without a signature.
    #[arg(long)]
    trust_package_io: bool,
    /// Largest accepted request body in bytes (default 10485760).
    #[arg(long)]
    max_body_bytes: Option<usize>,
    /// Per-request timeout in seconds (default 30).
    #[arg(long, value_name = "SECS")]
    timeout: Option<u64>,
    /// Concurrent `/predict` requests (default 64).
    #[arg(long)]
    max_concurrency: Option<usize>,
    /// Dynamic batching: most rows per predictor call, 1 = off (default 1).
    #[arg(long)]
    max_batch_size: Option<usize>,
    /// Dynamic batching: longest wait for more rows, in milliseconds (default 5; ignored
    /// without `--max-batch-size` above 1; must be below `--timeout`).
    #[arg(long, value_name = "MS")]
    max_batch_delay_ms: Option<u64>,
    /// Require `Authorization: Bearer <token>`, token read from `MALLOPS_SECRET_<NAME>`
    /// (with `--transport mqtt`, requires `--metrics-port` and protects `/metrics` and `/monitor`).
    #[arg(long, value_name = "NAME")]
    auth_token_secret: Option<String>,
    /// Serve only packages signed by one of the ed25519 public keys in this PEM file (checked
    /// at startup and at every reload; see `mallops sign`).
    #[arg(long, value_name = "FILE")]
    require_signature: Option<PathBuf>,
    /// POST to this URL when input columns start drifting (the package needs an input profile).
    #[cfg(feature = "serve-on-drift")]
    #[arg(long, value_name = "URL")]
    on_drift: Option<String>,
    /// Send `Authorization: Bearer <token>` with `--on-drift`, token read from
    /// `MALLOPS_SECRET_<NAME>`.
    #[cfg(feature = "serve-on-drift")]
    #[arg(long, value_name = "NAME", requires = "on_drift")]
    on_drift_token_secret: Option<String>,
    #[cfg_attr(
        feature = "serve-grpc",
        doc = " With `--transport grpc` or `mqtt`, or a graph package with the source",
        doc = " `std/source.grpc`: also serve `GET /metrics` (Prometheus) and",
        doc = " `GET /monitor` (input drift), same token, over HTTP on this port, 0 = OS-assigned (same",
        doc = " host)."
    )]
    #[cfg_attr(
        not(feature = "serve-grpc"),
        doc = " With `--transport mqtt`: also serve `GET /metrics` (Prometheus) and",
        doc = " `GET /monitor` (input drift), same token, over HTTP on this port, 0 = OS-assigned (same",
        doc = " host)."
    )]
    #[arg(long, value_name = "PORT")]
    metrics_port: Option<u16>,
    /// Replaces the [`NO_RUN`] error, for programs that cannot run pipelines.
    #[arg(skip)]
    pub no_run_hint: Option<&'static str>,
}

/// Which package to serve.
#[derive(Debug, PartialEq)]
enum Source {
    /// Artifact id given on the command line: `SIGHUP` is ignored.
    Explicit(ArtifactId),
    /// Registry model `name` at `selector` (version number or stage), re-resolved on `SIGHUP`.
    Registry { name: String, selector: String },
    /// Output `reference` (`<block>.<port>`) of the latest run of this pipeline.
    Latest { pipeline: String, reference: String },
}

/// Resolved serving transport (with its MQTT settings when MQTT is selected).
#[derive(Debug, PartialEq)]
enum Mode {
    Http,
    #[cfg(feature = "serve-grpc")]
    Grpc,
    Mqtt(Box<MqttConfig>),
}

/// The package source named by `package` (an id or `model:<name>@<selector>`), defaulting to
/// the pipeline's package in the latest run.
fn source_of(package: Option<&str>, cfg: &PipelineConfig) -> anyhow::Result<Source> {
    Ok(match package {
        Some(s) => match s.strip_prefix("model:") {
            Some(r) => {
                let (name, selector) = r.split_once('@').with_context(|| {
                    format!("invalid model reference `{s}`: expected model:<name>@<version|stage>")
                })?;
                Source::Registry {
                    name: name.to_owned(),
                    selector: selector.to_owned(),
                }
            }
            None => Source::Explicit(
                s.parse()
                    .with_context(|| format!("invalid artifact id `{s}`"))?,
            ),
        },
        None => {
            let reference = cfg.package_ref().context(if cfg.has_sections() {
                "no `inference` section in the pipeline file (add one or pass a PACKAGE_ID)"
            } else {
                "no `serve:` section in the pipeline file (add one or pass a PACKAGE_ID)"
            })?;
            Source::Latest {
                pipeline: cfg.name.clone(),
                reference: reference.to_owned(),
            }
        }
    })
}

/// The server options given by the flags (without the auth token and the signing keys): what
/// does not depend on the kind of package.
fn options(args: &Args) -> ServeOptions {
    let mut o = ServeOptions::default();
    if let Some(host) = &args.host {
        o.host.clone_from(host);
    }
    if let Some(port) = args.port {
        o.port = port;
    }
    if let Some(v) = args.max_body_bytes {
        o.max_body_bytes = v;
    }
    if let Some(v) = args.timeout {
        o.timeout = Duration::from_secs(v);
    }
    if let Some(v) = args.max_concurrency {
        o.max_concurrency = v;
    }
    if let Some(v) = args.max_batch_size {
        o.max_batch_size = v;
    }
    if let Some(v) = args.max_batch_delay_ms {
        o.max_batch_delay = Duration::from_millis(v);
    }
    o.trust_unsafe_flavors = args.trust_unsafe_flavors;
    o.trust_package_io = args.trust_package_io;
    o.secrets = Some(Arc::new(EnvSecretProvider));
    o
}

/// The transport, and `host` and `port` of `serve:` where the flags are not given (flag >
/// `serve:` > default). `graph` is the source of a graph package (from the section `inference`),
/// which decides the transport: `--transport` is an error and `serve:` does not apply.
fn mode_of(
    args: &Args,
    cfg: &PipelineConfig,
    graph: Option<&str>,
    o: &mut ServeOptions,
) -> anyhow::Result<Mode> {
    let from_yaml = cfg.serve.as_ref().filter(|_| graph.is_none());
    if let Some(s) = from_yaml {
        if args.host.is_none() {
            o.host.clone_from(&s.host);
        }
        if args.port.is_none() {
            o.port = s.port;
        }
    }
    let transport = match graph {
        Some(source) => {
            // The name comes from the package: escaped, it cannot add lines or control codes.
            let name = source.escape_debug();
            if args.transport.is_some() {
                anyhow::bail!("the package has its own source (`{name}`): remove --transport");
            }
            match source {
                "std/source.http" => Transport::Http,
                "std/source.grpc" if cfg!(feature = "serve-grpc") => Transport::Grpc,
                _ => anyhow::bail!("this build cannot run `{name}`"),
            }
        }
        None => match args.transport.as_deref() {
            Some("grpc") => Transport::Grpc,
            Some("mqtt") => Transport::Mqtt,
            Some(_) => Transport::Http, // clap allows only http|grpc|mqtt
            None => from_yaml.map(|s| s.transport).unwrap_or_default(),
        },
    };
    if args.metrics_port.is_some() && !matches!(transport, Transport::Grpc | Transport::Mqtt) {
        if graph.is_some() {
            anyhow::bail!(
                "--metrics-port is not allowed with this package: GET /metrics and GET /monitor are served on the main port"
            );
        }
        let allowed = if cfg!(feature = "serve-grpc") {
            "grpc or mqtt"
        } else {
            "mqtt"
        };
        anyhow::bail!(
            "--metrics-port needs --transport {allowed} (with http, GET /metrics and GET /monitor are served on the main port)"
        );
    }
    Ok(match transport {
        Transport::Http => Mode::Http,
        #[cfg(feature = "serve-grpc")]
        Transport::Grpc => Mode::Grpc,
        #[cfg(not(feature = "serve-grpc"))]
        Transport::Grpc => anyhow::bail!(
            "transport `grpc` is not available: this build does not include gRPC (feature `serve-grpc`)"
        ),
        Transport::Mqtt => {
            if args.port.is_some() {
                anyhow::bail!("--port is not allowed with --transport mqtt");
            }
            if args.auth_token_secret.is_some() && args.metrics_port.is_none() {
                anyhow::bail!("--auth-token-secret with --transport mqtt requires --metrics-port");
            }
            let mqtt = from_yaml
                .and_then(|s| s.mqtt.clone())
                .context("--transport mqtt requires a `serve.mqtt` section in the pipeline file")?;
            Mode::Mqtt(Box::new(mqtt))
        }
        other => anyhow::bail!("unsupported transport `{other:?}`"),
    })
}

/// Package id of `source`, read from the store now (`SIGHUP` calls it again).
async fn package_of(source: &Source, store: &dyn ArtifactStore) -> anyhow::Result<ArtifactId> {
    match source {
        Source::Explicit(id) => Ok(*id),
        Source::Latest {
            pipeline,
            reference,
        } => {
            let latest = store.get_meta(&RelPath::parse(LATEST_PATH)?).await?;
            let latest = parse_latest(latest.as_deref())?;
            latest_package(pipeline, reference, latest.as_ref())
        }
        Source::Registry { name, selector } => {
            let model = models::load(store, name)
                .await?
                .with_context(|| format!("model `{name}` not found"))?;
            let version = model
                .resolve(selector)?
                .with_context(|| format!("model `{name}` has no version or stage `{selector}`"))?;
            Ok(version.package)
        }
    }
}

/// Resolves `package` (same forms and default as `serve`) against `store`, returning the
/// resolved reference, for display, and the package id.
///
/// # Errors
///
/// Invalid reference, no `serve:` section or no successful run when `package` is `None`, or an
/// unknown registry model.
pub async fn resolve_package(
    cfg: &PipelineConfig,
    store: &dyn ArtifactStore,
    package: Option<&str>,
) -> anyhow::Result<(String, ArtifactId)> {
    let source = source_of(package, cfg)?;
    let id = package_of(&source, store).await?;
    let reference = match source {
        Source::Explicit(id) => id.to_string(),
        Source::Registry { name, selector } => format!("model:{name}@{selector}"),
        Source::Latest { reference, .. } => format!("{reference} of the latest run"),
    };
    Ok((reference, id))
}

/// [`package_of`], with the [`NO_RUN`] error replaced by [`Args::no_run_hint`].
async fn package_id(
    args: &Args,
    source: &Source,
    store: &dyn ArtifactStore,
) -> anyhow::Result<ArtifactId> {
    package_of(source, store)
        .await
        .map_err(|e| match args.no_run_hint {
            Some(hint) if e.to_string() == NO_RUN => anyhow::Error::msg(hint),
            _ => e,
        })
}

/// Runs the server until Ctrl-C / SIGTERM; `SIGHUP` (Unix) re-resolves `runs/latest.json` or
/// `model:<name>@<selector>`.
///
/// The caller loads `cfg` and opens `store` (which must be persistent).
///
/// # Errors
///
/// Invalid flags or `serve:` section, package not found or not loadable, or server failure.
pub fn serve(
    cfg: &PipelineConfig,
    store: Arc<dyn ArtifactStore>,
    args: &Args,
) -> anyhow::Result<()> {
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        // Installed before the (slow) load: an early SIGHUP must not kill the process.
        let mut hangup = Hangup::install().context("cannot install the SIGHUP handler")?;
        let shutdown = shutdown_signal().context("cannot install signal handlers")?;

        let source = source_of(args.package_id.as_deref(), cfg)?;
        let id = package_id(args, &source, &*store).await;
        let mut opts = options(args);
        // Without the package, the errors of the options come before those of the lookup.
        if id.is_err() {
            mode_of(args, cfg, None, &mut opts)?;
        }
        // A file that cannot be used is an error, never "no policy".
        if let Some(path) = &args.require_signature {
            let keys = std::fs::read_to_string(path)
                .map_err(anyhow::Error::from)
                .and_then(|pem| Ok(TrustedKeys::from_pem(&pem)?))
                .with_context(|| format!("--require-signature {}", path.display()))?;
            opts.require_signature = Some(keys);
        }
        let id = id?;
        let mut predictors = PredictorRegistry::new();
        register_std_predictors(&mut predictors)?;
        // Before any secret is read and any port is opened: what the package may do here.
        let mut missing = None;
        let graph = match opts.check(&*store, &id, &predictors).await {
            Ok(source) => source,
            // A package that is not there fails after the errors of the options.
            Err(e) if matches!(store.get(&id).await, Ok(None)) => {
                missing = Some(e);
                None
            }
            Err(e) => return Err(e.into()),
        };
        let mode = mode_of(args, cfg, graph.as_deref(), &mut opts)?;
        opts.auth_token = args
            .auth_token_secret
            .as_deref()
            .map(|n| EnvSecretProvider.get(n))
            .transpose()?;
        #[cfg(feature = "serve-on-drift")]
        {
            opts.on_drift.clone_from(&args.on_drift);
            opts.on_drift_token = args
                .on_drift_token_secret
                .as_deref()
                .map(|n| EnvSecretProvider.get(n))
                .transpose()?;
        }
        let (host, port) = (opts.host.clone(), opts.port);

        let server = Server::new(opts)?;
        // Before any port or connection is opened: the package was never checked.
        if let Some(e) = missing {
            return Err(e.into());
        }
        let handle = server.handle();
        let metrics = match args.metrics_port {
            Some(p) => {
                let l = tokio::net::TcpListener::bind((host.as_str(), p))
                    .await
                    .with_context(|| format!("cannot bind {host}:{p}"))?;
                Some(l)
            }
            None => None,
        };
        let maddr = metrics.as_ref().map(|l| l.local_addr()).transpose()?;
        // `/ready` (gRPC health) says loading until the load ends; a failed load returns here
        // and ends the server.
        let (mut task, banner) = match mode {
            Mode::Http => {
                let listener = tokio::net::TcpListener::bind((host.as_str(), port))
                    .await
                    .with_context(|| format!("cannot bind {host}:{port}"))?;
                let addr = listener.local_addr()?;
                (
                    tokio::spawn(server.run(listener, shutdown)),
                    format!("serving {id} on http://{addr}"),
                )
            }
            #[cfg(feature = "serve-grpc")]
            Mode::Grpc => {
                let listener = tokio::net::TcpListener::bind((host.as_str(), port))
                    .await
                    .with_context(|| format!("cannot bind {host}:{port}"))?;
                let addr = listener.local_addr()?;
                let task = match metrics {
                    Some(m) => tokio::spawn(server.run_grpc_with_metrics(listener, m, shutdown)),
                    None => tokio::spawn(server.run_grpc(listener, shutdown)),
                };
                (task, format!("serving {id} on grpc://{addr}"))
            }
            Mode::Mqtt(mqtt) => {
                let topic = mqtt.request_topic.clone();
                let task = tokio::spawn(async move {
                    server
                        .run_mqtt(&mqtt, &EnvSecretProvider, metrics, shutdown)
                        .await
                });
                (task, format!("loaded {id}, connecting to MQTT ({topic})"))
            }
        };
        tokio::select! {
            biased;
            res = &mut task => {
                drop(handle);
                res.context("server task failed")??;
                return Ok(());
            }
            swap = handle.swap(&*store, &id, &predictors) => {
                swap?;
            }
        }
        if !task.is_finished() {
            println!("{banner}");
            if let Some(m) = maddr {
                println!("metrics on http://{m}/metrics");
            }
        }
        let res = loop {
            tokio::select! {
                res = &mut task => break res,
                Some(()) = hangup.recv() => {
                    // The reload runs inside this branch, so it is never cut off mid-swap.
                    if matches!(source, Source::Explicit(_)) {
                        eprintln!("warning: SIGHUP ignored: package id given on the command line");
                        continue;
                    }
                    let reloaded = async {
                        let id = package_id(args, &source, &*store).await?;
                        // `swap` logs its own failures.
                        let _ = handle.swap(&*store, &id, &predictors).await;
                        Ok::<_, anyhow::Error>(())
                    };
                    if let Err(e) = reloaded.await {
                        eprintln!("warning: SIGHUP reload failed: {e:#}");
                    }
                }
            }
        };
        drop(handle);
        res.context("server task failed")??;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser as _;

    const ID_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const ID_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn cfg(serve: &str) -> PipelineConfig {
        let yaml = format!("version: 1\nname: p\nblocks: {{}}\n{serve}");
        PipelineConfig::from_yaml_str(&yaml, "t.yaml", &|_| None).unwrap()
    }

    #[derive(clap::Parser, Debug)]
    struct Cli {
        #[command(flatten)]
        args: Args,
    }

    fn args(extra: &[&str]) -> Args {
        let v = std::iter::once(&"serve").chain(extra);
        Cli::try_parse_from(v).unwrap().args
    }

    /// What `serve` resolves, for a `graph` package with the HTTP source or a package of 0.2.
    fn resolve(
        args: &Args,
        cfg: &PipelineConfig,
        graph: bool,
    ) -> anyhow::Result<(ServeOptions, Mode, Source)> {
        let source = source_of(args.package_id.as_deref(), cfg)?;
        let mut o = options(args);
        let mode = mode_of(args, cfg, graph.then_some("std/source.http"), &mut o)?;
        Ok((o, mode, source))
    }

    /// `grpc` when this build has it, else `http`.
    const RPC: &str = if cfg!(feature = "serve-grpc") {
        "grpc"
    } else {
        "http"
    };

    fn latest(pipeline: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "v": 1, "pipeline": pipeline, "run": "r",
            "outputs": { "package": { "package": ID_A } },
        }))
        .unwrap()
    }

    #[test]
    fn source_of_uses_the_package_of_the_sections() {
        let parse = |tail: &str| {
            let yaml = format!("version: 1\nname: p\nblocks: {{}}\n{tail}");
            PipelineConfig::from_yaml_str(&yaml, "t", &|_| None).unwrap()
        };
        assert_eq!(
            source_of(None, &parse("inference: {}\n")).unwrap(),
            Source::Latest {
                pipeline: "p".into(),
                reference: "inference.package".into()
            }
        );
        let e = source_of(None, &parse("build: {}\n")).unwrap_err();
        assert!(e.to_string().contains("no `inference` section"), "{e}");
        let e = source_of(None, &parse("")).unwrap_err();
        assert!(e.to_string().contains("no `serve:` section"), "{e}");
    }

    #[test]
    fn cli_serve_flags_and_config() {
        let yaml = cfg(&format!(
            "serve: {{ package: package.package, host: 0.0.0.0, port: 9000, transport: {RPC} }}\n"
        ));
        let lj = latest("p");

        // serve: beats defaults; the package comes from latest.json.
        let (o, mode, source) = resolve(&args(&[]), &yaml, false).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("0.0.0.0", 9000));
        #[cfg(feature = "serve-grpc")]
        assert_eq!(mode, Mode::Grpc);
        #[cfg(not(feature = "serve-grpc"))]
        assert_eq!(mode, Mode::Http);
        assert_eq!(
            source,
            Source::Latest {
                pipeline: "p".into(),
                reference: "package.package".into()
            }
        );
        let d = ServeOptions::default();
        assert_eq!(o.max_body_bytes, d.max_body_bytes);
        assert_eq!(o.timeout, d.timeout);
        assert_eq!(o.max_concurrency, d.max_concurrency);
        assert_eq!(
            (o.max_batch_size, o.max_batch_delay),
            (1, d.max_batch_delay)
        );
        assert!(!o.trust_unsafe_flavors);

        // flags beat serve:; an explicit id beats latest.json and is not reloadable.
        let a = args(&[
            ID_B,
            "--host",
            "127.0.0.2",
            "--port",
            "0",
            "--trust-unsafe-flavors",
            "--max-body-bytes",
            "5",
            "--timeout",
            "7",
            "--max-concurrency",
            "2",
            "--max-batch-size",
            "16",
            "--max-batch-delay-ms",
            "20",
            "--transport",
            "http",
        ]);
        let (o, mode, source) = resolve(&a, &yaml, false).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("127.0.0.2", 0));
        assert_eq!(mode, Mode::Http);
        assert_eq!(source, Source::Explicit(ID_B.parse().unwrap()));
        assert_eq!(
            (o.max_body_bytes, o.timeout, o.max_concurrency),
            (5, Duration::from_secs(7), 2)
        );
        assert!(o.trust_unsafe_flavors);
        assert_eq!(
            (o.max_batch_size, o.max_batch_delay),
            (16, Duration::from_millis(20))
        );

        // registry references: the id is resolved later, against the store.
        for (r, sel) in [("model:x@production", "production"), ("model:x@2", "2")] {
            let (_, _, source) = resolve(&args(&[r]), &cfg(""), false).unwrap();
            assert_eq!(
                source,
                Source::Registry {
                    name: "x".into(),
                    selector: sel.into()
                }
            );
        }
        let e = resolve(&args(&["model:x"]), &cfg(""), false).unwrap_err();
        assert!(e.to_string().contains("model:<name>@"), "{e}");

        // an explicit id needs neither serve: nor latest.json; defaults apply.
        let (o, mode, _) = resolve(&args(&[ID_B]), &cfg(""), false).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("127.0.0.1", 8080));
        assert_eq!(mode, Mode::Http);
        #[cfg(feature = "serve-grpc")]
        {
            let (_, mode, _) =
                resolve(&args(&[ID_B, "--transport", "grpc"]), &cfg(""), false).unwrap();
            assert_eq!(mode, Mode::Grpc);
        }
        assert!(Cli::try_parse_from(["serve", "--transport", "tcp"]).is_err());

        // failures
        let pkg = |name, reference, l: Option<&[u8]>| {
            latest_package(name, reference, parse_latest(l).unwrap().as_ref())
        };
        assert_eq!(
            pkg("p", "package.package", Some(&lj)).unwrap().to_string(),
            ID_A
        );
        let e = pkg("p", "package.package", None).unwrap_err();
        assert_eq!(format!("{e:#}"), NO_RUN);
        let other = latest("other");
        let e = pkg("p", "package.package", Some(&other)).unwrap_err();
        assert_eq!(format!("{e:#}"), NO_RUN);
        let e = resolve(&args(&[]), &cfg(""), false).unwrap_err();
        assert!(e.to_string().contains("serve:"), "{e}");
        let e = pkg("p", "x.y", Some(&lj)).unwrap_err();
        assert!(e.to_string().contains("`x.y`"), "{e}");
        assert!(resolve(&args(&["nothex"]), &yaml, false).is_err());
    }

    #[test]
    fn cli_serve_mqtt_resolve_and_errors() {
        let mqtt_yaml = cfg(
            "serve:\n  package: package.package\n  transport: mqtt\n  mqtt:\n    \
             connection: { url: mqtt://broker.local, client_id: edge-01 }\n    \
             request_topic: sensors/+/readings\n    response_topic: predictions/{topic.1}\n",
        );
        let http_with_mqtt = cfg("serve:\n  package: package.package\n  mqtt:\n    \
             connection: { url: mqtt://broker.local, client_id: edge-01 }\n    \
             request_topic: sensors/+/readings\n    response_topic: predictions/{topic.1}\n");
        let http_only = cfg("serve: { package: package.package }\n");

        // YAML transport: mqtt resolves cleanly (default serve.port is ignored).
        let (o, mode, _) = resolve(&args(&[]), &mqtt_yaml, false).unwrap();
        assert!(matches!(mode, Mode::Mqtt(ref m) if m.request_topic == "sensors/+/readings"));
        assert_eq!(o.host, "127.0.0.1");

        // CLI --transport mqtt overrides YAML default http when serve.mqtt is present.
        let (_, mode, _) =
            resolve(&args(&["--transport", "mqtt"]), &http_with_mqtt, false).unwrap();
        assert!(matches!(mode, Mode::Mqtt(_)));

        // --metrics-port and --auth-token-secret together are allowed with mqtt (--host applies).
        let (o, mode, _) = resolve(
            &args(&[
                "--host",
                "127.0.0.2",
                "--metrics-port",
                "9100",
                "--auth-token-secret",
                "TOK",
            ]),
            &mqtt_yaml,
            false,
        )
        .unwrap();
        assert!(matches!(mode, Mode::Mqtt(_)));
        assert_eq!(o.host, "127.0.0.2");

        // --metrics-port with http is rejected.
        let e = resolve(&args(&["--metrics-port", "9100"]), &http_only, false).unwrap_err();
        assert!(e.to_string().contains("--metrics-port"), "{e}");
        #[cfg(feature = "serve-grpc")]
        assert!(e.to_string().contains("--transport grpc or mqtt ("), "{e}");
        #[cfg(not(feature = "serve-grpc"))]
        assert!(e.to_string().contains("--transport mqtt ("), "{e}");

        // --port with mqtt is rejected (both from YAML transport and --transport mqtt).
        for (a, c) in [
            (args(&["--port", "8080"]), &mqtt_yaml),
            (
                args(&["--transport", "mqtt", "--port", "0"]),
                &http_with_mqtt,
            ),
        ] {
            let e = resolve(&a, c, false).unwrap_err();
            assert!(e.to_string().contains("--port"), "{e}");
        }

        // --auth-token-secret with mqtt requires --metrics-port.
        let e = resolve(&args(&["--auth-token-secret", "TOK"]), &mqtt_yaml, false).unwrap_err();
        assert!(e.to_string().contains("--metrics-port"), "{e}");

        // --transport mqtt without serve.mqtt is rejected (with or without serve:).
        for (a, c) in [
            (args(&["--transport", "mqtt"]), &http_only),
            (args(&[ID_B, "--transport", "mqtt"]), &cfg("")),
        ] {
            let e = resolve(&a, c, false).unwrap_err();
            assert!(e.to_string().contains("serve.mqtt"), "{e}");
        }
    }

    #[test]
    fn a_graph_package_ignores_serve_and_refuses_transport() {
        let yaml = cfg(&format!(
            "serve: {{ package: package.package, host: 0.0.0.0, port: 9000, transport: {RPC} }}\n"
        ));
        let (o, mode, _) = resolve(&args(&[ID_B]), &yaml, true).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("127.0.0.1", 8080));
        assert_eq!(mode, Mode::Http);
        let a = args(&[ID_B, "--host", "127.0.0.2", "--port", "0"]);
        let (o, _, _) = resolve(&a, &yaml, true).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("127.0.0.2", 0));

        let e = resolve(&args(&[ID_B, "--transport", "http"]), &yaml, true).unwrap_err();
        assert_eq!(
            e.to_string(),
            "the package has its own source (`std/source.http`): remove --transport"
        );
        let e = resolve(&args(&[ID_B, "--metrics-port", "0"]), &yaml, true).unwrap_err();
        assert!(e.to_string().contains("--metrics-port"), "{e}");
        assert!(!e.to_string().contains("--transport"), "{e}");
    }

    #[test]
    fn the_source_of_a_graph_is_its_transport() {
        let mode = |extra: &[&str], source| {
            mode_of(
                &args(extra),
                &cfg(""),
                Some(source),
                &mut options(&args(extra)),
            )
            .map_err(|e| e.to_string())
        };
        #[cfg(feature = "serve-grpc")]
        {
            assert_eq!(
                mode(&["--metrics-port", "0"], "std/source.grpc"),
                Ok(Mode::Grpc)
            );
            assert_eq!(
                mode(&["--transport", "grpc"], "std/source.grpc"),
                Err(
                    "the package has its own source (`std/source.grpc`): remove --transport".into()
                )
            );
        }
        #[cfg(not(feature = "serve-grpc"))]
        assert_eq!(
            mode(&[], "std/source.grpc"),
            Err("this build cannot run `std/source.grpc`".into())
        );
        assert_eq!(
            mode(&[], "std/source.x\n"),
            Err("this build cannot run `std/source.x\\n`".into())
        );
    }

    #[cfg(not(feature = "serve-grpc"))]
    #[test]
    fn grpc_transport_is_refused_without_the_feature() {
        let yaml = cfg("serve: { package: package.package, transport: grpc }\n");
        let e = resolve(&args(&[]), &yaml, false).unwrap_err();
        assert!(e.to_string().contains("does not include gRPC"), "{e}");
        assert!(Cli::try_parse_from(["serve", "--transport", "grpc"]).is_err());
    }

    #[test]
    fn no_run_hint_replaces_the_no_run_error() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let store = mallops_core::MemoryStore::new();
        let source = Source::Latest {
            pipeline: "p".into(),
            reference: "package.package".into(),
        };
        let mut a = args(&[]);
        let e = rt.block_on(package_id(&a, &source, &store)).unwrap_err();
        assert_eq!(e.to_string(), NO_RUN);
        a.no_run_hint = Some("copy the store");
        let e = rt.block_on(package_id(&a, &source, &store)).unwrap_err();
        assert_eq!(e.to_string(), "copy the store");
    }
}
