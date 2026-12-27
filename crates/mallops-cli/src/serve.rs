//! `mallops serve`: HTTP, gRPC or MQTT inference over a `package` artifact (issues #17, #37, #129).

use std::path::Path;
use std::time::Duration;

use anyhow::Context as _;
use mallops_core::config::{MqttConfig, PipelineConfig, Transport};
use mallops_core::models;
use mallops_core::{ArtifactId, ArtifactStore, EnvSecretProvider, RelPath, SecretProvider as _};
use mallops_std::predictor::{PredictorRegistry, register_std_predictors};
use mallops_std::serve::{ServeOptions, Server};

use crate::run::{
    LATEST_PATH, base_dir, latest_package, open_existing_store, parse_latest, require_persistent,
};
use crate::{Hangup, shutdown_signal};

/// Flags of `mallops serve`.
#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// Package artifact id, or `model:<name>@<version|stage>` for a registry model (stage:
    /// staging, production, archived; SIGHUP re-resolves it). Default: the `serve.package`
    /// output of the latest successful run.
    package_id: Option<String>,
    /// Bind host (default: `serve.host`, then 127.0.0.1); with `--transport mqtt`, applies to
    /// `--metrics-port`.
    #[arg(long)]
    host: Option<String>,
    /// Bind port, 0 = OS-assigned (default: `serve.port`, then 8080); not allowed with
    /// `--transport mqtt`.
    #[arg(long)]
    port: Option<u16>,
    /// Wire protocol: `http` (`POST /predict`), `grpc` (`mallops.v1.Predictor` + health) or `mqtt`
    /// (MQTT 5, configured under `serve.mqtt`) (default: `serve.transport`, then http).
    #[arg(long, value_parser = ["http", "grpc", "mqtt"])]
    transport: Option<String>,
    /// Allow model flavors that execute code from the package (e.g. `sklearn-pickle`).
    #[arg(long)]
    trust_unsafe_flavors: bool,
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
    /// POST to this URL when input columns start drifting (the package needs an input profile).
    #[arg(long, value_name = "URL")]
    on_drift: Option<String>,
    /// Send `Authorization: Bearer <token>` with `--on-drift`, token read from
    /// `MALLOPS_SECRET_<NAME>`.
    #[arg(long, value_name = "NAME", requires = "on_drift")]
    on_drift_token_secret: Option<String>,
    /// With `--transport grpc` or `mqtt`: also serve `GET /metrics` (Prometheus) and
    /// `GET /monitor` (input drift), same token, over HTTP on this port, 0 = OS-assigned (same
    /// host).
    #[arg(long, value_name = "PORT")]
    metrics_port: Option<u16>,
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
    Grpc,
    Mqtt(Box<MqttConfig>),
}

/// Pure resolution of flags, `serve:` and defaults (flag > `serve:` > default) into the server
/// options (without the auth token), the transport mode and the package source; the id of a
/// registry or latest-run source needs the store (see [`package_of`]).
fn resolve(args: &Args, cfg: &PipelineConfig) -> anyhow::Result<(ServeOptions, Mode, Source)> {
    let mut o = ServeOptions::default();
    let from_yaml = cfg.serve.as_ref();
    let source = match &args.package_id {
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
            let serve = from_yaml.context(
                "no `serve:` section in the pipeline file (add one or pass a PACKAGE_ID)",
            )?;
            Source::Latest {
                pipeline: cfg.name.clone(),
                reference: serve.package.clone(),
            }
        }
    };
    if let Some(host) = args
        .host
        .clone()
        .or_else(|| from_yaml.map(|s| s.host.clone()))
    {
        o.host = host;
    }
    if let Some(port) = args.port.or(from_yaml.map(|s| s.port)) {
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
    let transport = match args.transport.as_deref() {
        Some("grpc") => Transport::Grpc,
        Some("mqtt") => Transport::Mqtt,
        Some(_) => Transport::Http, // clap allows only http|grpc|mqtt
        None => from_yaml.map(|s| s.transport).unwrap_or_default(),
    };
    if args.metrics_port.is_some() && !matches!(transport, Transport::Grpc | Transport::Mqtt) {
        anyhow::bail!(
            "--metrics-port needs --transport grpc or mqtt (with http, GET /metrics and GET /monitor are served on the main port)"
        );
    }
    let mode = match transport {
        Transport::Http => Mode::Http,
        Transport::Grpc => Mode::Grpc,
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
    };
    Ok((o, mode, source))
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

/// Runs the server until Ctrl-C / SIGTERM; `SIGHUP` (Unix) re-resolves `runs/latest.json` or
/// `model:<name>@<selector>`.
pub(crate) fn serve(file: &Path, args: &Args) -> anyhow::Result<()> {
    let pipeline = crate::load(file)?;
    let cfg = pipeline.config();
    require_persistent(cfg, "serve")?;
    let store = open_existing_store(base_dir(file), cfg)?;
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    rt.block_on(async {
        // Installed before the (slow) load: an early SIGHUP must not kill the process.
        let mut hangup = Hangup::install().context("cannot install the SIGHUP handler")?;
        let shutdown = shutdown_signal().context("cannot install signal handlers")?;

        let (mut opts, mode, source) = resolve(args, cfg)?;
        let id = package_of(&source, &*store).await?;
        opts.auth_token = args
            .auth_token_secret
            .as_deref()
            .map(|n| EnvSecretProvider.get(n))
            .transpose()?;
        opts.on_drift.clone_from(&args.on_drift);
        opts.on_drift_token = args
            .on_drift_token_secret
            .as_deref()
            .map(|n| EnvSecretProvider.get(n))
            .transpose()?;
        let (host, port) = (opts.host.clone(), opts.port);

        let mut predictors = PredictorRegistry::new();
        register_std_predictors(&mut predictors)?;
        let server = Server::new(opts)?;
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
                        let id = package_of(&source, &*store).await?;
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
    use crate::run::NO_RUN;
    use clap::Parser as _;

    const ID_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const ID_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn cfg(serve: &str) -> PipelineConfig {
        let yaml = format!("version: 1\nname: p\nblocks: {{}}\n{serve}");
        PipelineConfig::from_yaml_str(&yaml, "t.yaml", &|_| None).unwrap()
    }

    fn args(extra: &[&str]) -> Args {
        let mut v = vec!["mallops", "serve"];
        v.extend_from_slice(extra);
        match crate::Cli::try_parse_from(v).unwrap().cmd {
            crate::Cmd::Serve(a) => a,
            _ => unreachable!(),
        }
    }

    fn latest(pipeline: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "v": 1, "pipeline": pipeline, "run": "r",
            "outputs": { "package": { "package": ID_A } },
        }))
        .unwrap()
    }

    #[test]
    fn cli_serve_flags_and_config() {
        let yaml = cfg(
            "serve: { package: package.package, host: 0.0.0.0, port: 9000, transport: grpc }\n",
        );
        let lj = latest("p");

        // serve: beats defaults; the package comes from latest.json.
        let (o, mode, source) = resolve(&args(&[]), &yaml).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("0.0.0.0", 9000));
        assert_eq!(mode, Mode::Grpc);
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
        let (o, mode, source) = resolve(&a, &yaml).unwrap();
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
            let (_, _, source) = resolve(&args(&[r]), &cfg("")).unwrap();
            assert_eq!(
                source,
                Source::Registry {
                    name: "x".into(),
                    selector: sel.into()
                }
            );
        }
        let e = resolve(&args(&["model:x"]), &cfg("")).unwrap_err();
        assert!(e.to_string().contains("model:<name>@"), "{e}");

        // an explicit id needs neither serve: nor latest.json; defaults apply.
        let (o, mode, _) = resolve(&args(&[ID_B]), &cfg("")).unwrap();
        assert_eq!((o.host.as_str(), o.port), ("127.0.0.1", 8080));
        assert_eq!(mode, Mode::Http);
        let (_, mode, _) = resolve(&args(&[ID_B, "--transport", "grpc"]), &cfg("")).unwrap();
        assert_eq!(mode, Mode::Grpc);
        let parse = |a: &[&str]| crate::Cli::try_parse_from(a.iter().copied());
        assert!(parse(&["mallops", "serve", "--transport", "tcp"]).is_err());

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
        let e = resolve(&args(&[]), &cfg("")).unwrap_err();
        assert!(e.to_string().contains("serve:"), "{e}");
        let e = pkg("p", "x.y", Some(&lj)).unwrap_err();
        assert!(e.to_string().contains("`x.y`"), "{e}");
        assert!(resolve(&args(&["nothex"]), &yaml).is_err());

        // a `serve` entry placed under `blocks:` is rejected by the loader `serve` uses.
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        std::fs::write(
            &file,
            "version: 1\nname: p\nblocks:\n  serve: { package: package.package, port: 8080 }\n",
        )
        .unwrap();
        let e = crate::load(&file).unwrap_err().to_string();
        assert!(e.contains("blocks.serve: unknown field `package`"), "{e}");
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
        let (o, mode, _) = resolve(&args(&[]), &mqtt_yaml).unwrap();
        assert!(matches!(mode, Mode::Mqtt(ref m) if m.request_topic == "sensors/+/readings"));
        assert_eq!(o.host, "127.0.0.1");

        // CLI --transport mqtt overrides YAML default http when serve.mqtt is present.
        let (_, mode, _) = resolve(&args(&["--transport", "mqtt"]), &http_with_mqtt).unwrap();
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
        )
        .unwrap();
        assert!(matches!(mode, Mode::Mqtt(_)));
        assert_eq!(o.host, "127.0.0.2");

        // --metrics-port with http is rejected.
        let e = resolve(&args(&["--metrics-port", "9100"]), &http_only).unwrap_err();
        assert!(e.to_string().contains("--metrics-port"), "{e}");

        // --port with mqtt is rejected (both from YAML transport and --transport mqtt).
        for (a, c) in [
            (args(&["--port", "8080"]), &mqtt_yaml),
            (
                args(&["--transport", "mqtt", "--port", "0"]),
                &http_with_mqtt,
            ),
        ] {
            let e = resolve(&a, c).unwrap_err();
            assert!(e.to_string().contains("--port"), "{e}");
        }

        // --auth-token-secret with mqtt requires --metrics-port.
        let e = resolve(&args(&["--auth-token-secret", "TOK"]), &mqtt_yaml).unwrap_err();
        assert!(e.to_string().contains("--metrics-port"), "{e}");

        // --transport mqtt without serve.mqtt is rejected (with or without serve:).
        for (a, c) in [
            (args(&["--transport", "mqtt"]), &http_only),
            (args(&[ID_B, "--transport", "mqtt"]), &cfg("")),
        ] {
            let e = resolve(&a, c).unwrap_err();
            assert!(e.to_string().contains("serve.mqtt"), "{e}");
        }
    }
}
