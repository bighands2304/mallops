//! `mallops api`: HTTP control API for one pipeline (ADR-0014; issues #195, #196, #197, #198, #229).
//!
//! Every request goes through, outermost first: `Host` check → CORS → bearer token → body size.
//! The read endpoints (schema, blocks, pipeline, validate, artifacts, runs, models, deployments, secrets)
//! reuse the reports of the CLI `--json` commands, so both print the same documents. Starting,
//! following and cancelling runs (issue #201) is in [`runs`], the project files (issue #272) in
//! [`files`].

mod files;
mod runs;
mod triggers;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as UrlPath, RawQuery, Request, State};
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use mallops_core::config::{LineageConfig, PipelineConfig};
use mallops_core::models::ModelStage;
use mallops_core::{
    Artifact, ArtifactId, ArtifactStore, CancelSource, CancelToken, Digest, EnvSecretProvider,
    RunId, SecretProvider as _,
};
use mallops_std::deploy::{DeploymentMetrics, MetricsError};
use serde_json::{Value, json};

use crate::deploy::{ListReport as DeployReport, list_report as deploy_report, state_dir};
use crate::inspect::{
    BlockReport, GraphReport, ValidateError, ValidateReport, blocks_report, checked, graph_report,
    report,
};
use crate::models::{
    ModelReport, ModelsListReport, Unresolved, list_report as models_report,
    register as register_model, show_report,
};
use crate::run::{
    base_dir, check_backends, events_source, open_existing_store, parse_store_kind,
    require_persistent,
};
use crate::runs::{
    CompareReport, Run, RunRow, compare_report, list_report as runs_report, load_runs,
};
use crate::{load_str, shutdown_signal};

/// Largest accepted request body (ADR-0014 D5).
const MAX_BODY: usize = 1 << 20;

/// How long shutdown waits for open connections once no run is active, and for blocking work.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Flags of `mallops api`.
#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// Bind host; a non-loopback host logs a warning (no TLS: use a reverse proxy).
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Bind port, 0 = OS-assigned.
    #[arg(long, default_value_t = 7700)]
    port: u16,
    /// Read the bearer token from `MALLOPS_SECRET_<NAME>` (default: a random token, printed once
    /// at startup).
    #[arg(long, value_name = "NAME")]
    token_secret: Option<String>,
    /// Enable the endpoints that change state (write the pipeline, start runs…).
    #[arg(long)]
    allow_write: bool,
    /// Enable the endpoints of the project files, `/v1/files` (ADR-0022): every UTF-8 file in the
    /// folder of the pipeline, except hidden files, keys, the store and the lineage database.
    #[arg(long)]
    files: bool,
    /// Start the runs of `triggers.schedule`, of the alerts (`triggers.alerts`,
    /// `POST /v1/triggers/alert`) and of new data (`triggers.new_data`, checked every minute),
    /// independent of `--allow-write`.
    #[arg(long)]
    triggers: bool,
    /// Allow cross-origin requests from ORIGIN (exact match, e.g. `http://localhost:5173`; never
    /// `*`). Repeatable.
    #[arg(long = "cors-origin", value_name = "ORIGIN")]
    cors_origins: Vec<String>,
    /// Serve a static client from `DIR` at `/` (ADR-0014 D6).
    #[arg(long, value_name = "DIR")]
    static_dir: Option<PathBuf>,
}

/// State shared by the middleware and the handlers.
struct Api {
    /// The pipeline file this process serves.
    file: PathBuf,
    /// BLAKE3 of the bearer token.
    token: Digest,
    /// `--host` without brackets: accepted as a `Host` name.
    host: String,
    /// The address the listener is bound to.
    local: IpAddr,
    cors_origins: Vec<String>,
    /// Canonical `--static-dir`.
    static_dir: Option<PathBuf>,
    /// `--allow-write`.
    allow_write: bool,
    /// `--files`.
    files: bool,
    /// Serializes `PUT /v1/pipeline` and the writes of the project files.
    write_lock: Arc<tokio::sync::Mutex<()>>,
    /// Cancelled when the server is told to stop: an upload in progress ends at once.
    stopping: CancelToken,
    /// The runs started by this process.
    runs: runs::Runs,
    /// Alert signals to the scheduler: `None` without `--triggers`.
    signals: Option<tokio::sync::watch::Sender<()>>,
}

/// The one error type of the API: `{"error": {"code", "message", "details"}}` (ADR-0014 D3).
pub(crate) struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    details: Vec<ValidateError>,
}

impl ApiError {
    pub(crate) fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            details: Vec::new(),
        }
    }

    /// `422 pipeline_invalid` with the validation errors as `details`.
    fn invalid(details: Vec<ValidateError>) -> Self {
        let mut e = Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "pipeline_invalid",
            "the pipeline is invalid",
        );
        e.details = details;
        e
    }

    fn internal(e: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", e.to_string())
    }
}

/// The body of every error response.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct ErrorDetail {
    /// Stable machine-readable code (`pipeline_invalid`, `run_not_found`, …).
    code: &'static str,
    /// Validation errors of a `pipeline_invalid`; empty otherwise.
    details: Vec<ValidateError>,
    message: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorBody {
            error: ErrorDetail {
                code: self.code,
                details: self.details,
                message: self.message,
            },
        };
        let mut r = (self.status, Json(body)).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            r.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        r
    }
}

/// Runs the API until Ctrl-C / SIGTERM, then cancels the active run and waits for it.
pub(crate) fn api(file: &Path, args: &Args) -> anyhow::Result<()> {
    for o in &args.cors_origins {
        anyhow::ensure!(
            !(o.is_empty() || o == "null" || o.contains('*') || o.ends_with('/'))
                && !o.contains(char::is_whitespace),
            "--cors-origin `{o}` is not allowed: give an exact origin like `http://localhost:5173` \
             (no `*`, `null`, spaces or trailing `/`)"
        );
    }
    let static_dir = match &args.static_dir {
        Some(d) => {
            let c = d
                .canonicalize()
                .with_context(|| format!("--static-dir {}", d.display()))?;
            anyhow::ensure!(
                c.is_dir(),
                "--static-dir {} is not a directory",
                d.display()
            );
            Some(c)
        }
        None => None,
    };
    let (token, generated) = match &args.token_secret {
        Some(name) => {
            let secret = EnvSecretProvider.get(name)?;
            anyhow::ensure!(
                !secret.expose().trim().is_empty(),
                "token secret `{name}` is empty"
            );
            (Digest::hash(secret.expose().as_bytes()), None)
        }
        None => {
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes)
                .map_err(|e| anyhow::anyhow!("cannot generate the token: {e}"))?;
            let t = format!("{:032x}", u128::from_ne_bytes(bytes));
            (Digest::hash(t.as_bytes()), Some(t))
        }
    };
    // Held until the process ends: a second scheduler would run every fire twice.
    let _scheduler_lock = if args.triggers {
        triggers::lock(file)?
    } else {
        triggers::warn_unused(file);
        None
    };
    let host = args.host.trim_start_matches('[').trim_end_matches(']');
    let ip = host.parse::<IpAddr>().ok();
    if !ip.map_or(host.eq_ignore_ascii_case("localhost"), |ip| {
        ip.is_loopback()
    }) {
        let only = if ip.is_some_and(|ip| ip.is_unspecified()) {
            "; only IP addresses or `localhost` are accepted in the Host header"
        } else {
            ""
        };
        eprintln!(
            "warning: the API listens on non-loopback host `{host}`: anyone who reaches it and has \
             the token controls the pipeline; there is no TLS{only}"
        );
    }
    let rt = tokio::runtime::Runtime::new().context("cannot start tokio runtime")?;
    let res = rt.block_on(async {
        let shutdown = shutdown_signal().context("cannot install signal handlers")?;
        let listener = tokio::net::TcpListener::bind((host, args.port))
            .await
            .with_context(|| format!("cannot bind {host}:{}", args.port))?;
        let local = listener.local_addr()?;
        println!("listening on http://{local}");
        if let Some(t) = generated {
            // The only place the token is ever written.
            println!("token: {t}");
        }
        let (signals, mut scheduler_signals) = tokio::sync::watch::channel(());
        let stop = CancelSource::new();
        let stopping = stop.token();
        let state = Arc::new(Api {
            file: file.to_owned(),
            token,
            host: host.to_owned(),
            local: local.ip(),
            cors_origins: args.cors_origins.clone(),
            static_dir,
            allow_write: args.allow_write,
            files: args.files,
            write_lock: Arc::default(),
            stopping: stopping.clone(),
            runs: runs::Runs::default(),
            signals: args.triggers.then_some(signals),
        });
        tokio::spawn(async move {
            shutdown.await;
            stop.cancel();
        });
        let stopped = stopping.clone();
        let server = axum::serve(listener, router(Arc::clone(&state)))
            .with_graceful_shutdown(async move { stopped.cancelled().await });
        // Graceful shutdown waits for the open event streams, which end with their run; a client
        // that stopped reading must not keep the process alive.
        let run_over = async {
            stopping.cancelled().await;
            state.runs.shutdown().await;
            tokio::time::sleep(SHUTDOWN_GRACE).await;
        };
        let res = tokio::select! {
            // Its end (at shutdown) is not the end of the server.
            () = async {
                triggers::run(&state, &mut scheduler_signals).await;
                std::future::pending().await
            }, if args.triggers => Ok(()),
            r = async { server.await } => r.context("server failed"),
            () = run_over => Ok(()),
        };
        state.runs.shutdown().await;
        res
    });
    // Not a plain drop: that waits without limit for blocking work (a stuck pipe or store read).
    rt.shutdown_timeout(SHUTDOWN_GRACE);
    res
}

fn router(state: Arc<Api>) -> Router {
    let writes: Router<Arc<Api>> = Router::new()
        .route("/v1/pipeline", put(pipeline_put))
        .route("/v1/models/{name}/versions", post(model_register))
        .route("/v1/models/{name}/versions/{n}/stage", post(model_stage))
        .route("/v1/deployments/{name}/stop", post(deployment_stop))
        .route("/v1/runs", post(runs::start))
        .route("/v1/runs/{id}/cancel", post(runs::cancel));
    let writes = writes.route_layer(from_fn_with_state(state.allow_write, require_write));
    // `route_layer` covers the methods before it: only the writes need `--allow-write`.
    let files: Router<Arc<Api>> = Router::new().route("/v1/files", get(files::list)).route(
        "/v1/files/content",
        put(files::write)
            .delete(files::remove)
            .route_layer(from_fn_with_state(state.allow_write, require_write))
            .get(files::content),
    );
    // Outside `require_write`: `files_disabled` answers first.
    let files = files.route_layer(from_fn_with_state(state.files, require_files));
    let routes: Router<Arc<Api>> = Router::new()
        .merge(writes)
        .merge(files)
        .route("/v1/health", get(health))
        .route("/v1/schema", get(schema))
        .route("/v1/schema/api", get(api_schema))
        .route("/v1/blocks", get(blocks))
        .route("/v1/pipeline", get(pipeline))
        .route("/v1/pipeline/validate", post(validate))
        .route("/v1/triggers", get(triggers::status))
        .route("/v1/triggers/alert", post(alert))
        .route("/v1/artifacts/{id}", get(artifact))
        .route("/v1/runs", get(runs_list))
        .route("/v1/runs/compare", get(runs_compare))
        .route("/v1/runs/{id}", get(run_show))
        .route("/v1/runs/{id}/events", get(runs::events))
        .route("/v1/models", get(models_list))
        .route("/v1/models/{name}", get(model_show))
        .route("/v1/deployments", get(deployments))
        .route("/v1/deployments/{name}/metrics", get(deployment_metrics))
        .route("/v1/secrets", get(secrets))
        .fallback(fallback)
        .method_not_allowed_fallback(|| async {
            let msg = "method not allowed on this endpoint";
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed", msg)
        });
    limit_body(routes.with_state(Arc::clone(&state)))
        .layer(from_fn_with_state(Arc::clone(&state), auth))
        .layer(from_fn_with_state(Arc::clone(&state), cors))
        .layer(from_fn_with_state(state, check_host))
}

/// The 1 MiB body limit: [`body_limit`] for a declared `Content-Length`, [`DefaultBodyLimit`]
/// for the extractors that read the body.
fn limit_body(routes: Router) -> Router {
    routes
        .layer(from_fn(body_limit))
        .layer(DefaultBodyLimit::max(MAX_BODY))
}

/// Unknown path: the static client (`GET`/`HEAD` outside `/v1`, with `--static-dir`) or `404`.
async fn fallback(State(api): State<Arc<Api>>, req: Request) -> Response {
    if let Some(root) = api.static_dir.clone().filter(|_| is_static(&api, &req)) {
        let path = req.uri().path().to_owned();
        return match blocking(move || static_file(&root, &path)).await {
            Ok(Some((ct, bytes))) => ([(header::CONTENT_TYPE, ct)], bytes).into_response(),
            Ok(None) => StatusCode::NOT_FOUND.into_response(),
            Err(e) => e.into_response(),
        };
    }
    ApiError::new(StatusCode::NOT_FOUND, "not_found", "no such endpoint").into_response()
}

/// Whether `req` is served from `--static-dir`, without token: `GET`/`HEAD` outside `/v1`.
fn is_static(api: &Api, req: &Request) -> bool {
    let p = req.uri().path();
    api.static_dir.is_some()
        && matches!(*req.method(), Method::GET | Method::HEAD)
        && p != "/v1"
        && !p.starts_with("/v1/")
}

/// Decodes `%XX` in a URL path; `None` if the result is not UTF-8.
fn percent_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let h = b.get(i + 1..i + 3)?;
            if !h.iter().all(u8::is_ascii_hexdigit) {
                return None;
            }
            out.push(u8::from_str_radix(std::str::from_utf8(h).ok()?, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The file of URL `path` under canonical `root` and its `Content-Type`: a missing file or a
/// directory falls back to `index.html`; `None` for a path that leaves `root` or no `index.html`.
fn static_file(root: &Path, path: &str) -> Option<(&'static str, Vec<u8>)> {
    let rel = percent_decode(path)?;
    let rel = Path::new(rel.trim_start_matches('/'));
    if !rel
        .components()
        .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }
    let full = root.join(rel);
    // The first existing ancestor decides: anything resolving outside `root` (a symlink to an
    // outside directory included, existing target or not) is a 404.
    let real = full
        .ancestors()
        .find_map(|a| a.canonicalize().ok().map(|c| (a, c)))?;
    if !real.1.starts_with(root) {
        return None;
    }
    let file = if real.0 == full && real.1.is_file() {
        real.1
    } else {
        let index = root.join("index.html").canonicalize().ok()?;
        (index.starts_with(root) && index.is_file()).then_some(index)?
    };
    let ext = file
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    // ponytail: small table; an unknown extension is octet-stream, add on request.
    let ct = match ext.as_str() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "wasm" => "application/wasm",
        "txt" => "text/plain; charset=utf-8",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    };
    Some((ct, std::fs::read(file).ok()?))
}

/// `GET /v1/health`.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct HealthReport {
    status: &'static str,
    version: &'static str,
}

async fn health() -> Json<HealthReport> {
    Json(HealthReport {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
    })
}

/// Runs blocking work (files, registry, store) off the async runtime.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(ApiError::internal)
}

/// The bytes of the pipeline file: `404 pipeline_not_found` if it does not exist.
fn read_pipeline(file: &Path) -> Result<Vec<u8>, ApiError> {
    std::fs::read(file).map_err(|e| {
        let msg = format!("{}: {e}", file.display());
        if e.kind() == std::io::ErrorKind::NotFound {
            ApiError::new(StatusCode::NOT_FOUND, "pipeline_not_found", msg)
        } else {
            ApiError::internal(msg)
        }
    })
}

/// `${env:NAME}` lookup of the API: never a `MALLOPS_SECRET_*` variable (case-insensitive, like
/// `run`'s `used_env`), and with `allowed` only those names.
fn env_lookup(allowed: Option<&BTreeSet<String>>) -> impl Fn(&str) -> Option<String> {
    move |n| {
        let secret = n.to_ascii_uppercase().starts_with("MALLOPS_SECRET_");
        if secret || allowed.is_some_and(|a| !a.contains(n)) {
            return None;
        }
        std::env::var(n).ok()
    }
}

/// The `${env:NAME}` names the pipeline file reads (none if it does not parse).
fn file_env_names(file: &Path) -> BTreeSet<String> {
    std::fs::read(file).map_or_else(|_| BTreeSet::new(), |b| env_names_of(&b))
}

/// The `${env:NAME}` names in `bytes`, the content of a pipeline file.
fn env_names_of(bytes: &[u8]) -> BTreeSet<String> {
    let names = RefCell::new(BTreeSet::new());
    let record = |n: &str| {
        names.borrow_mut().insert(n.to_owned());
        Some(format!("${{env:{n}}}"))
    };
    let cfg = PipelineConfig::from_yaml_str(&String::from_utf8_lossy(bytes), "", &record);
    let mut names = names.into_inner();
    // The lookup is never called for a secret of a block outside `build`: read them as written.
    if let Ok(cfg) = cfg {
        cfg.blocks
            .values()
            .for_each(|b| crate::run::env_refs(&b.with, &mut names));
    }
    names
}

/// Validates `src`, a new text of `file`, whose `${env:…}` names are `allowed`. It must not name
/// any other variable, not even in a block that is not used (ADR-0024 D14): that block could be
/// used by a later write, when the name is already in the file.
fn check_text(file: &Path, src: &str, allowed: &BTreeSet<String>) -> ValidateReport {
    let loaded = checked(load_str(src, file, &env_lookup(Some(allowed))));
    report(loaded.and_then(|p| {
        let added: Vec<_> = env_names_of(src.as_bytes())
            .difference(allowed)
            .map(|n| ValidateError {
                path: String::new(),
                message: format!(
                    "`${{env:{n}}}` is not in the pipeline file: the API cannot add it"
                ),
            })
            .collect();
        if added.is_empty() { Ok(p) } else { Err(added) }
    }))
}

/// `GET /v1/schema`: the JSON Schema of `mallops.yaml`, with the backends this CLI supports.
async fn schema() -> Json<Value> {
    Json(crate::run::pipeline_schema())
}

/// `GET /v1/schema/api`: the JSON Schema of every response (ADR-0014 D7), no runtime data.
async fn api_schema() -> Json<Value> {
    Json(api_schema_doc())
}

fn api_schema_doc() -> Value {
    let mut g = schemars::SchemaGenerator::default();
    let ep = |method: &str, path: &str, response: schemars::Schema| json!({ "method": method, "path": path, "response": response });
    let endpoints = vec![
        ep("GET", "/v1/health", g.subschema_for::<HealthReport>()),
        ep(
            "GET",
            "/v1/schema",
            schemars::json_schema!({ "description": "JSON Schema of mallops.yaml: the core schema, refined by the CLI with the store kinds and lineage sinks it supports" }),
        ),
        ep(
            "GET",
            "/v1/schema/api",
            schemars::json_schema!({ "description": "This document" }),
        ),
        ep("GET", "/v1/blocks", g.subschema_for::<Vec<BlockReport>>()),
        ep("GET", "/v1/pipeline", g.subschema_for::<PipelineReport>()),
        ep(
            "POST",
            "/v1/pipeline/validate",
            g.subschema_for::<ValidateReport>(),
        ),
        ep("GET", "/v1/artifacts/{id}", g.subschema_for::<Artifact>()),
        ep("GET", "/v1/runs", g.subschema_for::<Vec<RunRow>>()),
        ep(
            "GET",
            "/v1/runs/compare",
            g.subschema_for::<CompareReport>(),
        ),
        ep("GET", "/v1/runs/{id}", g.subschema_for::<RunRow>()),
        ep("GET", "/v1/models", g.subschema_for::<ModelsListReport>()),
        ep("GET", "/v1/models/{name}", g.subschema_for::<ModelReport>()),
        ep("GET", "/v1/deployments", g.subschema_for::<DeployReport>()),
        ep(
            "GET",
            "/v1/deployments/{name}/metrics",
            g.subschema_for::<DeploymentMetrics>(),
        ),
        ep("GET", "/v1/secrets", g.subschema_for::<Vec<SecretRow>>()),
        ep(
            "GET",
            "/v1/files",
            g.subschema_for::<files::FileListReport>(),
        ),
        ep(
            "GET",
            "/v1/files/content",
            g.subschema_for::<files::FileContentReport>(),
        ),
        ep(
            "PUT",
            "/v1/files/content",
            g.subschema_for::<files::FileWriteReport>(),
        ),
        ep(
            "DELETE",
            "/v1/files/content",
            schemars::json_schema!({ "description": "`204`, no body" }),
        ),
        ep("PUT", "/v1/pipeline", g.subschema_for::<PipelineReport>()),
        ep(
            "POST",
            "/v1/models/{name}/versions",
            g.subschema_for::<VersionCreated>(),
        ),
        ep(
            "POST",
            "/v1/models/{name}/versions/{n}/stage",
            g.subschema_for::<ModelReport>(),
        ),
        ep(
            "POST",
            "/v1/deployments/{name}/stop",
            g.subschema_for::<StopReport>(),
        ),
        ep("POST", "/v1/runs", g.subschema_for::<runs::RunRef>()),
        ep(
            "GET",
            "/v1/triggers",
            g.subschema_for::<triggers::TriggersReport>(),
        ),
        ep(
            "POST",
            "/v1/triggers/alert",
            g.subschema_for::<AlertReport>(),
        ),
        ep(
            "GET",
            "/v1/runs/{id}/events",
            g.subschema_for::<runs::RunEvent>(),
        ),
        ep(
            "POST",
            "/v1/runs/{id}/cancel",
            g.subschema_for::<runs::RunRef>(),
        ),
    ];
    let error = g.subschema_for::<ErrorBody>();
    json!({
        "version": "v1",
        "endpoints": endpoints,
        "error": error,
        "$defs": g.take_definitions(true),
    })
}

/// `GET /v1/blocks`: the document of `blocks list --json`.
async fn blocks() -> Result<Json<Vec<BlockReport>>, ApiError> {
    // No I/O: the registry is built in memory.
    let reg = crate::registry().map_err(ApiError::internal)?;
    Ok(Json(blocks_report(&reg.list())))
}

/// `GET /v1/pipeline`.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct PipelineReport {
    /// The file as written (`${env:…}`/`${secret:…}` literal).
    source: String,
    /// BLAKE3 of the file bytes.
    hash: String,
    valid: bool,
    /// The `graph --format json` document; `null` when invalid.
    graph: Option<GraphReport>,
    errors: Vec<ValidateError>,
}

/// `GET /v1/pipeline`: the file plus its hash, validity, graph and errors. `200` even when
/// invalid (an editor needs the text to fix it).
async fn pipeline(State(api): State<Arc<Api>>) -> Result<Json<PipelineReport>, ApiError> {
    let file = api.file.clone();
    blocking(move || Ok(Json(pipeline_report(&file, &read_pipeline(&file)?)))).await?
}

/// The [`PipelineReport`] of `bytes`, the content of `file`.
fn pipeline_report(file: &Path, bytes: &[u8]) -> PipelineReport {
    let source = String::from_utf8_lossy(bytes).into_owned();
    let (graph, errors) = match checked(load_str(&source, file, &env_lookup(None))) {
        Ok(p) => (Some(graph_report(&p)), Vec::new()),
        Err(errors) => (None, errors),
    };
    PipelineReport {
        source,
        hash: Digest::hash(bytes).to_hex(),
        valid: graph.is_some(),
        graph,
        errors,
    }
}

/// `400 if_match_required`: a write without the precondition it needs.
fn if_match_required(msg: &str) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "if_match_required", msg)
}

/// The value of a precondition header, trimmed and without its quotes; `None` if missing or empty.
fn header_value(headers: &HeaderMap, name: header::HeaderName) -> Option<String> {
    let v = headers.get(name)?.to_str().ok()?.trim();
    let v = v
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(v);
    (!v.is_empty()).then(|| v.to_owned())
}

/// `PUT /v1/pipeline`: replaces the file with the body if `If-Match` is its current hash and the
/// body is valid (like `POST /v1/pipeline/validate`); the file is replaced atomically or not
/// at all. Answers with the new [`PipelineReport`].
async fn pipeline_put(
    State(api): State<Arc<Api>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<PipelineReport>, ApiError> {
    let want = header_value(&headers, header::IF_MATCH).ok_or_else(|| {
        let msg = "`If-Match` is required: the `hash` of `GET /v1/pipeline`";
        if_match_required(msg)
    })?;
    // ponytail: external edits between the hash check and the rename are not covered; upgrade: flock
    // The guard moves into the blocking task: a dropped request cannot release it mid-write.
    let guard = Arc::clone(&api.write_lock).lock_owned().await;
    let file = api.file.clone();
    blocking(move || {
        let _guard = guard;
        let current = read_pipeline(&file)?;
        if Digest::hash(&current).to_hex() != want {
            let msg = "the pipeline file changed: reload it and retry";
            return Err(ApiError::new(StatusCode::CONFLICT, "pipeline_changed", msg));
        }
        let src = std::str::from_utf8(&body).map_err(|_| {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "pipeline_invalid",
                "the body is not UTF-8",
            )
        })?;
        let rep = check_text(&file, src, &env_names_of(&current));
        if !rep.valid {
            return Err(ApiError::invalid(rep.errors));
        }
        write_atomic(&file, &body)
            .map_err(|e| ApiError::internal(format!("{}: {e}", file.display())))?;
        Ok(Json(pipeline_report(&file, &body)))
    })
    .await?
}

/// A hidden, random temporary file; what is still at its path when dropped is removed.
struct TempFile {
    // Before `path`: closed before the removal (Windows).
    file: std::fs::File,
    path: TempPath,
}

/// Removes the path when dropped.
struct TempPath(PathBuf);

impl Drop for TempPath {
    fn drop(&mut self) {
        // Already gone once renamed.
        let _ = std::fs::remove_file(&self.0);
    }
}

impl TempFile {
    fn create_in(dir: &Path) -> std::io::Result<Self> {
        // Hidden, so never served, and random: an orphan of a crash blocks no later write.
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).map_err(|e| std::io::Error::other(e.to_string()))?;
        let path = dir.join(format!(".mallops-{:032x}.tmp", u128::from_ne_bytes(random)));
        // `create_new`: never follows or truncates what is already there, nor removes it on error.
        let file = std::fs::File::create_new(&path)?;
        Ok(Self {
            file,
            path: TempPath(path),
        })
    }

    /// Renames the file, already synced, to `to` on the same file system.
    fn persist(self, to: &Path) -> std::io::Result<()> {
        let Self { file, path } = self;
        drop(file); // Windows cannot rename an open file
        std::fs::rename(&path.0, to)?;
        // Persist the rename, like `LocalStore`.
        #[cfg(unix)]
        std::fs::File::open(
            to.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )
        .and_then(|d| d.sync_all())?;
        Ok(())
    }
}

/// Creates or replaces `file` with `bytes` through a [`TempFile`] in the same directory, keeping
/// the permissions of a replaced file on Unix.
fn write_atomic(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut tmp = TempFile::create_in(file.parent().unwrap_or(Path::new("")))?;
    // Unix only: on Windows a read-only temporary file could not be removed.
    #[cfg(unix)]
    match std::fs::metadata(file) {
        Ok(meta) => tmp.file.set_permissions(meta.permissions())?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    tmp.file.write_all(bytes)?;
    tmp.file.sync_all()?;
    tmp.persist(file)
}

/// `POST /v1/pipeline/validate`: validates the JSON or YAML body like `mallops validate`,
/// saving nothing. A body that is not UTF-8 fails the parse (`422`).
async fn validate(
    State(api): State<Arc<Api>>,
    body: Bytes,
) -> Result<Json<ValidateReport>, ApiError> {
    let file = api.file.clone();
    let rep = blocking(move || {
        let src = String::from_utf8_lossy(&body);
        // The body is client input: it may read only the variables the file already reads.
        check_text(&file, &src, &file_env_names(&file))
    })
    .await?;
    if rep.valid {
        Ok(Json(rep))
    } else {
        Err(ApiError::invalid(rep.errors))
    }
}

/// Answer of `POST /v1/triggers/alert`.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct AlertReport {
    /// The scheduler was told to start a run (`false` for a resolved alert).
    signalled: bool,
}

/// `POST /v1/triggers/alert` (ADR-0016): tells the scheduler to start a run, unless the body is
/// JSON with `status: "resolved"`. The rest of the body is ignored. Needs `--triggers` and
/// `triggers.alerts: true` (read at each request), not `--allow-write`.
async fn alert(
    State(api): State<Arc<Api>>,
    body: Bytes,
) -> Result<(StatusCode, Json<AlertReport>), ApiError> {
    let off = || {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "triggers_off",
            "alerts are off: needs `--triggers` and `triggers.alerts: true`",
        )
    };
    let Some(signals) = &api.signals else {
        return Err(off());
    };
    let file = api.file.clone();
    let enabled = blocking(move || load_config(&file, true))
        .await??
        .triggers
        .is_some_and(|t| t.alerts);
    if !enabled {
        return Err(off());
    }
    let resolved = serde_json::from_slice::<Value>(&body)
        .is_ok_and(|v| v.get("status").and_then(Value::as_str) == Some("resolved"));
    if !resolved {
        signals.send_replace(());
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(AlertReport {
            signalled: !resolved,
        }),
    ))
}

/// `GET /v1/artifacts/{id}`: id and manifest (parents included), never the payload.
async fn artifact(
    State(api): State<Arc<Api>>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Artifact>, ApiError> {
    let Ok(id) = id.parse::<ArtifactId>() else {
        let msg = format!("invalid artifact id `{id}`");
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_artifact_id",
            msg,
        ));
    };
    let file = api.file.clone();
    let store = blocking(move || {
        let src = String::from_utf8_lossy(&read_pipeline(&file)?).into_owned();
        let p = checked(load_str(&src, &file, &env_lookup(None))).map_err(ApiError::invalid)?;
        let base = base_dir(&file);
        // A local store that does not exist has no artifacts: never created here.
        open_existing_store(base, p.config()).map_err(|e| {
            if p.config().store.kind == "local" && !base.join(&p.config().store.path).exists() {
                not_found(&id, "no store")
            } else {
                ApiError::internal(e)
            }
        })
    })
    .await??;
    match store.get(&id).await {
        Ok(Some(a)) => Ok(Json(a)),
        Ok(None) => Err(not_found(&id, "no such artifact")),
        Err(e) => Err(ApiError::internal(e)),
    }
}

/// The config of the pipeline file for the registry endpoints, `${env:…}` read through
/// [`env_lookup`]. With `literal_env` (runs) an unset variable stays `${env:NAME}`, like the
/// CLI's `runs`; otherwise it is a `422 pipeline_invalid`. Never validated as a DAG, like the CLI.
fn load_config(file: &Path, literal_env: bool) -> Result<PipelineConfig, ApiError> {
    let src = String::from_utf8_lossy(&read_pipeline(file)?).into_owned();
    let lookup = env_lookup(None);
    let env = |n: &str| match lookup(n) {
        None if literal_env => Some(format!("${{env:{n}}}")),
        v => v,
    };
    PipelineConfig::from_yaml_str(&src, &file.display().to_string(), &env)
        .map_err(|e| unprocessable("pipeline_invalid", e))
}

/// `422` with `code`, for a config the registry endpoints cannot serve.
fn unprocessable(code: &'static str, e: impl std::fmt::Display) -> ApiError {
    ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, code, e.to_string())
}

/// The store of `cfg`: `None` if it is a local store that does not exist (never created here).
fn open_read_store(
    file: &Path,
    cfg: &PipelineConfig,
) -> Result<Option<Arc<dyn ArtifactStore>>, ApiError> {
    parse_store_kind(&cfg.store.kind).map_err(|e| unprocessable("pipeline_invalid", e))?;
    let base = base_dir(file);
    if cfg.store.kind == "local" && !base.join(&cfg.store.path).exists() {
        return Ok(None);
    }
    open_existing_store(base, cfg)
        .map(Some)
        .map_err(ApiError::internal)
}

/// Runs the future of an async store read on the blocking pool (the lineage sink is read with
/// blocking I/O).
async fn blocking_async<T: Send + 'static>(
    f: impl Future<Output = Result<T, ApiError>> + Send + 'static,
) -> Result<T, ApiError> {
    let h = tokio::runtime::Handle::current();
    blocking(move || h.block_on(f)).await?
}

/// Store and runs of the lineage; `None` if there is no store (no runs).
async fn load_all_runs(
    file: PathBuf,
) -> Result<Option<(Arc<dyn ArtifactStore>, Vec<Run>)>, ApiError> {
    blocking_async(async move {
        let cfg = load_config(&file, true)?;
        require_persistent(&cfg, "runs").map_err(|e| unprocessable("store_not_persistent", e))?;
        let source =
            events_source(&cfg, "runs").map_err(|e| unprocessable("lineage_not_configured", e))?;
        let Some(store) = open_read_store(&file, &cfg)? else {
            return Ok(None);
        };
        let src = source.map(|p| base_dir(&file).join(p));
        let (all, _) = load_runs(&*store, src.as_deref(), false)
            .await
            .map_err(ApiError::internal)?;
        Ok(Some((store, all)))
    })
    .await
}

fn run_not_found(id: &str) -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "run_not_found",
        format!("run not found: {id}"),
    )
}

/// `GET /v1/runs`: the document of `runs list --json`.
async fn runs_list(State(api): State<Arc<Api>>) -> Result<Json<Vec<RunRow>>, ApiError> {
    let Some((store, all)) = load_all_runs(api.file.clone()).await? else {
        return Ok(Json(Vec::new()));
    };
    Ok(Json(
        runs_report(&*store, &all)
            .await
            .map_err(ApiError::internal)?,
    ))
}

/// `GET /v1/runs/{id}`: the row of that run in `runs list --json`.
async fn run_show(
    State(api): State<Arc<Api>>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<RunRow>, ApiError> {
    let Some((store, all)) = load_all_runs(api.file.clone()).await? else {
        return Err(run_not_found(&id));
    };
    let run = all
        .iter()
        .find(|r| r.id == id)
        .ok_or_else(|| run_not_found(&id))?;
    let mut rows = runs_report(&*store, std::slice::from_ref(run))
        .await
        .map_err(ApiError::internal)?;
    Ok(Json(rows.remove(0)))
}

/// `GET /v1/runs/compare?a=&b=`: the document of `runs compare A B --json`.
async fn runs_compare(
    State(api): State<Arc<Api>>,
    RawQuery(q): RawQuery,
) -> Result<Json<CompareReport>, ApiError> {
    let get = |k: &str| {
        // ponytail: no percent-decoding, run ids are plain ULIDs; add if ids ever need it
        let q = q.as_deref().unwrap_or_default();
        q.split('&')
            .filter_map(|kv| kv.split_once('='))
            .find_map(|(n, v)| (n == k && !v.is_empty()).then_some(v))
            .ok_or_else(|| {
                ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "missing_parameter",
                    format!("query parameter `{k}` is required"),
                )
            })
    };
    let (a, b) = (get("a")?, get("b")?);
    let Some((store, all)) = load_all_runs(api.file.clone()).await? else {
        return Err(run_not_found(a));
    };
    if let Some(id) = [a, b]
        .into_iter()
        .find(|id| all.iter().all(|r| r.id != **id))
    {
        return Err(run_not_found(id));
    }
    Ok(Json(
        compare_report(&*store, &all, a, b)
            .await
            .map_err(ApiError::internal)?,
    ))
}

/// Config and store of the model registry; the store is `None` if there is none (no models).
async fn open_models_cfg(
    file: PathBuf,
) -> Result<(PipelineConfig, Option<Arc<dyn ArtifactStore>>), ApiError> {
    blocking(move || {
        let cfg = load_config(&file, false)?;
        check_backends(&cfg).map_err(|e| unprocessable("pipeline_invalid", e))?;
        require_persistent(&cfg, "the model registry")
            .map_err(|e| unprocessable("store_not_persistent", e))?;
        let store = open_read_store(&file, &cfg)?;
        Ok((cfg, store))
    })
    .await?
}

/// Store of the model registry; `None` if there is no store (no models).
async fn open_models(file: PathBuf) -> Result<Option<Arc<dyn ArtifactStore>>, ApiError> {
    Ok(open_models_cfg(file).await?.1)
}

/// `400 invalid_model_name` unless `name` is a valid model name.
fn check_model_name(name: &str) -> Result<(), ApiError> {
    mallops_core::models::validate_name(name)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, "invalid_model_name", e.to_string()))
}

fn model_not_found(name: &str) -> ApiError {
    let msg = format!("model `{name}` not found");
    ApiError::new(StatusCode::NOT_FOUND, "model_not_found", msg)
}

/// `400` with `code` for a malformed request.
fn bad(code: &'static str, e: &dyn std::fmt::Display) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, code, e.to_string())
}

/// The JSON of a body whose fields are all optional: an empty one is the default.
fn optional_body<T: Default + serde::de::DeserializeOwned>(body: &Bytes) -> Result<T, ApiError> {
    if body.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|e| bad("invalid_body", &e))
}

/// `POST /v1/models/{name}/versions` body; every field is optional like the flags of
/// `models register`.
#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RegisterBody {
    /// Package artifact id (default: the pipeline's package in the latest successful run:
    /// `inference.package`, or `serve.package` in the form of 0.2).
    package: Option<String>,
    /// Run that produced the package (default: the latest run, if it has the package).
    run: Option<String>,
}

/// `POST /v1/models/{name}/versions`.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct VersionCreated {
    name: String,
    /// The new version number.
    version: u64,
    package: String,
    /// Omitted when the producing run is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<String>,
}

/// `POST /v1/models/{name}/versions`: `models register`, `201` with the new version.
async fn model_register(
    State(api): State<Arc<Api>>,
    UrlPath(name): UrlPath<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<VersionCreated>), ApiError> {
    check_model_name(&name)?;
    let req: RegisterBody = optional_body(&body)?;
    let package = req
        .package
        .map(|s| s.parse::<ArtifactId>())
        .transpose()
        .map_err(|e| bad("invalid_artifact_id", &e))?;
    let run = req
        .run
        .map(|s| s.parse::<RunId>())
        .transpose()
        .map_err(|e| bad("invalid_run_id", &e))?;
    let (cfg, store) = open_models_cfg(api.file.clone()).await?;
    let Some(store) = store else {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "package_not_found",
            "no store: there is no package to register",
        ));
    };
    let (version, package, run) = register_model(&*store, &cfg, &name, package, run)
        .await
        .map_err(register_error)?;
    Ok((
        StatusCode::CREATED,
        Json(VersionCreated {
            name,
            version,
            package: package.to_string(),
            run: run.map(|r| r.to_string()),
        }),
    ))
}

/// The API error of a failed register.
fn register_error(e: anyhow::Error) -> ApiError {
    use mallops_core::Error;
    match e.downcast_ref::<Error>() {
        Some(Error::Conflict(m)) => ApiError::new(StatusCode::CONFLICT, "version_exists", m),
        Some(Error::Config(m)) => ApiError::new(StatusCode::NOT_FOUND, "package_not_found", m),
        Some(_) => ApiError::internal(e),
        // No `package` given and none to default to (no section, no run, no pointer).
        None if e.is::<Unresolved>() => unprocessable("package_unresolved", e),
        None => ApiError::internal(format!("{e:#}")),
    }
}

/// `POST /v1/models/{name}/versions/{n}/stage` body.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StageBody {
    /// `staging`, `production` or `archived`.
    stage: String,
}

/// `POST /v1/models/{name}/versions/{n}/stage`: `models promote`, answers with the model.
async fn model_stage(
    State(api): State<Arc<Api>>,
    UrlPath((name, n)): UrlPath<(String, String)>,
    body: Bytes,
) -> Result<Json<ModelReport>, ApiError> {
    check_model_name(&name)?;
    let version = n
        .parse::<u64>()
        .map_err(|_| bad("invalid_version", &format!("invalid version `{n}`")))?;
    let req: StageBody = serde_json::from_slice(&body).map_err(|e| bad("invalid_body", &e))?;
    let stage: ModelStage = req.stage.parse().map_err(|e| bad("invalid_stage", &e))?;
    let Some(store) = open_models(api.file.clone()).await? else {
        return Err(model_not_found(&name));
    };
    mallops_core::models::promote(&*store, &name, version, stage)
        .await
        .map_err(|e| match e {
            mallops_core::Error::Config(m) => {
                ApiError::new(StatusCode::NOT_FOUND, "version_not_found", m)
            }
            e => ApiError::internal(e),
        })?;
    let model = show_report(&*store, &name)
        .await
        .map_err(ApiError::internal)?;
    model.map(Json).ok_or_else(|| model_not_found(&name))
}

/// `POST /v1/deployments/{name}/stop`.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct StopReport {
    name: String,
    /// What was done (the output of `deploy stop`).
    note: String,
}

/// `POST /v1/deployments/{name}/stop`: `deploy stop`.
async fn deployment_stop(
    State(api): State<Arc<Api>>,
    UrlPath(name): UrlPath<String>,
) -> Result<Json<StopReport>, ApiError> {
    let dir = state_dir(&api.file).map_err(ApiError::internal)?;
    let n = name.clone();
    match blocking_async(async move { Ok(mallops_std::deploy::stop(&dir, &n).await) }).await? {
        Ok(note) => Ok(Json(StopReport { name, note })),
        // ponytail: `stop` reports a bad name and a missing record both as `Config`; the
        // name rule is repeated here. Upgrade: a typed error in mallops-std.
        Err(mallops_core::Error::Config(m)) => {
            let valid = !name.is_empty()
                && name.len() <= 63
                && name.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'
                });
            Err(if valid {
                ApiError::new(StatusCode::NOT_FOUND, "deployment_not_found", m)
            } else {
                ApiError::new(StatusCode::BAD_REQUEST, "invalid_deployment_name", m)
            })
        }
        Err(e) => Err(ApiError::internal(e)),
    }
}

/// `GET /v1/models`: the document of `models list --json`.
async fn models_list(State(api): State<Arc<Api>>) -> Result<Json<ModelsListReport>, ApiError> {
    let Some(store) = open_models(api.file.clone()).await? else {
        return Ok(Json(ModelsListReport::default()));
    };
    Ok(Json(
        models_report(&*store).await.map_err(ApiError::internal)?,
    ))
}

/// `GET /v1/models/{name}`: the document of `models show NAME --json`.
async fn model_show(
    State(api): State<Arc<Api>>,
    UrlPath(name): UrlPath<String>,
) -> Result<Json<ModelReport>, ApiError> {
    check_model_name(&name)?;
    let Some(store) = open_models(api.file.clone()).await? else {
        return Err(model_not_found(&name));
    };
    let model = show_report(&*store, &name)
        .await
        .map_err(ApiError::internal)?;
    model.map(Json).ok_or_else(|| model_not_found(&name))
}

/// `GET /v1/deployments`: the document of `deploy list --json` (reads the state directory, not
/// the pipeline file).
async fn deployments(State(api): State<Arc<Api>>) -> Result<Json<DeployReport>, ApiError> {
    let file = api.file.clone();
    blocking_async(async move {
        let dir = state_dir(&file).map_err(ApiError::internal)?;
        deploy_report(&dir).await.map_err(ApiError::internal)
    })
    .await
    .map(Json)
}

/// `GET /v1/deployments/{name}/metrics`: asks the deployed server, with its own token secret
/// (ADR-0021).
async fn deployment_metrics(
    State(api): State<Arc<Api>>,
    UrlPath(name): UrlPath<String>,
) -> Result<Json<DeploymentMetrics>, ApiError> {
    let file = api.file.clone();
    blocking_async(async move {
        let dir = state_dir(&file).map_err(ApiError::internal)?;
        mallops_std::deploy::metrics(&dir, &name, &EnvSecretProvider)
            .await
            .map_err(metrics_error)
    })
    .await
    .map(Json)
}

fn metrics_error(e: MetricsError) -> ApiError {
    let (status, code) = match &e {
        MetricsError::InvalidName => (StatusCode::BAD_REQUEST, "invalid_deployment_name"),
        MetricsError::NotFound => (StatusCode::NOT_FOUND, "deployment_not_found"),
        MetricsError::MetricsUnavailable => (StatusCode::CONFLICT, "metrics_unavailable"),
        MetricsError::NotRunning => (StatusCode::CONFLICT, "not_running"),
        MetricsError::SecretMissing { .. } => (StatusCode::CONFLICT, "secret_missing"),
        // Never 401: that would mean the token of this API.
        MetricsError::TokenRejected => (StatusCode::CONFLICT, "token_rejected"),
        MetricsError::BadResponse { .. } => (StatusCode::BAD_GATEWAY, "bad_server_response"),
        _ => return ApiError::internal(e),
    };
    ApiError::new(status, code, e.to_string())
}

/// One secret the pipeline refers to (`GET /v1/secrets`). Never a value, a length or a hash.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct SecretRow {
    /// Secret name (`TOK` for `${secret:TOK}`).
    name: String,
    /// Whether the provider has a non-empty value (`MALLOPS_SECRET_<NAME>`).
    set: bool,
    /// Dotted config paths that use it (array indexes as `.0`), sorted.
    used_by: Vec<String>,
}

/// `with` fields whose value is a secret NAME (string) or a list of names (`secrets`).
// ponytail: fixed field list; upgrade: blocks declare their secret fields (needs an ADR)
const SECRET_NAME_FIELDS: [&str; 7] = [
    "auth_secret",
    "auth_token_secret",
    "api_key_secret",
    "token_secret",
    "password_secret",
    "key_secret",
    "secrets",
];

type Refs = BTreeMap<String, BTreeSet<String>>;

/// Records that `path` uses the secret `name`, if it is a valid name.
fn add(refs: &mut Refs, name: &str, path: &str) {
    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        refs.entry(name.to_owned())
            .or_default()
            .insert(path.to_owned());
    }
}

/// The secrets the `with` of `path` refers to: `${secret:…}` and [`SECRET_NAME_FIELDS`] at any
/// depth.
fn collect_with(v: &Value, path: &str, refs: &mut Refs) {
    match v {
        Value::String(s) => {
            for part in s.split("${secret:").skip(1) {
                if let Some((name, _)) = part.split_once('}') {
                    add(refs, name, path);
                }
            }
        }
        Value::Array(a) => {
            for (i, x) in a.iter().enumerate() {
                collect_with(x, &format!("{path}.{i}"), refs);
            }
        }
        Value::Object(m) => {
            for (k, x) in m {
                let at = format!("{path}.{k}");
                if SECRET_NAME_FIELDS.contains(&k.as_str()) {
                    match x {
                        Value::String(s) => add(refs, s, &at),
                        Value::Array(a) => {
                            for (i, item) in a.iter().enumerate() {
                                add(refs, item.as_str().unwrap_or(""), &format!("{at}.{i}"));
                            }
                        }
                        _ => {}
                    }
                }
                collect_with(x, &at, refs);
            }
        }
        _ => {}
    }
}

/// The rows of `GET /v1/secrets` for `cfg`, sorted by name; `is_set` says whether a name has a
/// non-empty value.
fn secrets_report(cfg: &PipelineConfig, is_set: impl Fn(&str) -> bool) -> Vec<SecretRow> {
    let mut refs = BTreeMap::new();
    for (id, b) in &cfg.blocks {
        collect_with(&b.with, &format!("blocks.{id}.with"), &mut refs);
    }
    if let LineageConfig::Sinks(sinks) = &cfg.lineage {
        for (i, s) in sinks.iter().enumerate() {
            collect_with(&s.with, &format!("lineage.{i}.with"), &mut refs);
        }
    }
    if let Some(conn) = cfg
        .serve
        .as_ref()
        .and_then(|s| s.mqtt.as_ref())
        .map(|m| &m.connection)
    {
        if let Some(name) = &conn.password_secret {
            add(&mut refs, name, "serve.mqtt.connection.password_secret");
        }
        if let Some(name) = conn.tls.as_ref().and_then(|t| t.key_secret.as_deref()) {
            add(&mut refs, name, "serve.mqtt.connection.tls.key_secret");
        }
    }
    refs.into_iter()
        .map(|(name, used)| SecretRow {
            set: is_set(&name),
            name,
            used_by: used.into_iter().collect(),
        })
        .collect()
}

/// `GET /v1/secrets`: names and status of the secrets the pipeline refers to, read from the
/// literal config (nothing is resolved); never a value (ADR-0007 D7, ADR-0014 D5).
async fn secrets(State(api): State<Arc<Api>>) -> Result<Json<Vec<SecretRow>>, ApiError> {
    let file = api.file.clone();
    blocking(move || {
        // The report depends only on the file: no variable is ever read, `${env:…}` stays literal.
        let bytes = read_pipeline(&file)?;
        let src = String::from_utf8_lossy(&bytes);
        let literal = |n: &str| Some(format!("${{env:{n}}}"));
        let cfg = PipelineConfig::from_yaml_str(&src, &file.display().to_string(), &literal)
            .map_err(|e| unprocessable("pipeline_invalid", e))?;
        let is_set = |n: &str| {
            EnvSecretProvider
                .get(n)
                .is_ok_and(|s| !s.expose().is_empty())
        };
        Ok(Json(secrets_report(&cfg, is_set)))
    })
    .await?
}

fn not_found(id: &ArtifactId, why: impl std::fmt::Display) -> ApiError {
    let msg = format!("artifact {id}: {why}");
    ApiError::new(StatusCode::NOT_FOUND, "artifact_not_found", msg)
}

/// `Host` allowlist against DNS rebinding: `400 host_not_allowed` otherwise.
async fn check_host(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    let ok = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|h| host_allowed(h, &api.host, api.local));
    if !ok {
        let msg = "Host header not allowed: use the bound host, localhost or a loopback address";
        return ApiError::new(StatusCode::BAD_REQUEST, "host_not_allowed", msg).into_response();
    }
    next.run(req).await
}

/// Whether `Host: value` may reach an API bound to `--host bind` at address `local`: a loopback
/// IP, the bound IP (any IP when bound to `0.0.0.0` / `::`: an IP literal cannot be rebound),
/// `localhost` or `bind`. Never `0.0.0.0` / `::`.
fn host_allowed(value: &str, bind: &str, local: IpAddr) -> bool {
    let Ok(a) = value.parse::<Authority>() else {
        return false;
    };
    let name = a.host();
    if a.as_str().contains('@') || (a.as_str().len() > name.len() && a.port_u16().is_none()) {
        return false;
    }
    match name
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
    {
        Ok(ip) => {
            let (ip, local) = (ip.to_canonical(), local.to_canonical());
            !ip.is_unspecified() && (ip.is_loopback() || ip == local || local.is_unspecified())
        }
        Err(_) => name.eq_ignore_ascii_case("localhost") || name.eq_ignore_ascii_case(bind),
    }
}

/// Exact-origin CORS: allowed origins get `Access-Control-Allow-Origin` and their preflight a
/// `204` without the token; other origins get no CORS header. Off without `--cors-origin`.
async fn cors(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    if api.cors_origins.is_empty() {
        return next.run(req).await;
    }
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .filter(|o| {
            api.cors_origins
                .iter()
                .any(|a| a.as_bytes() == o.as_bytes())
        })
        .cloned();
    let preflight = origin.is_some()
        && req.method() == Method::OPTIONS
        && req
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);
    let mut resp = if preflight {
        let mut r = StatusCode::NO_CONTENT.into_response();
        let h = r.headers_mut();
        let methods = HeaderValue::from_static("GET, POST, PUT, DELETE");
        h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, methods);
        let headers =
            HeaderValue::from_static("authorization, content-type, if-match, if-none-match");
        h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, headers);
        r
    } else {
        next.run(req).await
    };
    let h = resp.headers_mut();
    if let Some(origin) = origin {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    }
    h.append(header::VARY, HeaderValue::from_static("origin"));
    resp
}

/// `Authorization: Bearer <token>` on every request (scheme case-insensitive, RFC 7235).
async fn auth(State(api): State<Arc<Api>>, req: Request, next: Next) -> Response {
    if is_static(&api, &req) {
        return next.run(req).await;
    }
    let ok = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .is_some_and(|(scheme, t)| {
            // Constant time over the digests (`Digest`'s `==` stops at the first difference).
            let (got, want) = (Digest::hash(t.as_bytes()), api.token);
            let diff = got.as_bytes().iter().zip(want.as_bytes());
            scheme.eq_ignore_ascii_case("bearer") && diff.fold(0, |acc, (a, b)| acc | (a ^ b)) == 0
        });
    if !ok {
        let msg = "missing or invalid bearer token";
        return ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", msg).into_response();
    }
    next.run(req).await
}

/// Whether the declared `Content-Length` is over [`MAX_BODY`].
fn declares_too_much(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_BODY as u64)
}

/// `413 payload_too_large`.
fn payload_too_large() -> ApiError {
    let msg = format!("request body larger than {MAX_BODY} bytes");
    ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", msg)
}

/// `413` on a declared `Content-Length` over [`MAX_BODY`], also on routes that never read the
/// body, except on `PUT /v1/files/content`, which checks its own ([`files::write`]); the plain-text
/// `413` of [`DefaultBodyLimit`] becomes an [`ApiError`], one that is already JSON
/// (`file_too_large`) passes.
async fn body_limit(req: Request, next: Next) -> Response {
    if req.method() == Method::PUT && req.uri().path() == "/v1/files/content" {
        return next.run(req).await;
    }
    let resp = if declares_too_much(req.headers()) {
        None
    } else {
        Some(next.run(req).await)
    };
    match resp {
        Some(r)
            if r.status() != StatusCode::PAYLOAD_TOO_LARGE
                || r.headers()
                    .get(header::CONTENT_TYPE)
                    .is_some_and(|t| t == "application/json") =>
        {
            r
        }
        _ => payload_too_large().into_response(),
    }
}

/// `route_layer` for write endpoints: `403 write_disabled` unless `--allow-write`.
async fn require_write(State(allow): State<bool>, req: Request, next: Next) -> Response {
    if !allow {
        let msg = "write endpoints are disabled: start `mallops api` with `--allow-write`";
        return ApiError::new(StatusCode::FORBIDDEN, "write_disabled", msg).into_response();
    }
    next.run(req).await
}

/// `route_layer` for the project files: `403 files_disabled` unless `--files`.
async fn require_files(State(files): State<bool>, req: Request, next: Next) -> Response {
    if !files {
        let msg = "the project files are disabled: start `mallops api` with `--files`";
        return ApiError::new(StatusCode::FORBIDDEN, "files_disabled", msg).into_response();
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The routes of `router()` and the endpoints of `GET /v1/schema/api` are the same set.
    #[test]
    fn schema_lists_exactly_the_routes() {
        // The text of `router()` without whitespace: `.route("PATH",get(a).post(b))`, however rustfmt wraps it.
        let src: String = include_str!("api.rs")
            .split(".fallback(")
            .next()
            .unwrap()
            .rsplit("fn router(")
            .next()
            .unwrap()
            .split_whitespace()
            .collect();
        let routes: BTreeSet<(String, String)> = src
            .split(".route(\"")
            .skip(1)
            .flat_map(|r| {
                let (path, rest) = r.split_once("\",").unwrap();
                let rest = rest.split(';').next().unwrap();
                let rest = rest.strip_suffix(')').unwrap_or(rest);
                rest.split(").")
                    .filter(|m| !m.starts_with("route_layer("))
                    .map(|m| {
                        (
                            m.split_once('(').unwrap().0.to_ascii_uppercase(),
                            path.to_owned(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let doc = api_schema_doc();
        let endpoints = doc["endpoints"].as_array().unwrap();
        let listed: BTreeSet<(String, String)> = endpoints
            .iter()
            .map(|e| {
                (
                    e["method"].as_str().unwrap().into(),
                    e["path"].as_str().unwrap().into(),
                )
            })
            .collect();
        assert!(routes.len() > 10, "{routes:?}");
        assert_eq!(routes, listed);
        assert_eq!(listed.len(), endpoints.len(), "duplicate endpoints");
    }

    #[test]
    fn a_register_conflict_is_409_version_exists() {
        let e = register_error(mallops_core::Error::Conflict("taken".into()).into());
        assert_eq!((e.status, e.code), (StatusCode::CONFLICT, "version_exists"));
    }

    #[test]
    fn host_allowed_by_address() {
        let lo: IpAddr = "127.0.0.1".parse().unwrap();
        let any: IpAddr = "0.0.0.0".parse().unwrap();
        for ok in [
            "localhost:1",
            "127.0.0.2",
            "[0:0:0:0:0:0:0:1]:7",
            "[::ffff:127.0.0.1]",
        ] {
            assert!(host_allowed(ok, "127.0.0.1", lo), "{ok}");
        }
        for no in [
            "evil.test",
            "0.0.0.0",
            "[::]",
            "10.0.0.1",
            "u@localhost",
            "localhost:x",
            "",
        ] {
            assert!(!host_allowed(no, "127.0.0.1", lo), "{no}");
        }
        assert!(host_allowed("10.0.0.1:7700", "0.0.0.0", any));
        assert!(!host_allowed("0.0.0.0", "0.0.0.0", any));
        assert!(!host_allowed("box.lan", "0.0.0.0", any));
        assert!(host_allowed(
            "BOX.lan",
            "box.lan",
            "10.0.0.1".parse().unwrap()
        ));
    }

    /// Raw response to `req` from `app` on a real socket; the request is written from another
    /// thread so a server that answers before reading it all cannot block the test.
    fn call(app: Router, req: Vec<u8>) -> String {
        use std::io::{Read as _, Write as _};

        let rt = tokio::runtime::Runtime::new().unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(async move { axum::serve(listener, app).await });
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        let mut w = s.try_clone().unwrap();
        std::thread::spawn(move || {
            let _ = w.write_all(&req);
        });
        // A reset after the response (unread request bytes) is not an error here.
        let (mut res, mut buf) = (Vec::new(), [0; 4096]);
        while let Ok(n @ 1..) = s.read(&mut buf) {
            res.extend_from_slice(&buf[..n]);
        }
        String::from_utf8_lossy(&res).into_owned()
    }

    #[test]
    fn write_gate_needs_allow_write() {
        let post = |allow| {
            let app = Router::new().route(
                "/w",
                axum::routing::post(|| async { "done" })
                    .route_layer(from_fn_with_state(allow, require_write)),
            );
            let req =
                "POST /w HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            call(app, req.into())
        };
        let res = post(false);
        assert!(res.starts_with("HTTP/1.1 403 "), "{res}");
        assert!(res.contains(r#""code":"write_disabled""#), "{res}");
        let res = post(true);
        assert!(res.starts_with("HTTP/1.1 200 "), "{res}");
        assert!(res.ends_with("done"), "{res}");
    }

    #[test]
    fn chunked_body_over_the_limit_is_413() {
        let app = limit_body(Router::new().route(
            "/b",
            axum::routing::post(|b: axum::body::Bytes| async move { b.len().to_string() }),
        ));
        let mut req = format!(
            "POST /b HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
             {:x}\r\n",
            MAX_BODY + 1
        )
        .into_bytes();
        req.extend(std::iter::repeat_n(b'a', MAX_BODY + 1));
        req.extend(b"\r\n0\r\n\r\n");
        let res = call(app, req);
        assert!(res.starts_with("HTTP/1.1 413 "), "{res}");
        assert!(res.contains(r#""code":"payload_too_large""#), "{res}");
    }

    #[test]
    fn secret_refs_are_collected_from_with_and_lineage() {
        let yaml = "version: 1\nname: p\nlineage:\n  - sink: json\n  - sink: x\n    with: { api_key_secret: K, n: [\"a ${secret:K}\"] }\n\
                    blocks:\n  b:\n    use: core/noop\n    with:\n      h: [\"${secret:A}-${secret:B}\", { t: \"${secret:A}\" }]\n      secrets: [B, \"bad name\"]\n      auth_secret: A\n";
        let cfg = PipelineConfig::from_yaml_str(yaml, "t", &|_| None).unwrap();
        let rows = secrets_report(&cfg, |n| n == "A");
        let got: Vec<_> = rows
            .iter()
            .map(|r| (r.name.as_str(), r.set, r.used_by.join(",")))
            .collect();
        assert_eq!(
            got,
            [
                (
                    "A",
                    true,
                    "blocks.b.with.auth_secret,blocks.b.with.h.0,blocks.b.with.h.1.t".to_owned()
                ),
                (
                    "B",
                    false,
                    "blocks.b.with.h.0,blocks.b.with.secrets.0".to_owned()
                ),
                (
                    "K",
                    false,
                    "lineage.1.with.api_key_secret,lineage.1.with.n.0".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn secret_refs_include_nested_mqtt_blocks_and_serve_mqtt() {
        let yaml = r#"version: 1
name: mqtt-secrets
blocks:
  pub:
    use: std/storage.mqtt
    with:
      connection:
        url: mqtts://broker.local:8883
        client_id: pub-01
        username: edge
        password_secret: BLOCK_PASS
        tls:
          cert: /etc/ssl/client.pem
          key_secret: BLOCK_KEY
      topic: predictions/out
serve:
  package: pub.published
  transport: mqtt
  mqtt:
    connection:
      url: mqtts://broker.local:8883
      client_id: edge-01
      username: edge
      password_secret: SERVE_PASS
      tls:
        cert: /etc/ssl/client.pem
        key_secret: SERVE_KEY
    request_topic: sensors/+/readings
    response_topic: predictions/{topic.1}
"#;
        let cfg = PipelineConfig::from_yaml_str(yaml, "t", &|_| None).unwrap();
        let rows = secrets_report(&cfg, |n| n == "BLOCK_PASS" || n == "SERVE_KEY");
        let got: Vec<_> = rows
            .iter()
            .map(|r| (r.name.as_str(), r.set, r.used_by.join(",")))
            .collect();
        assert_eq!(
            got,
            [
                (
                    "BLOCK_KEY",
                    false,
                    "blocks.pub.with.connection.tls.key_secret".to_owned()
                ),
                (
                    "BLOCK_PASS",
                    true,
                    "blocks.pub.with.connection.password_secret".to_owned()
                ),
                (
                    "SERVE_KEY",
                    true,
                    "serve.mqtt.connection.tls.key_secret".to_owned()
                ),
                (
                    "SERVE_PASS",
                    false,
                    "serve.mqtt.connection.password_secret".to_owned()
                ),
            ]
        );
    }
}
