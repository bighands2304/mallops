//! `mallops api`: HTTP control API for one pipeline (ADR-0014; issues #195, #196, #197, #198, #229).
//!
//! Every request goes through, outermost first: `Host` check → CORS → bearer token → body size.
//! The read endpoints (schema, blocks, pipeline, validate, artifacts, runs, models, deployments, secrets)
//! reuse the reports of the CLI `--json` commands, so both print the same documents.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context as _;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as UrlPath, RawQuery, Request, State};
use axum::http::uri::Authority;
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use mallops_core::config::{LineageConfig, PipelineConfig, pipeline_config_json_schema};
use mallops_core::{
    Artifact, ArtifactId, ArtifactStore, Digest, EnvSecretProvider, SecretProvider as _,
};
use serde_json::{Value, json};

use crate::deploy::{ListReport as DeployReport, list_report as deploy_report, state_dir};
use crate::inspect::{
    BlockReport, GraphReport, ValidateError, ValidateReport, blocks_report, checked, graph_report,
    report,
};
use crate::models::{ModelReport, ModelsListReport, list_report as models_report, show_report};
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

/// Runs the API until Ctrl-C / SIGTERM.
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
    rt.block_on(async {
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
        let state = Arc::new(Api {
            file: file.to_owned(),
            token,
            host: host.to_owned(),
            local: local.ip(),
            cors_origins: args.cors_origins.clone(),
            static_dir,
        });
        axum::serve(listener, router(state))
            .with_graceful_shutdown(shutdown)
            .await
            .context("server failed")
    })
}

fn router(state: Arc<Api>) -> Router {
    let routes: Router<Arc<Api>> = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/schema", get(schema))
        .route("/v1/schema/api", get(api_schema))
        .route("/v1/blocks", get(blocks))
        .route("/v1/pipeline", get(pipeline))
        .route("/v1/pipeline/validate", post(validate))
        .route("/v1/artifacts/{id}", get(artifact))
        .route("/v1/runs", get(runs_list))
        .route("/v1/runs/compare", get(runs_compare))
        .route("/v1/runs/{id}", get(run_show))
        .route("/v1/models", get(models_list))
        .route("/v1/models/{name}", get(model_show))
        .route("/v1/deployments", get(deployments))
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
    let names = RefCell::new(BTreeSet::new());
    if let Ok(bytes) = std::fs::read(file) {
        let src = String::from_utf8_lossy(&bytes);
        let record = |n: &str| {
            names.borrow_mut().insert(n.to_owned());
            Some(String::new())
        };
        let _ = PipelineConfig::from_yaml_str(&src, "", &record);
    }
    names.into_inner()
}

/// `GET /v1/schema`: the JSON Schema of `mallops.yaml`.
async fn schema() -> Json<Value> {
    Json(pipeline_config_json_schema())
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
            schemars::json_schema!({ "description": "JSON Schema of mallops.yaml" }),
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
        ep("GET", "/v1/secrets", g.subschema_for::<Vec<SecretRow>>()),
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
    blocking(move || {
        let bytes = read_pipeline(&file)?;
        let source = String::from_utf8_lossy(&bytes).into_owned();
        let (graph, errors) = match checked(load_str(&source, &file, &env_lookup(None))) {
            Ok(p) => (Some(graph_report(&p)), Vec::new()),
            Err(errors) => (None, errors),
        };
        Ok(Json(PipelineReport {
            source,
            hash: Digest::hash(&bytes).to_hex(),
            valid: graph.is_some(),
            graph,
            errors,
        }))
    })
    .await?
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
        let allowed = file_env_names(&file);
        report(checked(load_str(&src, &file, &env_lookup(Some(&allowed)))).map(drop))
    })
    .await?;
    if rep.valid {
        Ok(Json(rep))
    } else {
        Err(ApiError::invalid(rep.errors))
    }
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

/// Store of the model registry; `None` if there is no store (no models).
async fn open_models(file: PathBuf) -> Result<Option<Arc<dyn ArtifactStore>>, ApiError> {
    blocking(move || {
        let cfg = load_config(&file, false)?;
        check_backends(&cfg).map_err(|e| unprocessable("pipeline_invalid", e))?;
        require_persistent(&cfg, "the model registry")
            .map_err(|e| unprocessable("store_not_persistent", e))?;
        open_read_store(&file, &cfg)
    })
    .await?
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
    if let Err(e) = mallops_core::models::validate_name(&name) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_model_name",
            e.to_string(),
        ));
    }
    let not_found = || {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "model_not_found",
            format!("model `{name}` not found"),
        )
    };
    let Some(store) = open_models(api.file.clone()).await? else {
        return Err(not_found());
    };
    let model = show_report(&*store, &name)
        .await
        .map_err(ApiError::internal)?;
    model.map(Json).ok_or_else(not_found)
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
const SECRET_NAME_FIELDS: [&str; 5] = [
    "auth_secret",
    "auth_token_secret",
    "api_key_secret",
    "token_secret",
    "secrets",
];

/// Adds every `${secret:NAME}` found in the strings of `v` (at `path`) to `refs`.
fn scan_secret_refs(v: &Value, path: &str, refs: &mut BTreeMap<String, BTreeSet<String>>) {
    match v {
        Value::String(s) => {
            for part in s.split("${secret:").skip(1) {
                if let Some((name, _)) = part.split_once('}')
                    && is_secret_name(name)
                {
                    refs.entry(name.to_owned())
                        .or_default()
                        .insert(path.to_owned());
                }
            }
        }
        Value::Array(a) => {
            for (i, x) in a.iter().enumerate() {
                scan_secret_refs(x, &format!("{path}.{i}"), refs);
            }
        }
        Value::Object(m) => {
            for (k, x) in m {
                scan_secret_refs(x, &format!("{path}.{k}"), refs);
            }
        }
        _ => {}
    }
}

fn is_secret_name(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// The secrets the `with` of `path` refers to: `${secret:…}` anywhere, plus the names in
/// [`SECRET_NAME_FIELDS`].
fn collect_with(with: &Value, path: &str, refs: &mut BTreeMap<String, BTreeSet<String>>) {
    scan_secret_refs(with, path, refs);
    for f in SECRET_NAME_FIELDS {
        let at = format!("{path}.{f}");
        let names: Vec<(String, &str)> = match with.get(f) {
            Some(Value::String(s)) => vec![(at, s)],
            Some(Value::Array(a)) => a
                .iter()
                .enumerate()
                .filter_map(|(i, x)| Some((format!("{at}.{i}"), x.as_str()?)))
                .collect(),
            _ => continue,
        };
        for (p, n) in names {
            if is_secret_name(n) {
                refs.entry(n.to_owned()).or_default().insert(p);
            }
        }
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
        let src = String::from_utf8_lossy(&read_pipeline(&file)?).into_owned();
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
        let methods = HeaderValue::from_static("GET, POST, PUT");
        h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, methods);
        let headers = HeaderValue::from_static("authorization, content-type, if-match");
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

/// `413` on a declared `Content-Length` over [`MAX_BODY`], also on routes that never read the
/// body; the plain-text `413` of [`DefaultBodyLimit`] becomes an [`ApiError`].
async fn body_limit(req: Request, next: Next) -> Response {
    let too_big = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_BODY as u64);
    let resp = if too_big {
        None
    } else {
        Some(next.run(req).await)
    };
    match resp {
        Some(r) if r.status() != StatusCode::PAYLOAD_TOO_LARGE => r,
        _ => {
            let msg = format!("request body larger than {MAX_BODY} bytes");
            ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", msg).into_response()
        }
    }
}

/// `route_layer` for write endpoints: `403 write_disabled` unless `--allow-write`.
#[cfg_attr(not(test), expect(dead_code, reason = "first write endpoint: #192"))]
async fn require_write(State(allow): State<bool>, req: Request, next: Next) -> Response {
    if !allow {
        let msg = "write endpoints are disabled: start `mallops api` with `--allow-write`";
        return ApiError::new(StatusCode::FORBIDDEN, "write_disabled", msg).into_response();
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
                let rest = rest.strip_suffix(')').unwrap_or(rest);
                rest.split(").")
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
}
