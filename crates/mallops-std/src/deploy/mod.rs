//! `std/deploy.local` / `std/deploy.docker`: start `mallops serve` on a package as a detached
//! process or a Docker container (issue #117).
//!
//! The block is a DAG node with input `package` and output `deployment` (a JSON blob), never
//! cached. It waits only until the server is ready (bounded), not for its whole life: that would
//! block the run (ADR-0007 D5). State lives per machine in `<state_dir>/<name>.json` (the record,
//! also the output payload) and `<name>.log` (appended, never rotated), outside the artifact
//! store. Because it needs the `mallops` binary, blocks are registered with
//! [`register_deploy`], not by `register_std`.

// ponytail: `deploy.local` is Unix-only, so with only that feature on another OS the shared
// probe/readiness helpers have no caller; one allow instead of a cfg on each of them.
#![cfg_attr(
    not(any(unix, feature = "deploy-docker")),
    allow(dead_code, unused_imports)
)]

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use mallops_core::{
    Artifact, ArtifactKind, BlockOutcome, BlockRegistry, BoxFuture, Context, DraftPayload, Error,
    Manifest, OutputDraft, OutputDrafts,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

use crate::inference::trust::Summary;
use crate::predictor::{PredictorRegistry, register_std_predictors};

#[cfg(feature = "deploy-docker")]
mod docker;
#[cfg(feature = "deploy-local")]
mod local;
pub(crate) mod metrics;

pub use metrics::{
    ColumnDrift, DeploymentMetrics, DurationBucket, DurationHistogram, InputDrift, MetricsError,
    RequestCount, ServedPackage, SwapCounts, metrics,
};

/// Wire protocol of a deployed server.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Transport {
    /// HTTP/1.1 with JSON bodies (`POST /predict`).
    #[default]
    Http,
    /// gRPC (`mallops.v1.Predictor`) with the `grpc.health.v1.Health` service.
    Grpc,
}

impl Transport {
    /// `http` or `grpc`: the `serve --transport` value and the endpoint scheme.
    fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Grpc => "grpc",
        }
    }

    /// The transport of a recorded endpoint (its scheme).
    fn of_endpoint(endpoint: &str) -> Self {
        if endpoint.starts_with("grpc://") {
            Self::Grpc
        } else {
            Self::Http
        }
    }
}

/// How a deploy block starts the server; supplied by the host (the CLI), plain data.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Launcher {
    /// Executable that understands `serve <package> --host H --port P …` (the `mallops` binary).
    pub program: PathBuf,
    /// Arguments placed before `serve` (e.g. `-f <abs pipeline>`).
    pub args: Vec<String>,
    /// Directory of the per-machine state (`<name>.json`, `<name>.log`), absolute. `None` = the
    /// host has no pipeline: deploy blocks fail when run.
    pub state_dir: Option<PathBuf>,
    /// Absolute directory of the local artifact store (`None` for other store kinds).
    pub store_dir: Option<PathBuf>,
    /// Transport of blocks without `with.transport` (`http` unless the host sets it).
    pub transport: Transport,
}

impl Launcher {
    /// Creates a launcher.
    #[must_use]
    pub fn new(
        program: PathBuf,
        args: Vec<String>,
        state_dir: Option<PathBuf>,
        store_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            program,
            args,
            state_dir,
            store_dir,
            transport: Transport::Http,
        }
    }
}

/// Registers the feature-enabled deploy blocks (`std/deploy.local`, `std/deploy.docker`).
///
/// # Errors
///
/// [`Error::Validation`] if a deploy block id is already registered.
#[allow(unused_variables)]
pub fn register_deploy(registry: &mut BlockRegistry, launcher: Launcher) -> Result<(), Error> {
    #[cfg(feature = "deploy-local")]
    registry.register(Arc::new(local::DeployLocal::new(launcher.clone())))?;
    #[cfg(feature = "deploy-docker")]
    registry.register(Arc::new(docker::DeployDocker::new(launcher)))?;
    Ok(())
}

/// What a deploy leaves behind: the payload of the `deployment` artifact and the state file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub(crate) target: String,
    pub(crate) name: String,
    pub(crate) package: String,
    pub(crate) endpoint: String,
    /// Process id of the server (`local`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pid: Option<u32>,
    /// Container name (`docker`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) container: Option<String>,
    /// Image (`docker`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) image: Option<String>,
    /// Name (not value) of the auth token secret the server was started with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auth_token_secret: Option<String>,
    /// Whether the server was started with `--trust-unsafe-flavors`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) trust_unsafe_flavors: bool,
    /// Whether the server was started with `--trust-package-io`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) trust_package_io: bool,
}

impl Record {
    /// Whether `self` (the running deployment) was started with the same settings as `want`.
    pub(crate) fn same_config(&self, want: &Record) -> bool {
        self.target == want.target
            && self.package == want.package
            && self.endpoint == want.endpoint
            && self.image == want.image
            && self.auth_token_secret == want.auth_token_secret
            && self.trust_unsafe_flavors == want.trust_unsafe_flavors
            && self.trust_package_io == want.trust_package_io
    }
}

/// Common `with:` of the deploy blocks.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) struct Common {
    /// Deployment name: 1-63 characters of `a-z`, `0-9`, `_` and `-`.
    #[cfg_attr(feature = "schema", schemars(length(min = 1, max = 63)))]
    pub(crate) name: String,
    /// Address the server is published on.
    #[serde(default = "default_host")]
    pub(crate) host: String,
    /// Port the server is published on.
    #[serde(default = "default_port")]
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    pub(crate) port: u16,
    /// Wire protocol (default: `serve.transport` if it is `grpc`, else `http`).
    pub(crate) transport: Option<Transport>,
    /// Serve models whose flavor can execute code.
    #[serde(default)]
    pub(crate) trust_unsafe_flavors: bool,
    /// Allow a graph package to use variables, secrets, connections or TLS files of this machine.
    #[serde(default)]
    pub(crate) trust_package_io: bool,
    /// Name of the secret holding the token clients must send.
    pub(crate) auth_token_secret: Option<String>,
    /// Seconds to wait for the server to be ready.
    #[serde(default = "default_ready_timeout")]
    #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
    pub(crate) ready_timeout_secs: u64,
    /// Container image with `mallops` in `PATH` (not needed in it with `mallops_bin`).
    pub(crate) image: Option<String>,
    /// Host path of a `mallops` binary mounted read-only into the container.
    pub(crate) mallops_bin: Option<String>,
}

// ponytail: duplicated on purpose (same default as `serve`); no public core API for it.
fn default_host() -> String {
    "127.0.0.1".into()
}
fn default_port() -> u16 {
    8080
}
fn default_ready_timeout() -> u64 {
    60
}

/// `name` must be 1-63 characters of `[a-z0-9_-]` (it becomes a file and container name).
fn check_name(name: &str) -> Result<(), Error> {
    let ok = !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if ok {
        Ok(())
    } else {
        Err(Error::Config(
            "`name` must be 1-63 characters of [a-z0-9_-]".into(),
        ))
    }
}

impl Common {
    /// Parses and checks a block config (`validate_config`); secrets only via
    /// `auth_token_secret`, never inline.
    pub(crate) fn parse(config: &serde_json::Value) -> Result<Self, Error> {
        if crate::has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in deploy config: use `auth_token_secret`".into(),
            ));
        }
        let c: Self =
            serde_json::from_value(config.clone()).map_err(|e| Error::Config(e.to_string()))?;
        c.check()?;
        Ok(c)
    }

    pub(crate) fn check(&self) -> Result<(), Error> {
        check_name(&self.name)?;
        if self.ready_timeout_secs == 0 {
            return Err(Error::Config(
                "`ready_timeout_secs` must be at least 1".into(),
            ));
        }
        if self.port == 0 {
            return Err(Error::Config("`port` must not be 0".into()));
        }
        if self.host.is_empty() {
            return Err(Error::Config("`host` must not be empty".into()));
        }
        if let Some(n) = &self.auth_token_secret
            && (n.is_empty() || !n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        {
            return Err(Error::Config(
                "`auth_token_secret` must be a name of [A-Za-z0-9_]".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn endpoint(&self, transport: Transport) -> String {
        let scheme = transport.as_str();
        format!("{scheme}://{}:{}", bracket(&self.host), self.port)
    }

    /// The record of a deployment started with this config (`pid` / `container` are the caller's).
    pub(crate) fn record(&self, target: &str, package: &str, transport: Transport) -> Record {
        Record {
            target: target.into(),
            name: self.name.clone(),
            package: package.into(),
            endpoint: self.endpoint(transport),
            pid: None,
            container: None,
            image: self.image.clone().filter(|_| target == "docker"),
            auth_token_secret: self.auth_token_secret.clone(),
            trust_unsafe_flavors: self.trust_unsafe_flavors,
            trust_package_io: self.trust_package_io,
        }
    }
}

/// `host` as it appears in `host:port`: IPv6 literals in brackets.
pub(crate) fn bracket(host: &str) -> Cow<'_, str> {
    if host.contains(':') && !host.starts_with('[') {
        Cow::Owned(format!("[{host}]"))
    } else {
        Cow::Borrowed(host)
    }
}

/// `host:port` the server answers on; a wildcard bind is probed on loopback.
pub(crate) fn probe_addr(host: &str, port: u16) -> String {
    let host = match host {
        "0.0.0.0" => "127.0.0.1",
        "::" | "[::]" => "::1",
        h => h,
    };
    format!("{}:{port}", bracket(host))
}

/// Fails fast, before anything is started: the host has a state directory (returned) and the
/// token exists.
pub(crate) fn preflight<'a>(
    l: &'a Launcher,
    cfg: &Common,
    ctx: &Context,
    block: &str,
) -> Result<&'a Path, Error> {
    let state_dir = l.state_dir.as_deref().ok_or_else(|| {
        Error::Runtime(format!("{block} needs a pipeline file to locate its state"))
    })?;
    if let Some(name) = &cfg.auth_token_secret {
        ctx.secret(name)?;
    }
    Ok(state_dir)
}

/// What a deploy block needs to start and probe `mallops serve` for a package.
#[derive(Debug, Clone)]
pub(crate) struct Resolved {
    pub(crate) package: String,
    pub(crate) transport: Transport,
    /// `true` for a `mallops-graph` package (`serve` reads its source, so no `--transport`).
    pub(crate) is_graph: bool,
    /// Environment variable names required by a graph package (forwarded by `docker`).
    #[cfg_attr(not(feature = "deploy-docker"), allow(dead_code))]
    pub(crate) env: BTreeSet<String>,
    /// Secret names required by a graph package (excluding `auth_token_secret`).
    pub(crate) secrets: BTreeSet<String>,
}

/// Resolves transport, checks permissions and verifies a `mallops-graph` package before the
/// running server is touched (ADR-0024 D14, D16).
pub(crate) async fn prepare(
    l: &Launcher,
    cfg: &Common,
    package: &Artifact,
    ctx: &Context,
    is_docker: bool,
) -> Result<Resolved, Error> {
    let mut predictors = PredictorRegistry::new();
    register_std_predictors(&mut predictors)?;
    prepare_with(l, cfg, package, ctx, is_docker, &predictors, |n| {
        std::env::var(n)
    })
    .await
}

async fn prepare_with(
    l: &Launcher,
    cfg: &Common,
    package: &Artifact,
    ctx: &Context,
    is_docker: bool,
    predictors: &PredictorRegistry,
    env_var: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Resolved, Error> {
    let id = package.id();
    if package.manifest().flavor.as_deref() != Some(crate::GRAPH_FLAVOR) {
        return Ok(Resolved {
            package: id.to_string(),
            transport: cfg.transport.unwrap_or(l.transport),
            is_graph: false,
            env: BTreeSet::new(),
            secrets: BTreeSet::new(),
        });
    }

    let check = |raw: &serde_json::Value| -> Result<(Summary, Transport), Error> {
        let summary = Summary::parse(raw)?;
        let transport = check_source(&summary.source, cfg.transport)?;
        if let Some(denied) =
            summary.check(predictors, cfg.trust_unsafe_flavors, cfg.trust_package_io)
        {
            return Err(denied.error(
                &id,
                "Set `with.trust_unsafe_flavors: true` to allow it.",
                "Set `with.trust_package_io: true` to allow it.",
            ));
        }
        Ok((summary, transport))
    };

    // 1. Manifest: before fetching anything from the store.
    let manifest_summary = package
        .manifest()
        .metadata
        .get(crate::inference::SUMMARY)
        .unwrap_or(&serde_json::Value::Null);
    check(manifest_summary)?;

    // 2. Load into the node's temporary directory and re-check the recomputed summary.
    let dest = ctx.workdir().join("package");
    let loaded = crate::InferencePackage::load(ctx.store().as_ref(), &id, &dest).await?;
    let (summary, transport) = check(loaded.summary())?;

    // 3. Variables, secrets and (docker) host TLS files.
    check_runtime_env(&summary, ctx, is_docker, &env_var)?;

    Ok(Resolved {
        package: id.to_string(),
        transport,
        is_graph: true,
        env: summary.env,
        secrets: summary.secrets,
    })
}

fn check_source(source: &str, with_transport: Option<Transport>) -> Result<Transport, Error> {
    let name = source.escape_debug();
    let transport = match source {
        crate::inference::SOURCE_HTTP => Transport::Http,
        crate::inference::SOURCE_GRPC => Transport::Grpc,
        _ => {
            return Err(Error::Config(format!(
                "deploy does not support source `{name}` (only `std/source.http` and `std/source.grpc`)"
            )));
        }
    };
    if with_transport.is_some() {
        return Err(Error::Config(format!(
            "the package has its own source (`{name}`): remove `with.transport`"
        )));
    }
    Ok(transport)
}

fn check_runtime_env(
    summary: &Summary,
    ctx: &Context,
    is_docker: bool,
    env_var: &impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<(), Error> {
    for name in &summary.env {
        match env_var(name) {
            Ok(_) => {}
            Err(std::env::VarError::NotPresent) => {
                return Err(Error::Config(format!(
                    "missing environment variable `{}`",
                    name.escape_debug()
                )));
            }
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(Error::Config(format!(
                    "environment variable `{}` is not valid UTF-8",
                    name.escape_debug()
                )));
            }
        }
    }
    for name in &summary.secrets {
        ctx.secret(name)?;
    }
    if is_docker && !summary.tls_files.is_empty() {
        let files: Vec<_> = summary
            .tls_files
            .iter()
            .map(|f| f.escape_debug().to_string())
            .collect();
        return Err(Error::Config(format!(
            "std/deploy.docker cannot deploy a package that uses TLS files on the host ({})",
            files.join(", ")
        )));
    }
    Ok(())
}

/// The `deployment` output (the record as JSON).
pub(crate) fn outcome(record: &Record) -> Result<BlockOutcome, Error> {
    let bytes = serde_json::to_vec_pretty(record)
        .map_err(|e| Error::Runtime(format!("deployment record: {e}")))?;
    let draft = OutputDraft::new(
        Manifest::new(ArtifactKind::Blob, "json"),
        DraftPayload::Bytes(bytes),
    );
    Ok(BlockOutcome::Produced(
        OutputDrafts::new().with("deployment", draft),
    ))
}

/// Writes `<state_dir>/<name>.json` atomically (temp file + rename): a process crash never
/// leaves a truncated record, which would block `gc --delete` and `deploy stop` (no fsync: not
/// power-loss safe).
pub(crate) fn write_record(state_dir: &Path, record: &Record) -> Result<(), Error> {
    let path = state_file(state_dir, &record.name, "json");
    let bytes = serde_json::to_vec_pretty(record)
        .map_err(|e| Error::Runtime(format!("deployment record: {e}")))?;
    let tmp = state_file(state_dir, &record.name, "json.tmp");
    let fail = |p: &Path, e: std::io::Error| Error::Runtime(format!("{}: {e}", p.display()));
    std::fs::write(&tmp, bytes).map_err(|e| fail(&tmp, e))?;
    std::fs::rename(&tmp, &path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        fail(&path, e)
    })
}

/// Polls `ready` until it returns `true`, for at most `timeout_secs`. `ready` fails when the
/// server cannot become ready (process / container gone, port taken).
pub(crate) async fn wait_ready<'a>(
    ctx: &Context,
    timeout_secs: u64,
    poll: Duration,
    ready: impl Fn() -> BoxFuture<'a, Result<bool, Error>>,
) -> Result<(), Error> {
    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        if ctx.cancel().is_cancelled() {
            return Err(Error::Cancelled);
        }
        if ready().await? {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(Error::Runtime(format!(
                "server not ready after {timeout_secs}s"
            )));
        }
        tokio::time::sleep(poll).await;
    }
}

/// Whether `GET /ready` reports `package`.
pub(crate) async fn http_ready(addr: &str, package: &str) -> bool {
    matches!(http_get(addr, "/ready", None, PROBE_LIMIT).await, Ok((200, body))
        if serde_json::from_str::<serde_json::Value>(&body)
            .is_ok_and(|v| v["package"] == package))
}

/// What a probe finds on the address of a deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Probe {
    /// Nothing answers in time.
    NoAnswer,
    /// Something answers that is not the expected server.
    Other,
    /// The expected server, ready or still loading.
    Ours { ready: bool },
}

/// Asks the gRPC health service at `addr` for `service`, 2 s overall. A name given as `absent`
/// is asked first and must be `NOT_FOUND`, so a server that knows every name is not ours.
pub(crate) async fn grpc_probe(addr: &str, service: &str, absent: Option<&str>) -> Probe {
    let request = |name: &str| tonic_health::pb::HealthCheckRequest {
        service: name.into(),
    };
    let work = async {
        let Ok(endpoint) = tonic::transport::Endpoint::from_shared(format!("http://{addr}")) else {
            return Probe::NoAnswer;
        };
        let Ok(channel) = endpoint.connect().await else {
            return Probe::NoAnswer;
        };
        let mut client = HealthClient::new(channel);
        if let Some(name) = absent {
            match client.check(request(name)).await {
                Err(s) if s.code() == tonic::Code::NotFound => {}
                _ => return Probe::Other,
            }
        }
        match client.check(request(service)).await {
            Ok(r) => Probe::Ours {
                ready: r.into_inner().status() == ServingStatus::Serving,
            },
            Err(_) => Probe::Other,
        }
    };
    tokio::time::timeout(Duration::from_secs(2), work)
        .await
        .unwrap_or(Probe::NoAnswer)
}

/// `<state_dir>/<name>.<ext>`.
pub(crate) fn state_file(state_dir: &Path, name: &str, ext: &str) -> PathBuf {
    state_dir.join(format!("{name}.{ext}"))
}

pub(crate) fn read_record(state_dir: &Path, name: &str) -> Result<Option<Record>, Error> {
    let path = state_file(state_dir, name, "json");
    match std::fs::read(&path) {
        Ok(b) => serde_json::from_slice(&b)
            .map(Some)
            .map_err(|e| Error::Runtime(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::Runtime(format!("{}: {e}", path.display()))),
    }
}

/// Largest answer read from a server that was not confirmed yet.
const PROBE_LIMIT: usize = 64 * 1024;

/// Minimal `GET` (HTTP/1.0, so no chunking): status and body, 2 s overall timeout. `token` is
/// sent as a bearer token; an answer (head included) over `limit` bytes is an error.
pub(crate) async fn http_get(
    addr: &str,
    path: &str,
    token: Option<&str>,
    limit: usize,
) -> Result<(u16, String), Error> {
    let fail = |e: &dyn std::fmt::Display| Error::Runtime(format!("GET {addr}{path}: {e}"));
    let auth = token.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
    let request = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n{auth}\r\n");
    let work = async {
        let mut s = tokio::net::TcpStream::connect(addr).await?;
        s.write_all(request.as_bytes()).await?;
        let mut raw = Vec::new();
        // A stranger on the port must not make us buffer without bound.
        (&mut s)
            .take(limit as u64 + 1)
            .read_to_end(&mut raw)
            .await?;
        Ok::<_, std::io::Error>(raw)
    };
    let raw = tokio::time::timeout(Duration::from_secs(2), work)
        .await
        .map_err(|_| fail(&"timed out"))?
        .map_err(|e| fail(&e))?;
    if raw.len() > limit {
        return Err(fail(&"response too large"));
    }
    let text = String::from_utf8_lossy(&raw);
    // No blank line: cut off before the end of the head, not an answer.
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| fail(&"malformed response"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| fail(&"malformed response"))?;
    Ok((status, body.to_owned()))
}

/// `host:port` to probe, from the endpoint of `record`.
pub(crate) fn addr_of(record: &Record) -> Result<String, Error> {
    record
        .endpoint
        .split_once("://")
        .and_then(|(_, hp)| hp.rsplit_once(':'))
        .and_then(|(h, p)| Some(probe_addr(h, p.parse().ok()?)))
        .ok_or_else(|| Error::Runtime(format!("bad endpoint `{}`", record.endpoint)))
}

/// `GET /health` as JSON; `None` when nothing answers.
pub(crate) async fn health(addr: &str) -> Option<serde_json::Value> {
    let (200, body) = http_get(addr, "/health", None, PROBE_LIMIT).await.ok()? else {
        return None;
    };
    serde_json::from_str(&body).ok()
}

/// Stops deployment `name` recorded in `state_dir` and removes its record.
///
/// Local: SIGTERM to the server's process group only if the server on the endpoint is confirmed to
/// be the recorded pid (HTTP: `/health` also shows that package; gRPC: the health service
/// `mallops.pid.<pid>`), so a recycled pid is never signalled; SIGKILL after 10 s, only while it
/// is still confirmed. A server that no longer answers is gone: only the record is removed.
/// Docker: `docker rm -f` of the container, only if it carries this state directory's ownership label.
///
/// # Errors
///
/// [`Error::Config`] if there is no such deployment, [`Error::Runtime`] on I/O failure or when
/// the process cannot be stopped.
pub async fn stop(state_dir: &Path, name: &str) -> Result<String, Error> {
    check_name(name)?;
    let record = read_record(state_dir, name)?
        .ok_or_else(|| Error::Config(format!("no deployment named `{name}`")))?;
    let note = match record.target.as_str() {
        #[cfg(feature = "deploy-local")]
        "local" => local::stop(&record).await?,
        #[cfg(feature = "deploy-docker")]
        "docker" => docker::stop(&record, state_dir).await?,
        other => {
            return Err(Error::Runtime(format!(
                "deployment `{name}` has target `{other}`, not supported by this build"
            )));
        }
    };
    let _ = std::fs::remove_file(state_file(state_dir, name, "json"));
    Ok(note)
}

/// Whether a listed deployment is still up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Status {
    /// The recorded server answers (local) or the owned container runs (docker).
    Running,
    /// The record is left over: the server is gone, replaced, or its target is not available.
    Stale,
}

impl Status {
    /// `running` or `stale`, as serialized.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stale => "stale",
        }
    }
}

/// One deployment record of a state directory, as listed by [`list`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Deployment {
    /// Deployment name (`name:` of the block).
    pub name: String,
    /// Block that made it, `std/deploy.<target>`.
    pub block: String,
    /// Package artifact id it serves.
    pub package: String,
    /// Address the server answers on.
    pub endpoint: String,
    /// Wire protocol, from the scheme of `endpoint`.
    pub transport: Transport,
    /// Process id of the server (`local`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// Container name (`docker`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,
    /// Whether it is still up.
    pub status: Status,
}

/// The deployments recorded in `state_dir`, sorted by name; a missing directory is an empty list.
/// Only `*.json` files count (not logs or staging files).
///
/// # Errors
///
/// [`Error::Runtime`] naming the path if the directory or a record cannot be read.
pub async fn list(state_dir: &Path) -> Result<Vec<Deployment>, Error> {
    let entries = match std::fs::read_dir(state_dir) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Error::Runtime(format!("{}: {e}", state_dir.display()))),
    };
    let mut out = Vec::new();
    for entry in entries {
        let path = entry
            .map_err(|e| Error::Runtime(format!("{}: {e}", state_dir.display())))?
            .path();
        if path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let Some(name) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(r) = read_record(state_dir, name)? else {
            continue;
        };
        let up = match r.target.as_str() {
            #[cfg(feature = "deploy-local")]
            "local" => local::is_running(&r).await,
            #[cfg(feature = "deploy-docker")]
            "docker" => docker::is_running(&r, state_dir).await,
            _ => false,
        };
        out.push(Deployment {
            block: format!("std/deploy.{}", r.target),
            name: r.name,
            package: r.package,
            transport: Transport::of_endpoint(&r.endpoint),
            endpoint: r.endpoint,
            pid: r.pid,
            container: r.container,
            status: if up { Status::Running } else { Status::Stale },
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use mallops_core::{CancelSource, MemorySecretProvider, MemoryStore, RunId};

    use super::*;

    fn common(name: &str, port: u16) -> Common {
        Common {
            name: name.into(),
            host: default_host(),
            port,
            transport: None,
            trust_unsafe_flavors: false,
            trust_package_io: false,
            auth_token_secret: None,
            ready_timeout_secs: 1,
            image: None,
            mallops_bin: None,
        }
    }

    pub(super) fn context(dir: &Path) -> Context {
        Context::new(
            RunId::new(),
            dir.to_path_buf(),
            Arc::new(MemoryStore::new()),
            serde_json::Value::Null,
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        )
    }

    #[test]
    fn record_write_is_atomic() {
        let dir = tempfile::tempdir().unwrap();
        let record = |p: &str| common("a", 80).record("local", p, Transport::Http);
        let tmp = state_file(dir.path(), "a", "json.tmp");
        write_record(dir.path(), &record("p1")).unwrap();
        // The staging file cannot be created: the write fails and the old record stays intact.
        std::fs::create_dir(&tmp).unwrap();
        let e = write_record(dir.path(), &record("p2")).unwrap_err();
        assert!(e.to_string().contains("a.json.tmp"), "{e}");
        assert_eq!(read_record(dir.path(), "a").unwrap().unwrap().package, "p1");
        std::fs::remove_dir(&tmp).unwrap();
        // A truncated staging file left by an earlier crash is overwritten cleanly.
        std::fs::write(&tmp, b"{\"na").unwrap();
        write_record(dir.path(), &record("p2")).unwrap();
        assert_eq!(read_record(dir.path(), "a").unwrap().unwrap().package, "p2");
        assert!(!tmp.exists());
    }

    #[tokio::test]
    async fn list_is_sorted_skips_other_files_and_flags_stale() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("none");
        assert!(list(&missing).await.unwrap().is_empty());
        for n in ["b", "a"] {
            write_record(
                dir.path(),
                &common(n, 1).record("local", "P", Transport::Http),
            )
            .unwrap();
        }
        std::fs::write(state_file(dir.path(), "a", "log"), "x").unwrap();
        let l = list(dir.path()).await.unwrap();
        let names: Vec<_> = l.iter().map(|d| (d.name.as_str(), d.status)).collect();
        assert_eq!(names, [("a", Status::Stale), ("b", Status::Stale)]);
        std::fs::write(state_file(dir.path(), "c", "json"), "{").unwrap();
        let e = list(dir.path()).await.unwrap_err();
        assert!(e.to_string().contains("c.json"), "{e}");
    }

    #[test]
    fn preflight_needs_a_state_dir() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = context(dir.path());
        let cfg = common("a", 80);
        let launcher = |state_dir| Launcher::new("p".into(), vec![], state_dir, None);
        let none = launcher(None);
        let e = preflight(&none, &cfg, &ctx, "std/deploy.local").unwrap_err();
        assert!(
            matches!(&e, Error::Runtime(m) if m.contains("needs a pipeline file")),
            "{e}"
        );
        let some = launcher(Some(dir.path().to_path_buf()));
        assert_eq!(
            preflight(&some, &cfg, &ctx, "std/deploy.local").unwrap(),
            dir.path()
        );
    }

    #[test]
    fn name_and_port_are_checked() {
        assert!(common("ok-name_1", 80).check().is_ok());
        for bad in ["", "Up", "a b", "a/b", &"x".repeat(64)] {
            assert!(common(bad, 80).check().is_err(), "{bad}");
        }
        assert!(common("a", 0).check().is_err());
    }

    #[test]
    fn secret_name_timeout_and_inline_secrets_are_rejected() {
        let ok = |v: serde_json::Value| Common::parse(&v);
        assert!(ok(serde_json::json!({"name": "a", "auth_token_secret": "TOK_1"})).is_ok());
        for bad in ["", "A B", "FOO=bar"] {
            assert!(ok(serde_json::json!({"name": "a", "auth_token_secret": bad})).is_err());
        }
        assert!(ok(serde_json::json!({"name": "a", "ready_timeout_secs": 0})).is_err());
        assert!(ok(serde_json::json!({"name": "${secret:X}"})).is_err());
        let e = ok(serde_json::json!({"name": "a", "host": "${secret:X}"})).unwrap_err();
        assert!(
            matches!(&e, Error::Config(m) if m.contains("auth_token_secret")),
            "{e}"
        );
    }

    #[test]
    fn config_change_is_detected_and_ipv6_is_bracketed() {
        let mut c = common("a", 80);
        let old = c.record("local", "P", Transport::Http);
        assert!(old.same_config(&c.record("local", "P", Transport::Http)));
        c.auth_token_secret = Some("T".into());
        assert!(!old.same_config(&c.record("local", "P", Transport::Http)));
        c.auth_token_secret = None;
        c.trust_unsafe_flavors = true;
        assert!(!old.same_config(&c.record("local", "P", Transport::Http)));
        c.trust_unsafe_flavors = false;
        c.trust_package_io = true;
        assert!(!old.same_config(&c.record("local", "P", Transport::Http)));
        c.trust_package_io = false;
        c.host = "::1".into();
        assert_eq!(c.endpoint(Transport::Http), "http://[::1]:80");
        c.host = default_host();
        assert_eq!(c.endpoint(Transport::Grpc), "grpc://127.0.0.1:80");
        assert!(!old.same_config(&c.record("local", "P", Transport::Grpc)));
        assert_eq!(
            Transport::of_endpoint(&c.endpoint(Transport::Grpc)),
            Transport::Grpc
        );
        assert_eq!(Transport::of_endpoint(&old.endpoint), Transport::Http);
    }

    #[test]
    fn wildcard_hosts_probe_loopback() {
        assert_eq!(probe_addr("0.0.0.0", 1), "127.0.0.1:1");
        assert_eq!(probe_addr("::", 1), "[::1]:1");
        assert_eq!(probe_addr("::1", 1), "[::1]:1");
        assert_eq!(probe_addr("example", 1), "example:1");
    }

    #[tokio::test]
    async fn get_parses_status_and_body_and_missing_record_errors() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            s.write_all(b"HTTP/1.0 200 OK\r\ncontent-length: 11\r\n\r\n{\"pid\":123}")
                .await
                .unwrap();
        });
        assert_eq!(health(&addr).await.unwrap()["pid"], 123);

        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = s.read(&mut buf).await;
            s.write_all(b"HTTP/1.0 404 Not Found").await.unwrap();
        });
        assert!(http_get(&addr, "/", None, PROBE_LIMIT).await.is_err());

        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            stop(dir.path(), "nope").await,
            Err(Error::Config(m)) if m.contains("no deployment")
        ));
        assert!(matches!(
            stop(dir.path(), "../nope").await,
            Err(Error::Config(m)) if m.contains("`name`")
        ));
    }

    #[tokio::test]
    async fn grpc_probe_without_an_answer_is_bounded() {
        // Accepts in the backlog and never speaks.
        let mute = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = mute.local_addr().unwrap().to_string();
        let start = std::time::Instant::now();
        assert_eq!(grpc_probe(&addr, "x", None).await, Probe::NoAnswer);
        assert!(start.elapsed() < Duration::from_secs(5));
        drop(mute);
        assert_eq!(grpc_probe(&addr, "x", None).await, Probe::NoAnswer);
    }

    #[cfg(feature = "serve-grpc")]
    #[tokio::test]
    async fn grpc_probe_tells_our_server_from_another() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let server = crate::serve::Server::new(crate::serve::ServeOptions::default()).unwrap();
        tokio::spawn(server.run_grpc(l, std::future::pending()));
        let absent = crate::pid_service(0);
        let probe = async |pid| grpc_probe(&addr, &crate::pid_service(pid), Some(&absent)).await;
        // No package loaded: ours, not ready.
        assert_eq!(
            probe(std::process::id()).await,
            Probe::Ours { ready: false }
        );
        assert_eq!(probe(std::process::id() + 1).await, Probe::Other);

        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let (reporter, health) = tonic_health::server::health_reporter();
        let up = tonic_health::ServingStatus::Serving;
        reporter.set_service_status("x", up).await;
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(health)
                .serve_with_incoming(tonic::transport::server::TcpIncoming::from(l)),
        );
        assert_eq!(
            grpc_probe(&addr, "x", Some(&absent)).await,
            Probe::Ours { ready: true }
        );
        // It also knows the impossible name (as a server saying SERVING to anything would).
        reporter.set_service_status(&absent, up).await;
        assert_eq!(grpc_probe(&addr, "x", Some(&absent)).await, Probe::Other);
    }

    #[test]
    fn old_record_defaults_trust_package_io_to_false() {
        let json = r#"{"target":"local","name":"a","package":"P","endpoint":"http://127.0.0.1:80","pid":1}"#;
        let r: Record = serde_json::from_str(json).unwrap();
        assert!(!r.trust_package_io);
        let serialized = serde_json::to_string(&r).unwrap();
        assert!(!serialized.contains("trust_package_io"), "{serialized}");

        let mut c = common("a", 80);
        c.trust_package_io = true;
        let r2 = c.record("local", "P", Transport::Http);
        assert!(r2.trust_package_io);
        assert!(
            serde_json::to_string(&r2)
                .unwrap()
                .contains("\"trust_package_io\":true")
        );
    }

    #[tokio::test]
    async fn prepare_validates_graph_order_and_docker_tls() {
        use std::env::VarError;

        use mallops_core::{ArtifactId, ArtifactStore as _, PayloadSource};
        use serde_json::json;

        use crate::predictor::{LoadedPredictor, Predictor};

        struct CodeFlavor;
        impl Predictor for CodeFlavor {
            fn flavors(&self) -> &[&str] {
                &["unsafe-pkl"]
            }
            fn executes_code(&self) -> bool {
                true
            }
            fn load<'a>(
                &'a self,
                _: &'a Artifact,
                _: &'a Path,
            ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
                unreachable!()
            }
        }

        let mut predictors = PredictorRegistry::new();
        predictors.register(Arc::new(CodeFlavor)).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(MemoryStore::new());
        let ctx_with = |secrets: MemorySecretProvider| {
            Context::new(
                RunId::new(),
                dir.path().to_path_buf(),
                Arc::clone(&store) as _,
                serde_json::Value::Null,
                CancelSource::new().token(),
                Arc::new(secrets),
            )
        };
        let launcher = |t| {
            let mut l = Launcher::new("p".into(), vec![], Some(dir.path().to_path_buf()), None);
            l.transport = t;
            l
        };

        // 0.2 package: `launcher.transport` and `with.transport` work as before.
        let old_pkg = Artifact::new(
            ArtifactId::from_bytes([1; 32]),
            Manifest::new(ArtifactKind::Package, "dir").with_flavor("smartcore-logistic"),
        );
        let r = prepare_with(
            &launcher(Transport::Grpc),
            &common("a", 80),
            &old_pkg,
            &ctx_with(MemorySecretProvider::default()),
            false,
            &predictors,
            |_| Err(VarError::NotPresent),
        )
        .await
        .unwrap();
        assert!(!r.is_graph);
        assert_eq!(r.transport, Transport::Grpc);

        let graph_artifact = |summary: serde_json::Value| {
            let m = Manifest::new(ArtifactKind::Package, "dir")
                .with_flavor(crate::GRAPH_FLAVOR)
                .with_metadata_entry(crate::inference::SUMMARY, summary);
            Artifact::new(ArtifactId::from_bytes([2; 32]), m)
        };
        let base_summary = || {
            json!({
                "source": "std/source.http",
                "sinks": ["std/sink.reply"],
                "flavors": ["smartcore-logistic"],
                "code": [],
                "env": [],
                "secrets": [],
                "connections": [],
                "tls_files": [],
            })
        };

        // 1. Malformed manifest fails first.
        let bad_manifest = Artifact::new(
            ArtifactId::from_bytes([3; 32]),
            Manifest::new(ArtifactKind::Package, "dir").with_flavor(crate::GRAPH_FLAVOR),
        );
        let e = prepare_with(
            &launcher(Transport::Grpc),
            &common("a", 80),
            &bad_manifest,
            &ctx_with(MemorySecretProvider::default()),
            false,
            &predictors,
            |_| Err(VarError::NotPresent),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("`metadata.inference`"), "{e}");

        // 2. Unsupported source fails before permissions.
        let mut mqtt = base_summary();
        mqtt["source"] = json!("std/source.mqtt");
        mqtt["code"] = json!(["step"]);
        let e = prepare_with(
            &launcher(Transport::Http),
            &common("a", 80),
            &graph_artifact(mqtt),
            &ctx_with(MemorySecretProvider::default()),
            false,
            &predictors,
            |_| Err(VarError::NotPresent),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("std/source.mqtt"), "{e}");

        // 3. `with.transport` is refused on a graph package.
        let mut with_t = common("a", 80);
        with_t.transport = Some(Transport::Http);
        let e = prepare_with(
            &launcher(Transport::Http),
            &with_t,
            &graph_artifact(base_summary()),
            &ctx_with(MemorySecretProvider::default()),
            false,
            &predictors,
            |_| Err(VarError::NotPresent),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("remove `with.transport`"), "{e}");

        // 4. Permissions fail before `InferencePackage::load` (the artifact is not even in `store`).
        let mut unsafe_summary = base_summary();
        unsafe_summary["flavors"] = json!(["unsafe-pkl"]);
        unsafe_summary["env"] = json!(["NEEDED"]);
        let e = prepare_with(
            &launcher(Transport::Grpc),
            &common("a", 80),
            &graph_artifact(unsafe_summary),
            &ctx_with(MemorySecretProvider::default()),
            false,
            &predictors,
            |_| Err(VarError::NotPresent),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(e.contains("with.trust_unsafe_flavors: true"), "{e}");
        assert!(e.contains("with.trust_package_io: true"), "{e}");
        assert!(!e.contains("--trust-unsafe-flavors"), "{e}");
        assert!(!e.contains("--trust-package-io"), "{e}");
        assert!(!e.contains("--require-signature"), "{e}");

        // 5. Tampered package passes step 1 and is caught by `InferencePackage::load`.
        let id = store
            .put(
                Manifest::new(ArtifactKind::Package, "dir")
                    .with_flavor(crate::GRAPH_FLAVOR)
                    .with_metadata_entry(crate::inference::SUMMARY, base_summary()),
                PayloadSource::Bytes(b"not a package"),
            )
            .await
            .unwrap();
        let stored = store.get(&id).await.unwrap().unwrap();
        let e = prepare_with(
            &launcher(Transport::Grpc),
            &common("a", 80),
            &stored,
            &ctx_with(MemorySecretProvider::default()),
            false,
            &predictors,
            |_| Ok("v".into()),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("package.json"), "{e}");

        // 6. Runtime env, secrets, and Docker `tls_files`.
        let mut with_io = base_summary();
        with_io["env"] = json!(["APP_URL"]);
        with_io["secrets"] = json!(["API_KEY"]);
        with_io["tls_files"] = json!(["/etc/ca.pem"]);
        let s = Summary::parse(&with_io).unwrap();
        let no_secrets = ctx_with(MemorySecretProvider::default());
        let with_secrets =
            ctx_with(MemorySecretProvider::default().with_secret("API_KEY", "s3cret"));

        let e = check_runtime_env(&s, &with_secrets, false, &|_| Err(VarError::NotPresent))
            .unwrap_err();
        assert!(
            e.to_string()
                .contains("missing environment variable `APP_URL`"),
            "{e}"
        );
        let e = check_runtime_env(&s, &no_secrets, false, &|_| Ok("http://x".into())).unwrap_err();
        assert!(e.to_string().contains("API_KEY"), "{e}");
        assert!(check_runtime_env(&s, &with_secrets, false, &|_| Ok("http://x".into())).is_ok());
        let e = check_runtime_env(&s, &with_secrets, true, &|_| Ok("http://x".into())).unwrap_err();
        assert!(
            e.to_string().contains("TLS files") && e.to_string().contains("/etc/ca.pem"),
            "{e}"
        );
    }
}
