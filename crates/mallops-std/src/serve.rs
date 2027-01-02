//! HTTP/JSON inference server for a `package` artifact (`mallops serve`, outside the DAG,
//! ADR-0007 D5).
//!
//! [`Server::load`] materializes the package in a temporary directory owned by the server, picks
//! the predictor by flavor through [`PredictorRegistry::get`] (code-executing flavors need
//! [`ServeOptions::trust_unsafe_flavors`], ADR-0007 D7), loads the optional fitted transform and
//! the model. [`Server::run`] serves until the shutdown future resolves.
//!
//! A package made from the section `inference` (flavor [`GRAPH_FLAVOR`], ADR-0024) holds a graph:
//! the rows of a request go through its nodes, and the answer is what reaches its sink.
//!
//! Endpoints:
//! - `GET /health` → `200 {"status":"ok","package":ID,"flavor":F,"pid":PID}` (`pid` is the server's process id; `package` and `flavor` are
//!   `null` until the first package is loaded); no auth, timeout or concurrency limit, so a
//!   liveness probe never gets `503` from a busy server.
//! - `GET /ready` → `503 {"status":"loading"}` until the first package is loaded, then
//!   `200 {"status":"ready","package":ID,"flavor":F}` (also during a hot swap); same exemptions
//!   as `/health`.
//! - `POST /predict`: a JSON object is one row and returns one object; an array of objects is a
//!   batch and returns an array in the same order. With a transform the rows go through
//!   [`FittedTransform::apply_json`] and the model's `io_schema.input` columns are sent to the
//!   predictor. Errors are `{"error": msg}`: `400` bad JSON or transform input, `401` missing or
//!   wrong `Authorization: Bearer` token, `413` body over [`ServeOptions::max_body_bytes`], `503`
//!   concurrency limit reached or no package loaded yet, `504` timeout, `500` predictor failure
//!   (generic message). A `504` does not stop the computation, which keeps its concurrency slot
//!   until it ends; in a graph no other node starts. A `400` of a node of a graph also has `node`
//!   and, if a single row is refused, its `index`.
//!
//! - `GET /metrics` → Prometheus text format 0.0.4 (`mallops_serve_*`, see `docs/reference/serve.md`); the same
//!   Bearer token as `/predict` when set, but no timeout, concurrency permit or `/predict` count.
//!   Labels come from closed sets only, never from request data. Over gRPC the endpoint is a separate
//!   HTTP listener ([`Server::run_grpc_with_metrics`]).
//! - `GET /monitor` → drift state by monitor node: `{"package":ID,"nodes":{"<id>":…}}`
//!   (`"nodes":{}` without monitors; node `"profile"` for a 0.2 package with a profile, see
//!   `docs/reference/serve.md`); same token and listener as `/metrics`. `503` while no package is
//!   loaded.
//!
//! Input drift: in a 0.2 package, accepted `/predict` rows are counted before the transform
//! against the profile's bounds; in a graph, each monitor node counts the rows it receives, and
//! only after the request succeeds. A column that starts or stops drifting is logged at WARN.
//!
//! Dynamic batching ([`ServeOptions::max_batch_size`] > 1): `/predict` rows are queued and one
//! task calls the predictor once per batch (flushed at `max_batch_size` rows or
//! `max_batch_delay` after the first queued request); each caller gets back its own rows. If a
//! multi-request batch fails, its requests are retried one by one so a bad request does not fail
//! the others. In a graph only the calls of the model are joined, so it must have exactly one: the
//! other nodes see one request at a time.
//!
//! Request logs (`tracing` INFO) carry only method, path, status, latency and byte sizes, never
//! bodies; the predictor error of a `500` is logged at WARN and may quote the worker's stderr.
//!
//! gRPC (feature `serve-grpc`): [`Server::run_grpc`] serves the same `/predict` logic as
//! `mallops.v1.Predictor/Predict` plus `grpc.health.v1.Health`; codes and health in `docs/reference/serve.md`.
//!
//! MQTT 5 (feature `serve-mqtt`): [`Server::run_mqtt`] subscribes to `request_topic` once a
//! package is loaded, runs the same `/predict` logic on each message, publishes predictions to
//! `response_topic` (or the MQTT 5 response topic) and errors to `error_topic` with correlation
//! properties, and optionally publishes drift events to `drift_topic` and `/metrics` + `/monitor`
//! on a separate HTTP listener.
//!
//! Drift webhook (feature `serve-on-drift`, [`ServeOptions::on_drift`]): a `/predict` that makes
//! at least one column start drifting sends one POST
//! `{"source":"mallops-serve","status":"firing","package":ID,"columns":[…]}`, without waiting for it:
//! 5 s timeout, no retry, no redirects; recovery sends nothing.
//!
//! Signatures (feature `signing`, `ServeOptions::require_signature`): a package without a valid
//! signature by a trusted key is refused, at startup and at every swap.
//!
//! Permissions (ADR-0024 D14): a graph that runs its own code needs
//! [`ServeOptions::trust_unsafe_flavors`]; one that uses variables, secrets, connections or TLS
//! files of this machine needs [`ServeOptions::trust_package_io`] or a required signature. Checked
//! before the download by [`ServeOptions::check`], then again on the contents.
//!
//! Hot swap: [`ServeHandle::swap`] builds the new state completely, then swaps it atomically;
//! requests in flight finish on the old state, which is freed with its last reference. What needs a
//! restart (another source, another sink, more of the machine) is refused.

use std::fmt;
use std::future::Future;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use axum::body::{Bytes, HttpBody};
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Router};
#[cfg(feature = "preprocess-tabular")]
use mallops_core::Manifest;
#[cfg(feature = "serve-mqtt")]
use mallops_core::config::MqttConfig;
use mallops_core::{
    ArtifactId, ArtifactStore, BoxFuture, CancelSource, CancelToken, Error, MemorySecretProvider,
    Secret, SecretProvider,
};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::Instant as TokioInstant;

#[cfg(feature = "preprocess-tabular")]
use crate::FittedTransform;
use crate::inference::trust::Summary;
use crate::inference::{Call, Failure, FailureKind, Graph, Model, Row, SUMMARY};
use crate::predictor::{PredictInput, PredictorRegistry};
use crate::{GRAPH_FLAVOR, InferencePackage, Package};

pub(crate) mod drift;
#[cfg(feature = "serve-grpc")]
mod grpc;
mod metrics;
#[cfg(feature = "serve-mqtt")]
mod mqtt;

use drift::Drift;
use metrics::Metrics;

/// Options of [`Server::new`] and [`Server::load`].
#[derive(Clone)]
#[non_exhaustive]
pub struct ServeOptions {
    /// Address to bind; [`Server`] does not use it (the caller binds the listener).
    pub host: String,
    /// Port to bind; [`Server`] does not use it (the caller binds the listener).
    pub port: u16,
    /// Largest accepted `/predict` body; larger ones get `413`.
    pub max_body_bytes: usize,
    /// Per-request timeout of `/predict` (`504`).
    pub timeout: Duration,
    /// Concurrent `/predict` requests; more get `503`.
    pub max_concurrency: usize,
    /// Allow flavors that execute code from the artifact (ADR-0007 D7).
    pub trust_unsafe_flavors: bool,
    /// Allow a graph that uses variables, secrets, connections or TLS files of this machine
    /// (ADR-0024 D14), also without a signature.
    pub trust_package_io: bool,
    /// Bearer token required by `/predict`, `/metrics` and `/monitor`; `None` disables auth.
    pub auth_token: Option<Secret>,
    /// Provider for secrets required by graph nodes (such as `std/external` `secrets:`); `None`
    /// resolves no secrets.
    pub secrets: Option<Arc<dyn SecretProvider>>,
    /// Dynamic batching: most rows sent to the predictor in one call. `1` (default) disables it;
    /// `0` is rejected.
    pub max_batch_size: usize,
    /// Dynamic batching: longest a request waits in the queue for more rows, counted from the
    /// first one (default 5 ms). Used only when `max_batch_size > 1`, where it must be below
    /// [`ServeOptions::timeout`].
    pub max_batch_delay: Duration,
    /// URL told with a POST when input columns start drifting; `None` (default) sends nothing.
    /// No userinfo, query or fragment.
    #[cfg(feature = "serve-on-drift")]
    pub on_drift: Option<String>,
    /// Bearer token of that POST; needs `on_drift` with `https` or a loopback host.
    #[cfg(feature = "serve-on-drift")]
    pub on_drift_token: Option<Secret>,
    /// Serve only packages with a valid signature by one of these keys, checked before the package
    /// is downloaded, at the first load and at every swap; `None` (default) checks nothing.
    #[cfg(feature = "signing")]
    pub require_signature: Option<crate::signing::TrustedKeys>,
}

impl fmt::Debug for ServeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("ServeOptions");
        s.field("host", &self.host)
            .field("port", &self.port)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("timeout", &self.timeout)
            .field("max_concurrency", &self.max_concurrency)
            .field("trust_unsafe_flavors", &self.trust_unsafe_flavors)
            .field("trust_package_io", &self.trust_package_io)
            .field("auth_token", &self.auth_token)
            .field("max_batch_size", &self.max_batch_size)
            .field("max_batch_delay", &self.max_batch_delay);
        #[cfg(feature = "serve-on-drift")]
        s.field("on_drift", &self.on_drift)
            .field("on_drift_token", &self.on_drift_token);
        #[cfg(feature = "signing")]
        s.field("require_signature", &self.require_signature);
        s.finish_non_exhaustive()
    }
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 8080,
            max_body_bytes: 10 * 1024 * 1024,
            timeout: Duration::from_secs(30),
            max_concurrency: 64,
            trust_unsafe_flavors: false,
            trust_package_io: false,
            auth_token: None,
            secrets: None,
            max_batch_size: 1,
            max_batch_delay: Duration::from_millis(5),
            #[cfg(feature = "serve-on-drift")]
            on_drift: None,
            #[cfg(feature = "serve-on-drift")]
            on_drift_token: None,
            #[cfg(feature = "signing")]
            require_signature: None,
        }
    }
}

impl ServeOptions {
    /// Checks the signature of package `id`, if required, and whether these options allow what it
    /// asks for (ADR-0024 D14). It downloads nothing and resolves no variable. Returns the `use` of
    /// the source of a graph, `None` for a package without one (`std/package`).
    ///
    /// [`ServeHandle::swap`] does the same check: this one is for what comes before it, such as
    /// opening the listener.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `id` is not a package, has no signature by a required key, or asks for
    /// something not allowed (the message has all of it, by name); [`Error::Runtime`] if the
    /// manifest of a graph does not say what it asks for.
    pub async fn check(
        &self,
        store: &dyn ArtifactStore,
        id: &ArtifactId,
        predictors: &PredictorRegistry,
    ) -> Result<Option<String>, Error> {
        #[cfg(feature = "signing")]
        if let Some(keys) = &self.require_signature {
            crate::signing::verify(store, id, keys).await?;
        }
        let package = crate::package::find(store, id).await?;
        let manifest = package.manifest();
        if manifest.flavor.as_deref() != Some(GRAPH_FLAVOR) {
            return Ok(None);
        }
        let summary = manifest.metadata.get(SUMMARY).unwrap_or(&Value::Null);
        Ok(Some(self.allow(id, summary, predictors)?.source))
    }

    /// Refuses the graph `id` if `summary` asks for something these options do not allow. A
    /// required signature must be already verified.
    fn allow(
        &self,
        id: &ArtifactId,
        summary: &Value,
        predictors: &PredictorRegistry,
    ) -> Result<Summary, Error> {
        let summary = Summary::parse(summary)?;
        #[cfg(feature = "signing")]
        let signed = self.require_signature.is_some();
        #[cfg(not(feature = "signing"))]
        let signed = false;

        if let Some(denied) = summary.check(
            predictors,
            self.trust_unsafe_flavors,
            self.trust_package_io || signed,
        ) {
            return Err(denied.error(
                id,
                "Pass --trust-unsafe-flavors: a signature is not enough.",
                "Sign it and use --require-signature, or pass --trust-package-io.",
            ));
        }
        Ok(summary)
    }
}

/// One loaded package.
struct LoadedState {
    id: ArtifactId,
    flavor: String,
    io_schema: Option<Value>,
    form: Form,
    /// Shared with the models, which may outlive the state in the batching queue.
    _dir: Arc<tempfile::TempDir>,
}

/// What a package holds.
enum Form {
    Package(Arc<Packaged>),
    Graph {
        graph: Arc<Graph>,
        /// Source and sinks, which a swap cannot change.
        ends: Value,
        summary: Box<Summary>,
    },
}

/// A package of 0.2: one model and at most one transform.
struct Packaged {
    #[cfg(feature = "preprocess-tabular")]
    manifest: Manifest,
    #[cfg(feature = "preprocess-tabular")]
    transform: Option<FittedTransform>,
    model: Arc<Model>,
    /// `None` when the package has no input profile.
    drift: Option<Drift>,
}

impl LoadedState {
    /// `old` is the package in service, which the new one must be able to replace.
    async fn load(
        store: &dyn ArtifactStore,
        id: &ArtifactId,
        predictors: &PredictorRegistry,
        shared: &Shared,
        old: Option<&Self>,
    ) -> Result<Self, Error> {
        let policy = &shared.policy;
        let trust = policy.trust_unsafe_flavors;
        // Before the fetch: nothing of a refused package is downloaded or parsed.
        let is_graph = policy.check(store, id, predictors).await?.is_some();
        let restart = |why: &str| {
            Error::Config(format!(
                "package {id} cannot replace the one in service, restart the server to serve it: \
                 {why}"
            ))
        };
        if old.is_some_and(|o| matches!(o.form, Form::Graph { .. }) != is_graph) {
            return Err(restart(
                "only one of the two is made from the section `inference`",
            ));
        }
        let dir = tempfile::tempdir()
            .map_err(|e| Error::Runtime(format!("cannot create a temporary directory: {e}")))?;
        let dir = Arc::new(dir);
        let dest = dir.path().join("package");
        let (flavor, io_schema, form) = if is_graph {
            let pkg = InferencePackage::load(store, id, &dest).await?;
            // Again on what the contents ask for: the first manifest was not verified.
            let summary = policy.allow(id, pkg.summary(), predictors)?;
            let ends = pkg.ends();
            #[cfg(not(feature = "serve-grpc"))]
            for (node, end) in ends.as_object().into_iter().flatten() {
                use crate::inference::SOURCE_GRPC;
                if end["use"] == SOURCE_GRPC {
                    return Err(Error::Config(format!(
                        "this build cannot run `{SOURCE_GRPC}` (node `{node}`)"
                    )));
                }
            }
            if let Some(Form::Graph {
                ends: old_ends,
                summary: old_summary,
                ..
            }) = old.map(|o| &o.form)
            {
                if ends != *old_ends {
                    return Err(restart("its source or its sinks are different"));
                }
                let more = summary.io_beyond(old_summary);
                if !more.is_empty() {
                    return Err(restart(&format!("it also uses\n{}", more.trim_end())));
                }
            }
            let models = pkg.models();
            if shared.queue.is_some() && models != 1 {
                let why =
                    format!("has {models} models: --max-batch-size above 1 needs exactly one");
                return Err(match old {
                    Some(_) => restart(&format!("it {why}")),
                    None => Error::Config(format!("package {id} {why}")),
                });
            }
            let io_schema = pkg.io_schema().clone();
            let empty_secrets = MemorySecretProvider::default();
            let secrets: &dyn SecretProvider = policy.secrets.as_deref().unwrap_or(&empty_secrets);
            let graph = Graph::load(
                pkg,
                Arc::clone(&dir) as _,
                dir.path(),
                predictors,
                secrets,
                trust,
            )
            .await?;
            let form = Form::Graph {
                graph: Arc::new(graph),
                ends,
                summary: Box::new(summary),
            };
            (GRAPH_FLAVOR.to_owned(), Some(io_schema), form)
        } else {
            let pkg = Package::load(store, id, &dest).await?;
            #[cfg(not(feature = "preprocess-tabular"))]
            pkg.ensure_no_transform(id)?;
            let form = Packaged::load(&pkg, Arc::clone(&dir), predictors, trust).await?;
            let form = Form::Package(Arc::new(form));
            (pkg.flavor().to_owned(), pkg.io_schema().cloned(), form)
        };
        Ok(Self {
            id: *id,
            flavor,
            io_schema,
            form,
            _dir: dir,
        })
    }

    /// Logs, once for each node, what its rules do not check on the requests.
    #[cfg(feature = "validate")]
    fn log_unchecked(&self) {
        let Form::Graph { graph, .. } = &self.form else {
            return;
        };
        let list = |v: &[String]| (!v.is_empty()).then(|| v.join(", "));
        for u in &graph.unchecked {
            let (build_only, absent) = (list(&u.build_only), list(&u.absent));
            if build_only.is_some() || absent.is_some() {
                // Not with `%`: the names come from the package and must be escaped.
                tracing::info!(
                    node = u.node,
                    only_in_build = build_only,
                    absence_not_checked = absent,
                    "limits of the validation rules on requests"
                );
            }
        }
    }
}

impl Packaged {
    /// Loads the contents of `pkg`, which are in `dir`.
    async fn load(
        pkg: &Package,
        dir: Arc<tempfile::TempDir>,
        predictors: &PredictorRegistry,
        trust: bool,
    ) -> Result<Self, Error> {
        let predictor = predictors.get(pkg.flavor(), trust)?;
        #[cfg(feature = "preprocess-tabular")]
        let transform = pkg
            .transform()
            .map(|(_, d)| FittedTransform::from_dir(&d))
            .transpose()?;
        let drift = pkg
            .profile()
            .map(|(_, d)| Drift::load(&d, pkg.io_schema()))
            .transpose()?;
        let predictor = predictor.load(pkg.model(), &pkg.model_dir()).await?;
        Ok(Self {
            #[cfg(feature = "preprocess-tabular")]
            manifest: pkg.model().manifest().clone(),
            #[cfg(feature = "preprocess-tabular")]
            transform,
            model: Arc::new(Model {
                predictor,
                _dir: dir,
            }),
            drift,
        })
    }

    /// The predictor inputs for `rows` (JSON objects): through the transform when there is one.
    fn inputs(&self, rows: Vec<Value>) -> Result<Vec<PredictInput>, Fail> {
        #[cfg(feature = "preprocess-tabular")]
        let rows = match &self.transform {
            None => rows,
            Some(t) => {
                let batch = t
                    .apply_json(&Value::Array(rows))
                    .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
                crate::rows::feature_names(&self.manifest, &batch, t.target())
                    .and_then(|names| crate::rows::rows(&batch, &names))
                    .map_err(internal)?
            }
        };
        Ok(rows.into_iter().map(PredictInput::Json).collect())
    }
}

/// A queued call of `model`. It keeps the model, not the state: the caller may be gone.
struct Entry {
    model: Arc<Model>,
    inputs: Vec<PredictInput>,
    reply: oneshot::Sender<Result<Vec<PredictInput>, Error>>,
    cancel: CancelToken,
    _permit: Permit,
}

impl Entry {
    /// Nobody waits for the answer any more (timeout).
    fn gone(&self) -> bool {
        self.reply.is_closed() || self.cancel.is_cancelled()
    }
}

/// Cancels when dropped, which [`CancelSource`] does not do.
struct CancelOnDrop(CancelSource);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// A `/predict` concurrency slot. The work of a request (parse, prediction task, batch queue entry)
/// owns it, so a `504` drops the request but the slot is freed only when the computation ends:
/// otherwise the limit would no longer bound CPU and memory. (`Arc`: axum extensions are `Clone`.)
type Permit = Arc<OwnedSemaphorePermit>;

/// State shared by the server and its [`ServeHandle`]s.
struct Shared {
    /// `None` until the first package is loaded.
    current: RwLock<Option<Arc<LoadedState>>>,
    /// Serializes swaps (and the id comparison).
    swapping: Mutex<()>,
    /// The options that [`ServeOptions::check`] reads; the others are the defaults.
    policy: ServeOptions,
    /// Queue of the batching task; `None` when batching is off.
    queue: Option<mpsc::Sender<Entry>>,
    /// Becomes `true` at the first successful swap (gRPC health).
    loaded: watch::Sender<bool>,
    metrics: Arc<Metrics>,
    #[cfg(feature = "serve-on-drift")]
    on_drift: Option<drift::OnDrift>,
    #[cfg(feature = "serve-mqtt")]
    mqtt_drift: std::sync::OnceLock<mpsc::Sender<Vec<u8>>>,
}

/// Swaps the served package while the server runs (cheap to clone).
#[derive(Clone)]
pub struct ServeHandle(Arc<Shared>);

impl ServeHandle {
    fn current(&self) -> Option<Arc<LoadedState>> {
        // Clone and release: the lock is never held across an await.
        self.0
            .current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Loads package `id` with the server's trust and signature policy and swaps it in atomically; requests in
    /// flight finish on the old package. Returns `false` (and does nothing) if `id` is already
    /// served. Swaps are serialized. On a server created with [`Server::new`] the first swap is
    /// the initial load.
    ///
    /// # Errors
    ///
    /// Any [`Error`] of [`Server::load`]; [`Error::Config`] that says to restart, if a graph would
    /// replace a package without one or the reverse, if source or sinks differ (id, `use`, `with`),
    /// or if the new graph uses variables, secrets, connections or TLS files that the current one
    /// does not. The current package stays in service and the error is also logged at WARN.
    pub async fn swap(
        &self,
        store: &dyn ArtifactStore,
        id: &ArtifactId,
        predictors: &PredictorRegistry,
    ) -> Result<bool, Error> {
        let _serial = self.0.swapping.lock().await;
        let old = self.current();
        if old.as_ref().is_some_and(|o| o.id == *id) {
            return Ok(false);
        }
        let new = match LoadedState::load(store, id, predictors, &self.0, old.as_deref()).await {
            Ok(s) => Arc::new(s),
            Err(e) => {
                self.0.metrics.swap(false);
                match &old {
                    Some(o) => {
                        tracing::warn!(package = %id, error = %e, "swap failed, still serving {}", o.id);
                    }
                    None => tracing::warn!(package = %id, error = %e, "initial load failed"),
                }
                return Err(e);
            }
        };
        match &old {
            Some(o) if new.io_schema != o.io_schema => {
                tracing::warn!(old = %o.id, new = %id, "the new package has a different io_schema");
            }
            _ => {}
        }
        *self
            .0
            .current
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&new));
        self.0.loaded.send_replace(true);
        self.0.metrics.swap(true);
        match &old {
            Some(o) => tracing::info!(old = %o.id, new = %id, "package swapped"),
            None => tracing::info!(package = %id, "package loaded"),
        }
        #[cfg(feature = "validate")]
        new.log_unchecked();
        // ponytail: the last Arc removes the old package dir synchronously on this thread
        // (large models = a short stall); move it to spawn_blocking if that matters.
        Ok(true)
    }
}

/// Limits of `/predict`, outside the swapped state.
struct Guard {
    timeout: Duration,
    permits: Arc<Semaphore>,
    /// BLAKE3 of the token: `Hash` equality is constant-time.
    token: Option<blake3::Hash>,
    metrics: Arc<Metrics>,
}

/// An inference server for one package (swappable through [`Server::handle`]).
pub struct Server {
    handle: ServeHandle,
    guard: Arc<Guard>,
    max_concurrency: usize,
    max_body_bytes: usize,
    /// Receiver of the batching queue (taken by `run`) with the batch limits.
    queue_rx: Option<mpsc::Receiver<Entry>>,
    max_batch_size: usize,
    max_batch_delay: Duration,
    /// How long `run` waits for running computations after the shutdown (`DRAIN_LIMIT`).
    drain_limit: Duration,
}

/// Longest wait for running computations at shutdown.
// ponytail: fixed 30 s, an option if a deployment needs another bound.
const DRAIN_LIMIT: Duration = Duration::from_secs(30);

impl Server {
    /// Loads package `id` from `store` into a temporary directory owned by the server, gates its
    /// flavor, and loads its transform and model: [`Server::new`] plus the first
    /// [`ServeHandle::swap`].
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `id` is not a package, has no signature by a required key, the flavor has no predictor or needs trust,
    /// the package has a transform without the `preprocess-tabular` feature, or the options are
    /// invalid (see [`Server::new`]); any other [`Error`] of the load.
    pub async fn load(
        store: &dyn ArtifactStore,
        id: &ArtifactId,
        predictors: &PredictorRegistry,
        opts: ServeOptions,
    ) -> Result<Self, Error> {
        let server = Self::new(opts)?;
        server.handle.swap(store, id, predictors).await?;
        Ok(server)
    }

    /// A server with no package yet: `/ready` and `/predict` answer `503` until the first
    /// [`ServeHandle::swap`] succeeds.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the auth token is empty, `max_concurrency` or `max_batch_size` is 0,
    /// or `max_batch_size > 1` with `max_batch_delay >= timeout`. With `serve-on-drift`, also
    /// if `on_drift` is not an acceptable URL, or `on_drift_token` is empty, set without
    /// `on_drift`, or would cross a non-loopback host in clear text.
    pub fn new(opts: ServeOptions) -> Result<Self, Error> {
        let token = match &opts.auth_token {
            Some(t) if t.expose().trim().is_empty() => {
                return Err(Error::Config("the auth token is empty".into()));
            }
            Some(t) => Some(blake3::hash(t.expose().as_bytes())),
            None => None,
        };
        if opts.max_concurrency == 0 {
            return Err(Error::Config("max_concurrency must be at least 1".into()));
        }
        if opts.max_batch_size == 0 {
            return Err(Error::Config("max_batch_size must be at least 1".into()));
        }
        let batch = opts.max_batch_size > 1;
        if batch && opts.max_batch_delay >= opts.timeout {
            return Err(Error::Config(
                "max_batch_delay must be below the request timeout".into(),
            ));
        }
        // The queue holds at most one entry per permit: the semaphore is the backpressure.
        let (queue, queue_rx) = if batch {
            let (tx, rx) = mpsc::channel(opts.max_concurrency);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        #[cfg(feature = "serve-on-drift")]
        let on_drift = match (&opts.on_drift, &opts.on_drift_token) {
            (Some(url), token) => Some(drift::OnDrift::new(url, token.as_ref())?),
            (None, Some(_)) => {
                return Err(Error::Config("`on_drift_token` needs `on_drift`".into()));
            }
            (None, None) => None,
        };
        let metrics = Arc::new(Metrics::new());
        Ok(Self {
            handle: ServeHandle(Arc::new(Shared {
                current: RwLock::new(None),
                swapping: Mutex::new(()),
                policy: ServeOptions {
                    trust_unsafe_flavors: opts.trust_unsafe_flavors,
                    trust_package_io: opts.trust_package_io,
                    secrets: opts.secrets,
                    #[cfg(feature = "signing")]
                    require_signature: opts.require_signature,
                    ..ServeOptions::default()
                },
                queue,
                loaded: watch::Sender::new(false),
                metrics: Arc::clone(&metrics),
                #[cfg(feature = "serve-on-drift")]
                on_drift,
                #[cfg(feature = "serve-mqtt")]
                mqtt_drift: std::sync::OnceLock::new(),
            })),
            guard: Arc::new(Guard {
                timeout: opts.timeout,
                permits: Arc::new(Semaphore::new(opts.max_concurrency)),
                token,
                metrics,
            }),
            max_concurrency: opts.max_concurrency,
            max_body_bytes: opts.max_body_bytes,
            queue_rx,
            max_batch_size: opts.max_batch_size,
            max_batch_delay: opts.max_batch_delay,
            drain_limit: DRAIN_LIMIT,
        })
    }

    /// A handle to swap the served package.
    #[must_use]
    pub fn handle(&self) -> ServeHandle {
        self.handle.clone()
    }

    /// Serves on `listener` until `shutdown` resolves, then finishes the requests in flight and
    /// waits (at most 30 s) for the computations still running, timed-out ones included. The package (predictor
    /// and directory) is freed when the last [`ServeHandle`] drops.
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if the listener fails.
    pub async fn run(
        mut self,
        listener: tokio::net::TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), Error> {
        self.spawn_batcher();
        let drained = drain(
            Arc::clone(&self.guard.permits),
            self.max_concurrency,
            self.drain_limit,
        );
        let predict = post(predict)
            .layer(DefaultBodyLimit::max(self.max_body_bytes))
            .layer(from_fn_with_state(Arc::clone(&self.guard), guard));
        let app = Router::new()
            .route("/health", get(health))
            .route("/ready", get(ready))
            .route("/predict", predict)
            .with_state(self.handle.clone())
            .merge(metrics_router(&self.handle, &self.guard));
        let res = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown)
            .await
            .map_err(|e| Error::Runtime(format!("serve: {e}")));
        drained.await;
        res
    }

    /// Like [`Server::run`], over gRPC: `mallops.v1.Predictor` and `grpc.health.v1.Health`
    /// (see the module docs).
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if the listener fails.
    #[cfg(feature = "serve-grpc")]
    pub async fn run_grpc(
        self,
        listener: tokio::net::TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), Error> {
        self.run_grpc_inner(listener, None, shutdown).await
    }

    /// Like [`Server::run_grpc`], plus an HTTP listener that serves only `GET /metrics` and
    /// `GET /monitor` (same Bearer token as `Predict`, same shutdown).
    ///
    /// The metrics listener stops with the gRPC one, so a scrape in progress at shutdown may be cut.
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if the gRPC listener fails.
    #[cfg(feature = "serve-grpc")]
    pub async fn run_grpc_with_metrics(
        self,
        listener: tokio::net::TcpListener,
        metrics: tokio::net::TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), Error> {
        self.run_grpc_inner(listener, Some(metrics), shutdown).await
    }

    #[cfg(feature = "serve-grpc")]
    async fn run_grpc_inner(
        mut self,
        listener: tokio::net::TcpListener,
        metrics: Option<tokio::net::TcpListener>,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), Error> {
        self.spawn_batcher();
        let drained = drain(
            Arc::clone(&self.guard.permits),
            self.max_concurrency,
            self.drain_limit,
        );
        // The metrics listener is secondary: it ends with gRPC (dropped when `select!` returns),
        // so a half-open scrape connection cannot hold the shutdown. A scrape in progress at
        // shutdown may be cut.
        let scrape = run_metrics_listener(metrics, &self.handle, &self.guard);
        let res = tokio::select! {
            r = grpc::run(self.handle, self.guard, self.max_body_bytes, listener, shutdown) => r,
            () = scrape => Err(Error::Runtime("serve: metrics listener stopped".into())),
        };
        drained.await;
        res
    }

    /// Like [`Server::run`], over MQTT 5: subscribes to `config.request_topic`, runs inference,
    /// and publishes predictions, errors, and optional drift events (ADR-0009 D3).
    ///
    /// When `metrics` is `Some`, also serves `GET /metrics` and `GET /monitor` over HTTP on that
    /// listener (same Bearer token as `/predict`, same shutdown).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `config` is invalid, [`Error::Secret`] if a configured secret cannot
    /// be resolved, or [`Error::Runtime`] on broker or transport failure.
    #[cfg(feature = "serve-mqtt")]
    pub async fn run_mqtt(
        self,
        config: &MqttConfig,
        secrets: &dyn SecretProvider,
        metrics: Option<tokio::net::TcpListener>,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), Error> {
        self.run_mqtt_inner(config, secrets, metrics, shutdown, mqtt::Timing::default())
            .await
    }

    #[cfg(feature = "serve-mqtt")]
    async fn run_mqtt_inner(
        mut self,
        config: &MqttConfig,
        secrets: &dyn SecretProvider,
        metrics: Option<tokio::net::TcpListener>,
        shutdown: impl Future<Output = ()> + Send + 'static,
        timing: mqtt::Timing,
    ) -> Result<(), Error> {
        let (validated, opts) =
            mqtt::prepare(config, secrets, self.max_concurrency, self.max_body_bytes)?;
        let drift_rx = if validated.has_drift_topic() {
            let (tx, rx) = mpsc::channel(mqtt::DRIFT_CHANNEL_CAPACITY);
            let _ = self.handle.0.mqtt_drift.set(tx);
            Some(rx)
        } else {
            None
        };
        self.spawn_batcher();
        let drained = drain(
            Arc::clone(&self.guard.permits),
            self.max_concurrency,
            self.drain_limit,
        );
        let scrape = run_metrics_listener(metrics, &self.handle, &self.guard);
        let res = tokio::select! {
            r = mqtt::run(
                self.handle,
                self.guard,
                self.max_concurrency,
                self.max_body_bytes,
                self.drain_limit,
                validated,
                opts,
                drift_rx,
                shutdown,
                timing,
            ) => r,
            () = scrape => Err(Error::Runtime("serve: metrics listener stopped".into())),
        };
        drained.await;
        res
    }

    fn spawn_batcher(&mut self) {
        if let Some(rx) = self.queue_rx.take() {
            // The task owns only the receiver: it ends when the last sender (in `Shared`) drops.
            tokio::spawn(batch_loop(
                rx,
                self.max_batch_size,
                self.max_batch_delay,
                Arc::clone(&self.guard.metrics),
            ));
        }
    }
}

/// Runs the secondary HTTP `/metrics` + `/monitor` listener for gRPC/MQTT, or stays pending
/// when no listener was configured.
#[cfg(any(feature = "serve-grpc", feature = "serve-mqtt"))]
fn run_metrics_listener(
    metrics: Option<tokio::net::TcpListener>,
    handle: &ServeHandle,
    guard: &Arc<Guard>,
) -> impl Future<Output = ()> + use<> {
    let serve = metrics.map(|m| axum::serve(m, metrics_router(handle, guard)));
    async move {
        match serve {
            Some(s) => drop(s.await),
            None => std::future::pending().await,
        }
    }
}

/// Resolves once all `n` permits are back, i.e. no computation is running: `run` returns only then,
/// while the runtime is still alive for them. After `limit` it warns with the number of
/// computations still running and returns anyway.
async fn drain(permits: Arc<Semaphore>, n: usize, limit: Duration) {
    // `acquire_many` takes a `u32`: more permits than that is not a real configuration.
    let k = u32::try_from(n).unwrap_or(u32::MAX);
    if tokio::time::timeout(limit, permits.acquire_many(k))
        .await
        .is_err()
    {
        tracing::warn!(
            running = n.saturating_sub(permits.available_permits()),
            "shutdown: computations still running after {limit:?}, not waiting for them"
        );
    }
}

fn error(status: StatusCode, msg: &str) -> Response {
    (status, axum::Json(json!({ "error": msg }))).into_response()
}

/// A failed `/predict`: status and client message.
#[derive(Debug, Serialize)]
struct Fail {
    #[serde(skip)]
    status: StatusCode,
    error: String,
    /// The node of a graph that refused the request.
    #[serde(skip_serializing_if = "Option::is_none")]
    node: Option<String>,
    /// The refused row, if it is a single one.
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<usize>,
}

impl From<(StatusCode, String)> for Fail {
    fn from((status, error): (StatusCode, String)) -> Self {
        Self {
            status,
            error,
            node: None,
            index: None,
        }
    }
}

impl From<Failure> for Fail {
    fn from(f: Failure) -> Self {
        match f.kind {
            FailureKind::Refused => Self {
                status: StatusCode::BAD_REQUEST,
                error: f.message,
                node: Some(f.node),
                index: f.index,
            },
            #[cfg(feature = "external")]
            FailureKind::ScriptError => Self {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                error: f.message,
                node: Some(f.node),
                index: None,
            },
            FailureKind::Failed => internal(Error::Runtime(f.message)),
            FailureKind::Stopped => timed_out(),
        }
    }
}

impl IntoResponse for Fail {
    fn into_response(self) -> Response {
        (self.status, axum::Json(self)).into_response()
    }
}

/// `500` with a generic message; the cause is logged at WARN.
fn internal(e: Error) -> Fail {
    tracing::warn!(error = %e, "prediction failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "prediction failed".to_owned(),
    )
        .into()
}

fn timed_out() -> Fail {
    (StatusCode::GATEWAY_TIMEOUT, "request timed out".to_owned()).into()
}

/// Request body size, passed from the handler to the log in [`guard`].
#[derive(Clone, Copy)]
struct ReqBytes(usize);

/// `/predict` middleware: log → timeout → auth → concurrency permit.
async fn guard(State(g): State<Arc<Guard>>, req: Request, next: Next) -> Response {
    let start = Instant::now();
    let _in_flight = g.metrics.in_flight();
    let (method, path) = (req.method().clone(), req.uri().path().to_owned());
    let resp = match tokio::time::timeout(g.timeout, admit(&g, req, next)).await {
        Ok(r) => r,
        Err(_) => timed_out().into_response(),
    };
    g.metrics.request(
        "/predict",
        resp.status().as_u16().to_string(),
        start.elapsed().as_secs_f64(),
    );
    tracing::info!(
        %method,
        path,
        status = resp.status().as_u16(),
        latency_ms = start.elapsed().as_millis() as u64,
        req_bytes = resp.extensions().get::<ReqBytes>().map_or(0, |b| b.0),
        resp_bytes = resp.body().size_hint().exact().unwrap_or(0),
        "request"
    );
    resp
}

async fn admit(g: &Guard, mut req: Request, next: Next) -> Response {
    let permit = match g.check(bearer(req.headers())) {
        Ok(p) => p,
        Err(fail) => return deny(fail),
    };
    req.extensions_mut().insert(Arc::new(permit));
    next.run(req).await
}

/// The error response of a failed [`Guard::check`] or [`Guard::authorize`].
fn deny(fail: Fail) -> Response {
    let status = fail.status;
    let mut r = fail.into_response();
    if status == StatusCode::UNAUTHORIZED {
        r.headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    r
}

/// `GET /metrics` and `GET /monitor` on their own router (no `/predict` limits), with the token
/// check of `/predict`.
fn metrics_router(handle: &ServeHandle, guard: &Arc<Guard>) -> Router {
    Router::new()
        .route("/metrics", get(scrape))
        .route("/monitor", get(monitor))
        .route_layer(from_fn_with_state(Arc::clone(guard), require_token))
        .with_state(handle.clone())
}

async fn require_token(State(g): State<Arc<Guard>>, req: Request, next: Next) -> Response {
    if let Err(fail) = g.authorize(bearer(req.headers())) {
        return deny(fail);
    }
    next.run(req).await
}

/// The `Authorization` value of a request.
fn bearer(headers: &axum::http::HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
}

async fn scrape(State(h): State<ServeHandle>) -> Response {
    let state = h.current();
    let package = state
        .as_ref()
        .map(|s| (s.id.to_string(), s.flavor.as_str()));
    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static(metrics::CONTENT_TYPE),
        )],
        h.0.metrics
            .render(package.as_ref().map(|(id, f)| (id.as_str(), *f))),
    )
        .into_response()
}

async fn monitor(State(h): State<ServeHandle>) -> Response {
    let Some(state) = h.current() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "package not loaded");
    };
    match &state.form {
        Form::Graph { graph, .. } => {
            axum::Json(json!({ "package": state.id, "nodes": graph.monitor_report() }))
                .into_response()
        }
        Form::Package(p) => match &p.drift {
            Some(d) => axum::Json(d.report(&state.id)).into_response(),
            None => axum::Json(json!({ "package": state.id, "nodes": {} })).into_response(),
        },
    }
}

impl Guard {
    /// The bearer token check alone (`bearer` = the `Authorization` value).
    fn authorize(&self, bearer: Option<&str>) -> Result<(), Fail> {
        // The scheme is case-insensitive (RFC 7235).
        if let Some(want) = &self.token
            && !bearer
                .and_then(|v| v.split_once(' '))
                .is_some_and(|(scheme, t)| {
                    scheme.eq_ignore_ascii_case("bearer") && blake3::hash(t.as_bytes()) == *want
                })
        {
            let msg = "missing or invalid bearer token";
            return Err((StatusCode::UNAUTHORIZED, msg.to_owned()).into());
        }
        Ok(())
    }

    /// Auth (`bearer` = the `Authorization` value) then a concurrency permit, for both transports.
    fn check(&self, bearer: Option<&str>) -> Result<OwnedSemaphorePermit, Fail> {
        self.authorize(bearer)?;
        Arc::clone(&self.permits).try_acquire_owned().map_err(|_| {
            let msg = "too many concurrent requests";
            (StatusCode::SERVICE_UNAVAILABLE, msg.to_owned()).into()
        })
    }
}

async fn health(State(h): State<ServeHandle>) -> Response {
    let s = h.current();
    let package = s.as_ref().map(|s| s.id);
    let flavor = s.as_ref().map(|s| s.flavor.as_str());
    axum::Json(
        json!({ "status": "ok", "package": package, "flavor": flavor, "pid": std::process::id() }),
    )
    .into_response()
}

async fn ready(State(h): State<ServeHandle>) -> Response {
    match h.current() {
        Some(s) => axum::Json(json!({ "status": "ready", "package": s.id, "flavor": s.flavor }))
            .into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({ "status": "loading" })),
        )
            .into_response(),
    }
}

async fn predict(
    State(h): State<ServeHandle>,
    Extension(permit): Extension<Permit>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let body = match body {
        Ok(b) => b,
        Err(r) => return error(r.status(), &r.body_text()),
    };
    let len = body.len();
    let mut resp = match answer(&h, body, permit).await {
        Ok(v) => axum::Json(v).into_response(),
        Err(fail) => fail.into_response(),
    };
    resp.extensions_mut().insert(ReqBytes(len));
    resp
}

/// The shared `/predict` logic of the transports.
async fn answer(h: &ServeHandle, body: Bytes, permit: Permit) -> Result<Value, Fail> {
    let state = h.current().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "package not loaded".to_owned(),
        )
    })?;
    // A timeout drops this future, and with it the guard: work that has not started never does.
    let guard = CancelOnDrop(CancelSource::new());
    let cancel = guard.0.token();
    let (mut values, single) = match &state.form {
        Form::Package(p) => {
            answer_package(h, state.id, Arc::clone(p), body, permit, cancel).await?
        }
        Form::Graph { graph, .. } => {
            answer_graph(h, state.id, Arc::clone(graph), body, permit, cancel).await?
        }
    };
    Ok(if single {
        values.swap_remove(0)
    } else {
        Value::Array(values)
    })
}

fn task_failed(e: tokio::task::JoinError) -> Fail {
    internal(Error::Runtime(format!("prediction task: {e}")))
}

/// The answers of a package of 0.2, and whether the body was a single object.
async fn answer_package(
    h: &ServeHandle,
    id: ArtifactId,
    pkg: Arc<Packaged>,
    body: Bytes,
    permit: Permit,
    cancel: CancelToken,
) -> Result<(Vec<Value>, bool), Fail> {
    let model = Arc::clone(&pkg.model);
    #[cfg(any(feature = "serve-on-drift", feature = "serve-mqtt"))]
    let shared = Arc::clone(&h.0);
    // JSON and transform are CPU-bound: a blocking thread, so the probes and timeouts keep running.
    // Drift is sent from there: the event happens once, and a `504` drops the caller, not this thread.
    let (parsed, permit) = tokio::task::spawn_blocking(move || {
        let parsed = parse(
            &pkg,
            &id,
            &body,
            #[cfg(feature = "serve-on-drift")]
            shared.on_drift.as_ref(),
            #[cfg(feature = "serve-mqtt")]
            shared.mqtt_drift.get(),
        );
        (parsed, permit)
    })
    .await
    .map_err(task_failed)?;
    let (inputs, single) = parsed?;
    if inputs.is_empty() {
        return Ok((Vec::new(), single));
    }
    // A task of its own: a `504` drops this future, not the prediction. CPU-bound predictors
    // move their work to blocking threads themselves.
    let queue = h.0.queue.clone();
    let outputs = tokio::spawn(call_model(queue, model, inputs, permit, cancel))
        .await
        .map_err(task_failed)?
        .map_err(internal)?;
    let mut values = Vec::with_capacity(outputs.len());
    for o in outputs {
        let PredictInput::Json(v) = o else {
            return Err(internal(Error::Runtime("non-JSON prediction".into())));
        };
        values.push(v);
    }
    Ok((values, single))
}

/// The rows that reach the sink of `graph`, and whether the body was a single object.
async fn answer_graph(
    h: &ServeHandle,
    id: ArtifactId,
    graph: Arc<Graph>,
    body: Bytes,
    permit: Permit,
    cancel: CancelToken,
) -> Result<(Vec<Value>, bool), Fail> {
    let (parsed, permit) = tokio::task::spawn_blocking(move || (body_rows(&body), permit))
        .await
        .map_err(task_failed)?;
    let (rows, single) = parsed?;
    let queue = h.0.queue.clone();
    let run = Arc::clone(&graph);
    // A task of its own, as above; `call` keeps the permit until the end.
    let mut out = tokio::spawn(async move {
        let token = cancel.clone();
        let call = move |model, inputs| -> BoxFuture<'static, _> {
            let (queue, permit) = (queue.clone(), Arc::clone(&permit));
            Box::pin(call_model(queue, model, inputs, permit, token.clone()))
        };
        run.process(rows, &cancel, &call as &Call).await
    })
    .await
    .map_err(task_failed)??;
    // `std/source.http` / `std/source.grpc` has exactly one sink, `std/sink.reply`.
    let rows = out
        .sinks
        .pop_first()
        .map(|(_, rows)| rows)
        .ok_or_else(|| internal(Error::Runtime("the graph has no sink".into())))?;
    // ponytail: `confirm` locks each monitor and counts rows × columns × monitors on the async
    // thread (only noticeable for max-size bodies of tiny rows); keeping it synchronous avoids an
    // `await` between `process` and the reply, so a `504` can never be counted.
    for (node, events) in graph.confirm(&out) {
        drift::log(&id, Some(&node), &events);
    }
    h.0.metrics.not_ready(&out.not_ready);
    Ok((rows.into_values(), single))
}

/// The rows of a `/predict` body and whether it was a single object.
fn body_rows(body: &[u8]) -> Result<(Vec<Row>, bool), Fail> {
    // Parsing untrusted input into a plain `Value` is safe: no type-driven or code-executing
    // deserialization, size bounded by `max_body_bytes`, nesting by serde_json's recursion limit.
    let value: Value = serde_json::from_slice(body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid JSON: {e}")))?;
    let refused = || {
        let msg = "expected a JSON object or an array of objects";
        Fail::from((StatusCode::BAD_REQUEST, msg.to_owned()))
    };
    let row = |v| match v {
        Value::Object(row) => Ok(row),
        _ => Err(refused()),
    };
    Ok(match value {
        Value::Array(items) => (items.into_iter().map(row).collect::<Result<_, _>>()?, false),
        v => (vec![row(v)?], true),
    })
}

/// The predictor inputs of a `/predict` body and whether it was a single object; drift events go
/// to the log and to any configured drift hooks.
fn parse(
    pkg: &Packaged,
    id: &ArtifactId,
    body: &[u8],
    #[cfg(feature = "serve-on-drift")] hook: Option<&drift::OnDrift>,
    #[cfg(feature = "serve-mqtt")] mqtt_drift: Option<&mpsc::Sender<Vec<u8>>>,
) -> Result<(Vec<PredictInput>, bool), Fail> {
    let (rows, single) = body_rows(body)?;
    if rows.is_empty() {
        return Ok((Vec::new(), single));
    }
    // Compared here because `inputs` consumes the rows; counted only if they are accepted.
    let flags = pkg.drift.as_ref().map(|d| (d, d.check(&rows)));
    let rows: Vec<Value> = rows.into_iter().map(Value::Object).collect();
    let inputs = pkg.inputs(rows)?;
    if let Some((d, flags)) = flags {
        let events = d.record(&flags);
        drift::log(id, None, &events);
        #[cfg(feature = "serve-on-drift")]
        if let Some(hook) = hook {
            hook.send(id, &events);
        }
        #[cfg(feature = "serve-mqtt")]
        if let Some(tx) = mqtt_drift {
            drift::send_mqtt(tx, id, &events);
        }
    }
    Ok((inputs, single))
}

/// One call of `model` for a request, through the batching `queue` if there is one. An entry
/// dropped from the queue because the request was cancelled is an error too.
async fn call_model(
    queue: Option<mpsc::Sender<Entry>>,
    model: Arc<Model>,
    inputs: Vec<PredictInput>,
    permit: Permit,
    cancel: CancelToken,
) -> Result<Vec<PredictInput>, Error> {
    let Some(queue) = queue else {
        let _permit = permit;
        return predict_rows(&model, inputs).await;
    };
    let (reply, rx) = oneshot::channel();
    let entry = Entry {
        model,
        inputs,
        reply,
        cancel,
        _permit: permit,
    };
    let stopped = || Error::Runtime("batcher stopped".into());
    queue.send(entry).await.map_err(|_| stopped())?;
    // Not interrupted by a cancel: the slot is free only when the computation ends.
    rx.await.unwrap_or_else(|_| Err(stopped()))
}

/// One predictor call; checks that it returns one output per input.
async fn predict_rows(
    model: &Model,
    inputs: Vec<PredictInput>,
) -> Result<Vec<PredictInput>, Error> {
    let n = inputs.len();
    let outputs = model.predictor.predict_batch(inputs).await?;
    if outputs.len() != n {
        return Err(Error::Runtime(format!(
            "predictor returned {} outputs for {n} rows",
            outputs.len()
        )));
    }
    Ok(outputs)
}

/// The batching task: groups queued entries of the same model up to `max_rows` rows or
/// `max_delay` after the first, and runs one predictor call at a time. Ends when the queue
/// closes. No axum types: reusable by other front ends.
async fn batch_loop(
    mut rx: mpsc::Receiver<Entry>,
    max_rows: usize,
    max_delay: Duration,
    metrics: Arc<Metrics>,
) {
    let mut carry: Option<Entry> = None;
    loop {
        let first = match carry.take() {
            Some(e) => e,
            None => match rx.recv().await {
                Some(e) => e,
                None => return,
            },
        };
        let mut rows = first.inputs.len();
        let mut batch = vec![first];
        let deadline = TokioInstant::now() + max_delay;
        while rows < max_rows {
            let Ok(Some(e)) = tokio::time::timeout_at(deadline, rx.recv()).await else {
                break;
            };
            // Rows of another model cannot share a call; an entry that does not fit opens the
            // next batch (one larger than the max goes alone).
            if !Arc::ptr_eq(&e.model, &batch[0].model) || rows + e.inputs.len() > max_rows {
                carry = Some(e);
                break;
            }
            rows += e.inputs.len();
            batch.push(e);
        }
        flush(batch, &metrics).await;
    }
}

/// Runs `batch` (all entries share a model) and answers each caller with its own rows.
async fn flush(mut batch: Vec<Entry>, metrics: &Metrics) {
    // Callers that already gave up (timeout) are skipped.
    batch.retain(|e| !e.gone());
    if batch.is_empty() {
        return;
    }
    if batch.len() == 1 {
        let e = batch.remove(0);
        metrics.batch(e.inputs.len());
        let _ = e.reply.send(predict_rows(&e.model, e.inputs).await);
        return;
    }
    let model = Arc::clone(&batch[0].model);
    // ponytail: the rows are cloned to keep them for the one-by-one retry; avoid it if profiling
    // shows the copy matters.
    let all: Vec<PredictInput> = batch.iter().flat_map(|e| e.inputs.clone()).collect();
    metrics.batch(all.len());
    match predict_rows(&model, all).await {
        Ok(mut outputs) => {
            for e in batch {
                let _ = e.reply.send(Ok(outputs.drain(..e.inputs.len()).collect()));
            }
        }
        Err(err) => {
            // One bad request must not fail the others: retry them separately.
            tracing::debug!(error = %err, requests = batch.len(), "batch failed, retrying one by one");
            for e in batch {
                if !e.gone() {
                    metrics.batch(e.inputs.len());
                    let _ = e.reply.send(predict_rows(&e.model, e.inputs).await);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use mallops_core::{
        Artifact, ArtifactKind, Block, BlockOutcome, Context, Inputs, Manifest,
        MemorySecretProvider, MemoryStore, PayloadSource, RelPath, RunId,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::package::PackageBlock;
    use crate::predictor::{LoadedPredictor, Predictor};
    use crate::test_log::global_sink;

    pub(super) const MOCK: &str = "mock";
    const UNSAFE: &str = "mock-unsafe";

    struct Mock(&'static [&'static str], bool, Arc<AtomicUsize>);

    impl Predictor for Mock {
        fn flavors(&self) -> &[&str] {
            self.0
        }
        fn executes_code(&self) -> bool {
            self.1
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            dir: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            let file = dir.join("data");
            let calls = Arc::clone(&self.2);
            Box::pin(
                async move { Ok(Box::new(MockLoaded(file, calls)) as Box<dyn LoadedPredictor>) },
            )
        }
    }

    /// Answers `{"answer": <model payload>}`, read from disk at predict time (after sleeping the
    /// row's `sleep_ms`, computing for its `block_ms` on a blocking thread like a CPU-bound
    /// predictor, or waiting until `predict_batch` has been called `until_calls` times), so a
    /// removed package dir fails the request; `fail` makes it error. A row's `id` is echoed back;
    /// `predict_batch` calls are counted.
    struct MockLoaded(PathBuf, Arc<AtomicUsize>);

    impl LoadedPredictor for MockLoaded {
        fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            Box::pin(async move {
                let PredictInput::Json(row) = input else {
                    return Err(Error::Runtime("json only".into()));
                };
                if let Some(ms) = row.get("sleep_ms").and_then(Value::as_u64) {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                if let Some(ms) = row.get("block_ms").and_then(Value::as_u64) {
                    let block = move || std::thread::sleep(Duration::from_millis(ms));
                    tokio::task::spawn_blocking(block).await.unwrap();
                }
                if let Some(n) = row.get("until_calls").and_then(Value::as_u64) {
                    while (self.1.load(Ordering::SeqCst) as u64) < n {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                if row.get("fail").is_some() {
                    return Err(Error::Runtime("mock failure".into()));
                }
                let answer = std::fs::read_to_string(&self.0)
                    .map_err(|e| Error::Runtime(format!("{}: {e}", self.0.display())))?;
                let mut out = json!({ "answer": answer });
                if let Some(id) = row.get("id") {
                    out["id"] = id.clone();
                }
                Ok(PredictInput::Json(out))
            })
        }
        fn predict_batch(
            &self,
            inputs: Vec<PredictInput>,
        ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
            self.1.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let mut out = Vec::new();
                for i in inputs {
                    out.push(self.predict(i).await?);
                }
                Ok(out)
            })
        }
    }

    pub(super) fn predictors() -> PredictorRegistry {
        counting().0
    }

    /// A registry and the number of `predict_batch` calls of its predictors.
    fn counting() -> (PredictorRegistry, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(Mock(&[MOCK], false, Arc::clone(&calls))))
            .unwrap();
        r.register(Arc::new(Mock(&[UNSAFE], true, Arc::clone(&calls))))
            .unwrap();
        (r, calls)
    }

    pub(super) fn new_store() -> Arc<dyn ArtifactStore> {
        Arc::new(MemoryStore::new())
    }

    pub(super) async fn put(
        store: &Arc<dyn ArtifactStore>,
        m: Manifest,
        src: PayloadSource<'_>,
    ) -> Artifact {
        let id = store.put(m.clone(), src).await.unwrap();
        Artifact::new(id, m)
    }

    /// Runs `std/package` and commits its output like the runtime does.
    async fn package(
        store: &Arc<dyn ArtifactStore>,
        model: &Artifact,
        transform: Option<&Artifact>,
    ) -> ArtifactId {
        package_with(store, model, transform, None).await
    }

    pub(super) async fn package_with(
        store: &Arc<dyn ArtifactStore>,
        model: &Artifact,
        transform: Option<&Artifact>,
        profile: Option<&Artifact>,
    ) -> ArtifactId {
        let wd = tempfile::tempdir().unwrap();
        let mut inputs = Inputs::new().with("model", model.clone());
        if let Some(t) = transform {
            inputs = inputs.with("preprocess", t.clone());
        }
        if let Some(p) = profile {
            inputs = inputs.with("profile", p.clone());
        }
        let ctx = Context::new(
            RunId::new(),
            wd.path().to_path_buf(),
            Arc::clone(store),
            Value::Null,
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let BlockOutcome::Produced(d) = PackageBlock::new().run(&ctx, inputs).await.unwrap() else {
            panic!("skipped");
        };
        let draft = d.get("package").unwrap();
        store
            .put(draft.manifest.clone(), draft.payload.as_source())
            .await
            .unwrap()
    }

    /// A package of a mock model whose payload is `answer`.
    pub(super) async fn mock_package(
        store: &Arc<dyn ArtifactStore>,
        flavor: &str,
        answer: &str,
    ) -> ArtifactId {
        let m = Manifest::new(ArtifactKind::Model, "txt").with_flavor(flavor);
        let model = put(store, m, PayloadSource::Bytes(answer.as_bytes())).await;
        package(store, &model, None).await
    }

    struct Running {
        addr: SocketAddr,
        handle: ServeHandle,
        stop: oneshot::Sender<()>,
        task: JoinHandle<Result<(), Error>>,
    }

    async fn start(server: Server) -> Running {
        global_sink();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = server.handle();
        let (stop, rx) = oneshot::channel();
        let task = tokio::spawn(server.run(listener, async {
            let _ = rx.await;
        }));
        Running {
            addr,
            handle,
            stop,
            task,
        }
    }

    async fn serve(store: &Arc<dyn ArtifactStore>, id: &ArtifactId, opts: ServeOptions) -> Running {
        start(
            Server::load(store.as_ref(), id, &predictors(), opts)
                .await
                .unwrap(),
        )
        .await
    }

    /// Minimal HTTP/1.1 client: returns status, raw head and body.
    pub(super) async fn call(
        addr: SocketAddr,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String, String) {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        );
        for (k, v) in headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str("\r\n");
        req.push_str(body);
        s.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        // A server that rejects early may reset after replying: keep what was read.
        let _ = s.read_to_end(&mut buf).await;
        let text = String::from_utf8(buf).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        (
            head[9..12].parse().unwrap(),
            head.to_owned(),
            body.to_owned(),
        )
    }

    async fn post(addr: SocketAddr, headers: &[(&str, &str)], body: &str) -> (u16, Value) {
        let (status, _, body) = call(addr, "POST", "/predict", headers, body).await;
        (status, serde_json::from_str(&body).unwrap())
    }

    async fn health(addr: SocketAddr) -> Value {
        let (status, _, body) = call(addr, "GET", "/health", &[], "").await;
        assert_eq!(status, 200);
        serde_json::from_str(&body).unwrap()
    }

    async fn answer(addr: SocketAddr, body: &str) -> String {
        let (status, v) = post(addr, &[], body).await;
        assert_eq!(status, 200, "{v}");
        v["answer"].as_str().unwrap().to_owned()
    }

    fn pkg_dir(h: &ServeHandle) -> PathBuf {
        h.current().unwrap()._dir.path().to_path_buf()
    }

    #[cfg(all(feature = "predict-smartcore", feature = "preprocess-tabular"))]
    #[tokio::test]
    async fn serve_http_predict_and_transform() {
        use mallops_core::RelPath;

        use crate::ingest::{Column, ColumnType};
        use crate::predictor::SmartcorePredictor;
        use crate::preprocess::transform::{Affine, FittedStep};

        let store = new_store();
        let col = |name: &str, ty| Column {
            name: name.into(),
            ty,
        };
        let t = FittedTransform::new(
            "y".into(),
            vec![
                col("x1", ColumnType::Float64),
                col("flag", ColumnType::Bool),
                col("y", ColumnType::Int64),
            ],
            vec![FittedStep::Scale {
                params: [(
                    "x1".to_owned(),
                    Affine {
                        offset: 1.0,
                        scale: 2.0,
                    },
                )]
                .into(),
            }],
        );
        let t_bytes = t.to_json().unwrap();
        let files = |name: &str, bytes| [(RelPath::parse(name).unwrap(), bytes)].into();
        let transform = put(
            &store,
            Manifest::new(ArtifactKind::Transform, "json"),
            PayloadSource::Files(files(crate::TRANSFORM_FILE, t_bytes.as_slice())),
        )
        .await;
        let model_json = serde_json::to_vec(&json!({
            "v": 1, "algorithm": "logistic_regression", "features": ["x1", "flag"],
            "target": "y", "intercept": -0.5, "coefficients": [1.0, 0.5],
            "classes": [0, 1], "threshold": 0.5
        }))
        .unwrap();
        let model_manifest = Manifest::new(ArtifactKind::Model, "json")
            .with_flavor("smartcore-logistic")
            .with_io_schema(json!({
                "input": [{"name": "x1", "type": "float64"}, {"name": "flag", "type": "bool"}],
                "output": [{"name": "y", "type": "int64"}],
            }));
        let model = put(
            &store,
            model_manifest.clone(),
            PayloadSource::Files(files("model.json", model_json.as_slice())),
        )
        .await;
        let id = package(&store, &model, Some(&transform)).await;

        let mut predictors = PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut predictors).unwrap();
        let server = Server::load(store.as_ref(), &id, &predictors, ServeOptions::default())
            .await
            .unwrap();
        let s = start(server).await;

        let h = health(s.addr).await;
        assert_eq!(
            h,
            json!({"status": "ok", "package": id, "flavor": "smartcore-logistic", "pid": std::process::id()})
        );

        // offline: transform + predict
        let rows = json!([
            {"x1": 3.0, "flag": true},
            {"x1": -2.0, "flag": false},
            {"x1": 0.5, "flag": true},
        ]);
        let batch = t.apply_json(&rows).unwrap();
        let names = crate::rows::feature_names(&model_manifest, &batch, "y").unwrap();
        let inputs = crate::rows::rows(&batch, &names).unwrap();
        let mdir = tempfile::tempdir().unwrap();
        std::fs::write(mdir.path().join("model.json"), &model_json).unwrap();
        let loaded = SmartcorePredictor::new()
            .load(&model, mdir.path())
            .await
            .unwrap();
        let offline: Vec<Value> = loaded
            .predict_batch(inputs.into_iter().map(PredictInput::Json).collect())
            .await
            .unwrap()
            .into_iter()
            .map(|o| match o {
                PredictInput::Json(v) => v,
                other => panic!("{other:?}"),
            })
            .collect();
        // the transform matters: unscaled x1 = 3.0 would give a different probability
        assert_ne!(
            offline[0]["probability"],
            json!(1.0 / (1.0 + (-4.0f64).exp()))
        );

        // JSON text round trip of f64 may differ in the last ulp (no `float_roundtrip`)
        let same = |got: &Value, want: &Value| {
            assert_eq!(got["prediction"], want["prediction"]);
            let (g, w) = (got["probability"].as_f64(), want["probability"].as_f64());
            assert!((g.unwrap() - w.unwrap()).abs() < 1e-12, "{got} vs {want}");
        };
        let (status, batch_out) = post(s.addr, &[], &rows.to_string()).await;
        assert_eq!(status, 200);
        let batch_out = batch_out.as_array().unwrap();
        assert_eq!(batch_out.len(), offline.len());
        batch_out.iter().zip(&offline).for_each(|(g, w)| same(g, w));
        let (status, single) = post(s.addr, &[], &rows[0].to_string()).await;
        assert_eq!(status, 200);
        same(&single, &offline[0]);
        let (status, empty) = post(s.addr, &[], "[]").await;
        assert_eq!((status, empty), (200, json!([])));
        // wrong input type for the transform
        let (status, e) = post(s.addr, &[], r#"{"x1": "a", "flag": true}"#).await;
        assert_eq!(status, 400, "{e}");
        assert!(e["error"].is_string());

        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn serve_http_unsafe_flavor_gate() {
        let store = new_store();
        let id = mock_package(&store, UNSAFE, "U").await;
        let opts = ServeOptions::default();
        let err = Server::load(store.as_ref(), &id, &predictors(), opts.clone())
            .await
            .err()
            .unwrap();
        let Error::Config(msg) = err else {
            panic!("{err:?}")
        };
        assert!(msg.contains("--trust-unsafe-flavors"), "{msg}");

        let mut trusted = opts;
        trusted.trust_unsafe_flavors = true;
        let s = serve(&store, &id, trusted).await;
        assert_eq!(answer(s.addr, "{}").await, "U");
    }

    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Logs {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // current_thread runtime: the thread-local subscriber also sees the server's tasks.
    #[tokio::test]
    async fn serve_http_hardening() {
        global_sink();
        let logs = Logs::default();
        let w = logs.clone();
        let sub = tracing_subscriber::fmt()
            .with_writer(move || w.clone())
            .with_ansi(false) // `ansi` may be unified in by mallops-cli
            .with_max_level(tracing::Level::INFO)
            .finish();
        let _guard = tracing::subscriber::set_default(sub);

        let d = ServeOptions::default();
        assert_eq!((d.host.as_str(), d.port), ("127.0.0.1", 8080));
        assert_eq!(d.max_body_bytes, 10 * 1024 * 1024);
        assert!(d.auth_token.is_none() && !d.trust_unsafe_flavors);

        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let mut opts = ServeOptions {
            max_body_bytes: 256,
            timeout: Duration::from_millis(300),
            max_concurrency: 1,
            auth_token: Some(Secret::new(" ")),
            ..ServeOptions::default()
        };
        let err = Server::load(store.as_ref(), &id, &predictors(), opts.clone()).await;
        assert!(matches!(err, Err(Error::Config(_))), "empty token");
        opts.auth_token = Some(Secret::new("s3cret"));
        let s = serve(&store, &id, opts).await;
        let ok = [("Authorization", "Bearer s3cret")];

        // health and ready need no token
        assert_eq!(health(s.addr).await["package"], json!(id));
        assert_eq!(get(s.addr, "/ready").await.0, 200);

        // auth
        for headers in [
            &[][..],
            &[("Authorization", "Bearer wrong")][..],
            &[("Authorization", "Basic s3cret")][..],
            &[("Authorization", "Bearer ")][..],
            &[("Authorization", "Bearer")][..],
        ] {
            let (status, head, body) = call(s.addr, "POST", "/predict", headers, "{}").await;
            assert_eq!(status, 401, "{headers:?}");
            assert!(
                head.to_lowercase().contains("www-authenticate: bearer"),
                "{head}"
            );
            assert!(body.contains("\"error\""), "{body}");
        }

        // valid request: the body (with a marker) is never logged
        let marker = "SECRET-PAYLOAD-MARKER";
        let body = json!({ "note": marker }).to_string();
        let (status, v) = post(s.addr, &ok, &body).await;
        assert_eq!((status, v), (200, json!({"answer": "A"})));
        for scheme in ["bearer", "BEARER"] {
            let auth = format!("{scheme} s3cret");
            let (status, v) = post(s.addr, &[("Authorization", &auth)], "{}").await;
            assert_eq!((status, v), (200, json!({"answer": "A"})), "{scheme}");
        }
        // 400s carry the payload in serde/transform errors: still not logged
        let (status, v) = post(s.addr, &ok, &format!("{{\"{marker}\": ")).await;
        assert_eq!(status, 400);
        assert!(v["error"].is_string());
        let (status, _) = post(s.addr, &ok, &json!([marker]).to_string()).await;
        assert_eq!(status, 400);

        // body limit
        let big = json!({ "pad": "x".repeat(1000) }).to_string();
        let (status, v) = post(s.addr, &ok, &big).await;
        assert_eq!(status, 413);
        assert!(v["error"].is_string());

        // timeout; the computation goes on and keeps the only permit
        let (status, v) = post(s.addr, &ok, r#"{"sleep_ms": 1000}"#).await;
        assert_eq!(status, 504, "{v}");
        let (status, v) = post(s.addr, &ok, "{}").await;
        assert_eq!(status, 503, "{v}");
        // ... until it ends
        let t0 = Instant::now();
        let freed = loop {
            let r = post(s.addr, &ok, "{}").await;
            if r.0 != 503 || t0.elapsed() > Duration::from_secs(5) {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(freed, (200, json!({"answer": "A"})));

        // concurrency: one slow request holds the only permit
        let addr = s.addr;
        let slow = tokio::spawn(async move { post(addr, &ok, r#"{"sleep_ms": 200}"#).await.0 });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (status, v) = post(s.addr, &ok, "{}").await;
        assert_eq!(status, 503, "{v}");
        assert_eq!(slow.await.unwrap(), 200);

        // predictor failure: generic message
        let (status, v) = post(s.addr, &ok, r#"{"fail": true}"#).await;
        assert_eq!((status, v), (500, json!({"error": "prediction failed"})));

        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();

        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        for want in [
            "status=200",
            "status=400",
            "status=401",
            "status=413",
            "status=503",
            "status=504",
            "status=500",
            "latency_ms=",
            "resp_bytes=",
            &format!("req_bytes={}", body.len()),
        ] {
            assert!(text.contains(want), "missing {want} in logs:\n{text}");
        }
        assert!(!text.contains(marker), "payload logged:\n{text}");
    }

    /// One worker thread: a long CPU-bound prediction must not stall `/health`. Wall-clock waits:
    /// the timer and I/O drivers run on the worker, so runtime timers would stall too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn serve_http_health_during_blocking_prediction() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let s = serve(&store, &id, ServeOptions::default()).await;
        let addr = s.addr;
        let slow = tokio::spawn(async move { post(addr, &[], r#"{"block_ms": 2000}"#).await });
        std::thread::sleep(Duration::from_millis(300));
        let t0 = Instant::now();
        assert_eq!(health(s.addr).await["package"], json!(id));
        assert!(t0.elapsed() < Duration::from_secs(1), "/health stalled");
        assert_eq!(slow.await.unwrap(), (200, json!({"answer": "A"})));
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
    }

    /// Shutdown waits for a computation that outlived its request (`504`), while the runtime and
    /// the package are still alive.
    #[tokio::test]
    async fn serve_http_shutdown_waits_for_timed_out_computation() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let opts = ServeOptions {
            timeout: Duration::from_millis(100),
            ..ServeOptions::default()
        };
        let s = serve(&store, &id, opts).await;
        let t0 = Instant::now();
        assert_eq!(post(s.addr, &[], r#"{"sleep_ms": 1000}"#).await.0, 504);
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
        assert!(
            t0.elapsed() >= Duration::from_millis(1000),
            "{:?}",
            t0.elapsed()
        );
    }

    /// A computation longer than the drain limit does not hold the shutdown: it warns and returns.
    #[tokio::test]
    async fn serve_http_shutdown_gives_up_after_drain_limit() {
        global_sink();
        let logs = Logs::default();
        let w = logs.clone();
        let sub = tracing_subscriber::fmt()
            .with_writer(move || w.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        let _guard = tracing::subscriber::set_default(sub);
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let opts = ServeOptions {
            timeout: Duration::from_millis(100),
            ..ServeOptions::default()
        };
        let mut server = Server::load(store.as_ref(), &id, &predictors(), opts)
            .await
            .unwrap();
        server.drain_limit = Duration::from_millis(200);
        let s = start(server).await;
        assert_eq!(post(s.addr, &[], r#"{"sleep_ms": 1500}"#).await.0, 504);
        let t0 = Instant::now();
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(1000),
            "{:?}",
            t0.elapsed()
        );
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(text.contains("still running"), "{text}");
    }

    /// With batching too, a `504` keeps the permit (in the queued entry) until the batch ends.
    #[tokio::test]
    async fn serve_http_batching_timeout_keeps_permit() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let (reg, _) = counting();
        let opts = ServeOptions {
            timeout: Duration::from_millis(300),
            max_concurrency: 1,
            ..batching(2, Duration::from_millis(5))
        };
        let s = serve_with(&store, &id, &reg, opts).await;
        let t0 = Instant::now();
        assert_eq!(post(s.addr, &[], r#"{"sleep_ms": 1000}"#).await.0, 504);
        assert_eq!(post(s.addr, &[], "{}").await.0, 503);
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
        assert!(
            t0.elapsed() >= Duration::from_millis(1000),
            "{:?}",
            t0.elapsed()
        );
    }

    #[tokio::test]
    async fn serve_http_hot_swap() {
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let b = mock_package(&store, MOCK, "B").await;
        let s = serve(&store, &a, ServeOptions::default()).await;
        let a_dir = pkg_dir(&s.handle);

        let stop = Arc::new(AtomicBool::new(false));
        let clients: Vec<_> = (0..4)
            .map(|_| {
                let (addr, stop) = (s.addr, Arc::clone(&stop));
                tokio::spawn(async move {
                    let mut seen = Vec::new();
                    while !stop.load(Ordering::Relaxed) {
                        seen.push(answer(addr, "{}").await);
                    }
                    seen
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            s.handle
                .swap(store.as_ref(), &b, &predictors())
                .await
                .unwrap()
        );
        assert!(
            !s.handle
                .swap(store.as_ref(), &b, &predictors())
                .await
                .unwrap()
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        stop.store(true, Ordering::Relaxed);
        for c in clients {
            let seen = c.await.unwrap();
            // per client: old answers, then new ones only
            let first_b = seen.iter().position(|x| x == "B").unwrap();
            assert!(first_b > 0, "{seen:?}");
            assert!(seen[first_b..].iter().all(|x| x == "B"), "{seen:?}");
        }
        assert_eq!(health(s.addr).await["package"], json!(b));
        assert!(!a_dir.exists(), "old package freed");

        // after run and the last handle, the package dir is gone
        let b_dir = pkg_dir(&s.handle);
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
        assert!(b_dir.exists(), "still owned by the handle");
        drop(s.handle);
        assert!(!b_dir.exists());
    }

    #[tokio::test]
    async fn serve_http_swap_inflight() {
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let b = mock_package(&store, MOCK, "B").await;
        let (reg, calls) = counting();
        let s = serve_with(&store, &a, &reg, ServeOptions::default()).await;
        let a_dir = pkg_dir(&s.handle);

        let addr = s.addr;
        // held until the second predictor call; the mock reads its payload file after the wait, so
        // the old dir must still exist
        let slow = tokio::spawn(async move { answer(addr, r#"{"until_calls": 2}"#).await });
        while calls.load(Ordering::SeqCst) < 1 {
            assert!(!slow.is_finished(), "ended before reaching the predictor");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(s.handle.swap(store.as_ref(), &b, &reg).await.unwrap());
        assert!(a_dir.exists(), "in use by the slow request");
        assert_eq!(answer(s.addr, "{}").await, "B");
        assert_eq!(slow.await.unwrap(), "A");
        assert!(!a_dir.exists(), "freed with the last request");
    }

    #[tokio::test]
    async fn serve_http_swap_failure_keeps_old() {
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let s = serve(&store, &a, ServeOptions::default()).await;
        let reg = predictors();

        // absent id
        let missing = ArtifactId::from_bytes([7; 32]);
        let r = s.handle.swap(store.as_ref(), &missing, &reg).await;
        assert!(matches!(r, Err(Error::Config(_))), "{r:?}");
        // trust gate (D7) holds on swap
        let unsafe_pkg = mock_package(&store, UNSAFE, "U").await;
        let r = s.handle.swap(store.as_ref(), &unsafe_pkg, &reg).await;
        assert!(
            matches!(&r, Err(Error::Config(m)) if m.contains("--trust-unsafe-flavors")),
            "{r:?}"
        );
        // a transform that cannot be loaded (or no `preprocess-tabular`)
        let m = Manifest::new(ArtifactKind::Model, "txt").with_flavor(MOCK);
        let model = put(&store, m, PayloadSource::Bytes(b"T")).await;
        let t = Manifest::new(ArtifactKind::Transform, "json");
        let t = put(&store, t, PayloadSource::Bytes(b"{}")).await;
        let with_t = package(&store, &model, Some(&t)).await;
        let r = s.handle.swap(store.as_ref(), &with_t, &reg).await;
        if cfg!(feature = "preprocess-tabular") {
            assert!(r.is_err(), "{r:?}");
        } else {
            assert!(matches!(r, Err(Error::Config(_))), "{r:?}");
        }

        assert_eq!(health(s.addr).await["package"], json!(a));
        assert_eq!(answer(s.addr, "{}").await, "A");
    }

    #[cfg(feature = "signing")]
    #[tokio::test]
    async fn serve_http_require_signature() {
        use crate::signing::{TrustedKeys, sign};

        let key = Secret::new(include_str!("../tests/fixtures/signing/a.pem"));
        let trusted = include_str!("../tests/fixtures/signing/a.pub.pem");
        let opts = ServeOptions {
            require_signature: Some(TrustedKeys::from_pem(trusted).unwrap()),
            ..ServeOptions::default()
        };
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let b = mock_package(&store, MOCK, "B").await;
        let reg = predictors();
        let unsigned = |r: Result<(), Error>| {
            assert!(
                matches!(&r, Err(Error::Config(m)) if m.contains("not signed by a trusted key")),
                "{r:?}"
            );
        };

        let r = Server::load(store.as_ref(), &a, &reg, opts.clone()).await;
        unsigned(r.map(drop));
        sign(store.as_ref(), &a, &key).await.unwrap();
        let s = serve(&store, &a, opts).await;

        // an unsigned package is refused and the old one stays in service
        let r = s.handle.swap(store.as_ref(), &b, &reg).await;
        unsigned(r.map(drop));
        assert_eq!(health(s.addr).await["package"], json!(a));
        assert_eq!(answer(s.addr, "{}").await, "A");

        sign(store.as_ref(), &b, &key).await.unwrap();
        assert!(s.handle.swap(store.as_ref(), &b, &reg).await.unwrap());
        assert_eq!(answer(s.addr, "{}").await, "B");
    }

    /// A predictor whose `load` waits for `gate`.
    struct Gated(Arc<tokio::sync::Notify>);

    impl Predictor for Gated {
        fn flavors(&self) -> &[&str] {
            &["mock-gated"]
        }
        fn executes_code(&self) -> bool {
            false
        }
        fn load<'a>(
            &'a self,
            m: &'a Artifact,
            dir: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            Box::pin(async move {
                self.0.notified().await;
                Mock(&[], false, Arc::default()).load(m, dir).await
            })
        }
    }

    async fn get(addr: SocketAddr, path: &str) -> (u16, Value) {
        let (status, _, body) = call(addr, "GET", path, &[], "").await;
        (status, serde_json::from_str(&body).unwrap())
    }

    #[tokio::test]
    async fn serve_http_ready_before_load() {
        let store = new_store();
        let id = mock_package(&store, "mock-gated", "G").await;
        let gate = Arc::new(tokio::sync::Notify::new());
        let mut reg = PredictorRegistry::new();
        reg.register(Arc::new(Gated(Arc::clone(&gate)))).unwrap();
        let s = start(Server::new(ServeOptions::default()).unwrap()).await;

        let handle = s.handle.clone();
        let st = Arc::clone(&store);
        let load = tokio::spawn(async move { handle.swap(st.as_ref(), &id, &reg).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!load.is_finished());

        assert_eq!(
            get(s.addr, "/ready").await,
            (503, json!({"status": "loading"}))
        );
        let (status, v) = post(s.addr, &[], "{}").await;
        assert_eq!((status, v), (503, json!({"error": "package not loaded"})));
        assert_eq!(
            get(s.addr, "/health").await,
            (
                200,
                json!({"status": "ok", "package": null, "flavor": null, "pid": std::process::id()})
            )
        );

        gate.notify_one();
        assert!(load.await.unwrap().unwrap());
        let (status, v) = get(s.addr, "/ready").await;
        assert_eq!(status, 200);
        assert_eq!(v["status"], "ready");
        assert_eq!(
            (v["package"].clone(), v["flavor"].clone()),
            (json!(id), json!("mock-gated"))
        );
        assert_eq!(answer(s.addr, "{}").await, "G");
    }

    fn batching(size: usize, delay: Duration) -> ServeOptions {
        ServeOptions {
            max_batch_size: size,
            max_batch_delay: delay,
            ..ServeOptions::default()
        }
    }

    async fn serve_with(
        store: &Arc<dyn ArtifactStore>,
        id: &ArtifactId,
        reg: &PredictorRegistry,
        opts: ServeOptions,
    ) -> Running {
        start(Server::load(store.as_ref(), id, reg, opts).await.unwrap()).await
    }

    #[tokio::test]
    async fn serve_http_batching_options() {
        let d = ServeOptions::default();
        assert_eq!(
            (d.max_batch_size, d.max_batch_delay),
            (1, Duration::from_millis(5))
        );
        let err = |o| matches!(Server::new(o), Err(Error::Config(_)));
        assert!(err(batching(0, Duration::from_millis(5))));
        // the delay must stay below the timeout, but only matters when batching is on
        assert!(err(batching(2, d.timeout)));
        assert!(!err(batching(1, d.timeout)));
        assert!(!err(batching(2, Duration::from_millis(5))));
    }

    #[tokio::test]
    async fn serve_http_batching_one_call_own_rows() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let (reg, calls) = counting();
        // flushes by size (4 rows), never by the 10 s delay
        let s = serve_with(&store, &id, &reg, batching(4, Duration::from_secs(10))).await;

        let bodies = [r#"{"id": 0}"#, r#"[{"id": 1}, {"id": 2}]"#, r#"{"id": 3}"#];
        let tasks: Vec<_> = bodies
            .iter()
            .map(|b| {
                let (addr, b) = (s.addr, (*b).to_owned());
                tokio::spawn(async move { post(addr, &[], &b).await })
            })
            .collect();
        let mut got = Vec::new();
        for t in tasks {
            got.push(t.await.unwrap());
        }
        assert_eq!(got[0], (200, json!({"answer": "A", "id": 0})));
        assert_eq!(
            got[1],
            (
                200,
                json!([{"answer": "A", "id": 1}, {"answer": "A", "id": 2}])
            )
        );
        assert_eq!(got[2], (200, json!({"answer": "A", "id": 3})));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // a request larger than the max goes alone; `[]` never reaches the predictor
        let (status, v) = post(
            s.addr,
            &[],
            r#"[{"id": 4}, {"id": 5}, {"id": 6}, {"id": 7}, {"id": 8}]"#,
        )
        .await;
        assert_eq!((status, v.as_array().unwrap().len()), (200, 5));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(post(s.addr, &[], "[]").await, (200, json!([])));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn serve_http_batching_flushes_on_delay() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let (reg, calls) = counting();
        let delay = Duration::from_millis(150);
        let s = serve_with(&store, &id, &reg, batching(8, delay)).await;
        let t = Instant::now();
        assert_eq!(answer(s.addr, r#"{"id": 1}"#).await, "A");
        assert!(t.elapsed() >= delay, "{:?}", t.elapsed());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn serve_http_batching_swap_splits_batch() {
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let b = mock_package(&store, MOCK, "B").await;
        let (reg, calls) = counting();
        let s = serve_with(&store, &a, &reg, batching(2, Duration::from_secs(10))).await;

        // The first request waits (10 s delay) until the swap makes the second one a new state.
        let addr = s.addr;
        let first = tokio::spawn(async move { answer(addr, "{}").await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(s.handle.swap(store.as_ref(), &b, &reg).await.unwrap());
        let second = answer(s.addr, "{}").await;
        assert_eq!((first.await.unwrap().as_str(), second.as_str()), ("A", "B"));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn serve_http_batching_overflow_opens_next_batch() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let (reg, calls) = counting();
        let s = serve_with(&store, &id, &reg, batching(3, Duration::from_secs(10))).await;

        // 2 rows, then 2 rows (do not fit: the first batch flushes, the second opens), then 1
        // row (completes the second batch by size).
        let bodies = [
            r#"[{"id": 1}, {"id": 2}]"#,
            r#"[{"id": 3}, {"id": 4}]"#,
            r#"{"id": 5}"#,
        ];
        let mut tasks = Vec::new();
        for b in bodies {
            let addr = s.addr;
            tasks.push(tokio::spawn(async move { post(addr, &[], b).await }));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let mut got = Vec::new();
        for t in tasks {
            got.push(t.await.unwrap());
        }
        let row = |i: u64| json!({"answer": "A", "id": i});
        assert_eq!(got[0], (200, json!([row(1), row(2)])));
        assert_eq!(got[1], (200, json!([row(3), row(4)])));
        assert_eq!(got[2], (200, row(5)));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn batching_flush_skips_closed_entries() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let (reg, calls) = counting();
        let shared = Server::new(ServeOptions::default()).unwrap().handle();
        let state = LoadedState::load(store.as_ref(), &id, &reg, &shared.0, None)
            .await
            .unwrap();
        let Form::Package(pkg) = &state.form else {
            panic!("a graph");
        };
        let entry = |i: u64| {
            let (reply, rx) = oneshot::channel();
            let inputs = vec![PredictInput::Json(json!({ "id": i }))];
            (
                Entry {
                    model: Arc::clone(&pkg.model),
                    inputs,
                    reply,
                    cancel: CancelSource::new().token(),
                    _permit: Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
                },
                rx,
            )
        };

        // the caller of the first entry gave up: only the second reaches the predictor
        let (e1, rx1) = entry(1);
        let (e2, rx2) = entry(2);
        drop(rx1);
        flush(vec![e1, e2], &Metrics::new()).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(rx2.await.unwrap().unwrap().len(), 1);

        // all gone: no predictor call at all
        let (e3, rx3) = entry(3);
        let (e4, rx4) = entry(4);
        drop((rx3, rx4));
        flush(vec![e3, e4], &Metrics::new()).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn serve_http_batching_bad_row_isolated() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let (reg, _) = counting();
        let s = serve_with(&store, &id, &reg, batching(2, Duration::from_secs(10))).await;
        let addr = s.addr;
        let good = tokio::spawn(async move { post(addr, &[], r#"{"id": 1}"#).await });
        let bad = post(s.addr, &[], r#"{"fail": true}"#).await;
        assert_eq!(good.await.unwrap(), (200, json!({"answer": "A", "id": 1})));
        assert_eq!(bad, (500, json!({"error": "prediction failed"})));
    }

    /// The value of the sample line starting with `key` in a `/metrics` body.
    fn sample(text: &str, key: &str) -> f64 {
        let line = text.lines().find(|l| l.starts_with(key));
        line.unwrap_or_else(|| panic!("no sample {key}\n{text}"))
            .rsplit(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    #[tokio::test]
    async fn serve_http_metrics() {
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let b = mock_package(&store, MOCK, "B").await;
        let opts = ServeOptions {
            auth_token: Some(Secret::new("s3cret")),
            ..batching(4, Duration::from_millis(5))
        };
        let s = serve(&store, &a, opts).await;
        let ok = [("Authorization", "Bearer s3cret")];

        // /metrics needs the token of /predict; /health stays free.
        let (status, head, _) = call(s.addr, "GET", "/metrics", &[], "").await;
        assert_eq!(status, 401);
        assert!(head.to_lowercase().contains("www-authenticate: bearer"));
        let bad = [("Authorization", "Bearer nope")];
        assert_eq!(call(s.addr, "GET", "/metrics", &bad, "").await.0, 401);
        assert_eq!(health(s.addr).await["package"], json!(a));

        const N: usize = 3;
        let marker = "ZZ-PRIVATE-VALUE-7731";
        for i in 0..N {
            let body = format!(r#"{{"id": {i}, "secret_feature": "{marker}"}}"#);
            assert_eq!(post(s.addr, &ok, &body).await.0, 200);
        }
        let scrape = || async {
            let (status, head, body) = call(s.addr, "GET", "/metrics", &ok, "").await;
            assert_eq!(status, 200);
            assert!(
                head.to_lowercase()
                    .contains("content-type: text/plain; version=0.0.4"),
                "{head}"
            );
            body
        };
        let t = scrape().await;
        let req = "mallops_serve_requests_total{route=\"/predict\",status=\"200\"}";
        assert_eq!(sample(&t, req), N as f64);
        assert_eq!(
            sample(&t, "mallops_serve_request_duration_seconds_count"),
            N as f64
        );
        assert_eq!(sample(&t, "mallops_serve_requests_in_flight"), 0.0);
        // batching: one predictor call per request here, `N` rows in total
        assert!(sample(&t, "mallops_serve_batch_size_count") >= 1.0);
        assert_eq!(sample(&t, "mallops_serve_batch_size_sum"), N as f64);
        let info = format!("mallops_serve_package_info{{package=\"{a}\",flavor=\"{MOCK}\"}}");
        assert_eq!(sample(&t, &info), 1.0);
        assert_eq!(sample(&t, "mallops_serve_swaps_total{result=\"ok\"}"), 1.0);

        // Scrapes are not /predict requests; a rejected /predict is counted by its status.
        assert_eq!(sample(&scrape().await, req), N as f64);
        assert_eq!(post(s.addr, &[], "{}").await.0, 401);
        let t = scrape().await;
        assert_eq!(
            sample(
                &t,
                "mallops_serve_requests_total{route=\"/predict\",status=\"401\"}"
            ),
            1.0
        );
        assert_eq!(
            sample(&t, "mallops_serve_request_duration_seconds_count"),
            N as f64 + 1.0
        );

        // No request data in the output.
        assert!(!t.contains(marker) && !t.contains("secret_feature"));

        // Swaps: ok on a new package, nothing when it is already served, error on a bad id.
        assert!(
            s.handle
                .swap(store.as_ref(), &b, &predictors())
                .await
                .unwrap()
        );
        assert!(
            !s.handle
                .swap(store.as_ref(), &b, &predictors())
                .await
                .unwrap()
        );
        let missing = ArtifactId::from_bytes([7; 32]);
        assert!(
            s.handle
                .swap(store.as_ref(), &missing, &predictors())
                .await
                .is_err()
        );
        let t = scrape().await;
        assert_eq!(sample(&t, "mallops_serve_swaps_total{result=\"ok\"}"), 2.0);
        assert_eq!(
            sample(&t, "mallops_serve_swaps_total{result=\"error\"}"),
            1.0
        );
        assert!(
            t.contains(&format!("package=\"{b}\"")) && !t.contains(&format!("package=\"{a}\""))
        );

        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
    }

    /// `/metrics` answers with every slot busy and the gauge follows a request that times out.
    #[tokio::test]
    async fn serve_http_metrics_outside_limits_and_in_flight() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let opts = ServeOptions {
            timeout: Duration::from_millis(300),
            max_concurrency: 1,
            ..ServeOptions::default()
        };
        let s = serve(&store, &id, opts).await;
        let addr = s.addr;
        let slow = tokio::spawn(async move { post(addr, &[], r#"{"sleep_ms": 900}"#).await.0 });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (status, _, t) = call(addr, "GET", "/metrics", &[], "").await;
        assert_eq!(status, 200);
        assert_eq!(sample(&t, "mallops_serve_requests_in_flight"), 1.0);
        assert_eq!(post(addr, &[], "{}").await.0, 503, "the only slot is busy");
        assert_eq!(slow.await.unwrap(), 504);
        // the computation still holds the slot, the scrape does not need one
        let (status, _, t) = call(addr, "GET", "/metrics", &[], "").await;
        assert_eq!(status, 200);
        assert_eq!(sample(&t, "mallops_serve_requests_in_flight"), 0.0);
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn serve_http_monitor_without_profile() {
        let store = new_store();
        let id = mock_package(&store, MOCK, "A").await;
        let opts = ServeOptions {
            auth_token: Some(Secret::new("s3cret")),
            ..ServeOptions::default()
        };
        let ok = [("Authorization", "Bearer s3cret")];
        let s = start(Server::new(opts).unwrap()).await;
        let status =
            async |headers: &[(&str, &str)]| call(s.addr, "GET", "/monitor", headers, "").await.0;
        assert_eq!(status(&[]).await, 401);
        assert_eq!(status(&ok).await, 503);
        s.handle
            .swap(store.as_ref(), &id, &predictors())
            .await
            .unwrap();
        assert_eq!(status(&[]).await, 401);
        let (st, _, body) = call(s.addr, "GET", "/monitor", &ok, "").await;
        assert_eq!(st, 200);
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap(),
            json!({"package": id, "nodes": {}})
        );
        // the other routes are those of a server without the check
        assert_eq!(post(s.addr, &ok, "{}").await, (200, json!({"answer": "A"})));
        assert_eq!(health(s.addr).await["package"], json!(id));
        assert_eq!(get(s.addr, "/ready").await.0, 200);
        assert_eq!(call(s.addr, "GET", "/metrics", &ok, "").await.0, 200);
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
    }

    #[cfg(feature = "serve-on-drift")]
    #[test]
    fn server_new_checks_on_drift() {
        let new = |url: Option<&str>, token: Option<&str>| {
            let opts = ServeOptions {
                on_drift: url.map(str::to_owned),
                on_drift_token: token.map(Secret::new),
                ..ServeOptions::default()
            };
            Server::new(opts).map(drop).map_err(|e| e.to_string())
        };
        new(Some("http://example.com/x"), None).unwrap();
        new(Some("https://example.com/x"), Some("t")).unwrap();
        new(Some("http://127.0.0.1:1/x"), Some("t")).unwrap();
        for (url, token) in [
            (Some("http://example.com/x"), Some("t")),
            (Some("https://u:p@example.com/x"), None),
            (Some("https://example.com/x?k=v"), None),
            (Some("https://example.com/x#f"), None),
            (Some("ftp://example.com/x"), None),
            (Some("https://example.com/x"), Some(" ")),
            (None, Some("t")),
        ] {
            let e = new(url, token).unwrap_err();
            assert!(e.contains("on_drift"), "{url:?}: {e}");
            assert!(!e.contains("example.com"), "{e}");
        }
    }

    /// A package of a mock model with `profile` bundled.
    async fn profiled_package(
        store: &Arc<dyn ArtifactStore>,
        answer: &str,
        transform: Option<&Artifact>,
        profile: &Artifact,
    ) -> ArtifactId {
        let m = Manifest::new(ArtifactKind::Model, "txt").with_flavor(MOCK);
        let model = put(store, m, PayloadSource::Bytes(answer.as_bytes())).await;
        package_with(store, &model, transform, Some(profile)).await
    }

    #[tokio::test]
    async fn serve_http_swap_invalid_profile_keeps_old() {
        let store = new_store();
        let a = mock_package(&store, MOCK, "A").await;
        let s = serve(&store, &a, ServeOptions::default()).await;
        let invalid: [&[u8]; 2] = [
            b"{}",
            br#"{"schema_version":1,"method":"quantile","window":0,"consecutive":1,"max_out":0.0,"columns":{}}"#,
        ];
        for bytes in invalid {
            let files = std::collections::BTreeMap::from([(
                mallops_core::RelPath::parse("profile.json").unwrap(),
                bytes,
            )]);
            let m =
                Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
            let profile = put(&store, m, PayloadSource::Files(files)).await;
            let id = profiled_package(&store, "B", None, &profile).await;
            let r = s.handle.swap(store.as_ref(), &id, &predictors()).await;
            assert!(
                matches!(&r, Err(Error::Config(m)) if m.contains("invalid input profile")),
                "{r:?}"
            );
        }
        assert_eq!(health(s.addr).await["package"], json!(a));
        assert_eq!(answer(s.addr, "{}").await, "A");
        s.stop.send(()).unwrap();
        s.task.await.unwrap().unwrap();
    }

    /// `/monitor` with a profile from `std/monitor.profile`.
    #[cfg(feature = "monitor-profile")]
    mod monitored {
        use super::drift::tests::{profile, training};
        use super::*;

        async fn x_profile(store: &Arc<dyn ArtifactStore>) -> Artifact {
            let config = json!({"window": 10, "consecutive": 1});
            profile(store, &[("x", training())], config).await
        }

        async fn report(addr: SocketAddr) -> Value {
            let (status, v) = get(addr, "/monitor").await;
            assert_eq!(status, 200, "{v}");
            v
        }

        #[tokio::test]
        async fn serve_http_monitor_counts_rows_and_swap_resets() {
            let store = new_store();
            let p = x_profile(&store).await;
            let a = profiled_package(&store, "A", None, &p).await;
            let b = profiled_package(&store, "B", None, &p).await;
            let s = serve(&store, &a, ServeOptions::default()).await;
            assert_eq!(
                report(s.addr).await,
                json!({"package": a, "nodes": {"profile": {"window": 10, "rows": 0, "columns": {
                    "x": {"out": null, "missing": null, "consecutive": 0, "drifting": false}
                }}}})
            );
            let rows = serde_json::to_string(&vec![json!({"x": -5}); 13]).unwrap();
            assert_eq!(post(s.addr, &[], &rows).await.0, 200);
            let v = report(s.addr).await;
            assert_eq!(v["nodes"]["profile"]["rows"], 3);
            assert_eq!(
                v["nodes"]["profile"]["columns"]["x"],
                json!({"out": 1.0, "missing": 0.0, "consecutive": 1, "drifting": true})
            );
            // not rows: not counted
            for body in ["{", "1", "[1]", "[]"] {
                post(s.addr, &[], body).await;
            }
            assert_eq!(report(s.addr).await["nodes"]["profile"]["rows"], 3);

            s.handle
                .swap(store.as_ref(), &b, &predictors())
                .await
                .unwrap();
            let v = report(s.addr).await;
            assert_eq!(
                (
                    &v["package"],
                    &v["nodes"]["profile"]["rows"],
                    &v["nodes"]["profile"]["columns"]["x"]["drifting"]
                ),
                (&json!(b), &json!(0), &json!(false))
            );
            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
        }

        // `parse` is called directly: the server runs it on a blocking thread, which the
        // thread-local subscriber does not see.
        #[tokio::test]
        async fn monitor_logs_drift_events_without_values() {
            global_sink();
            let store = new_store();
            let p = x_profile(&store).await;
            let id = profiled_package(&store, "A", None, &p).await;
            let srv = Server::load(store.as_ref(), &id, &predictors(), ServeOptions::default())
                .await
                .unwrap();
            let state = srv.handle().current().unwrap();
            let Form::Package(pkg) = &state.form else {
                panic!("a graph");
            };

            let logs = Logs::default();
            let w = logs.clone();
            let sub = tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .with_ansi(false)
                .without_time()
                .with_max_level(tracing::Level::INFO)
                .finish();
            let _guard = tracing::subscriber::set_default(sub);
            // out of range, then back in
            for value in [-987_654, 4321] {
                let rows = serde_json::to_vec(&vec![json!({ "x": value }); 10]).unwrap();
                parse(
                    pkg,
                    &id,
                    &rows,
                    #[cfg(feature = "serve-on-drift")]
                    None,
                    #[cfg(feature = "serve-mqtt")]
                    None,
                )
                .unwrap();
            }

            let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            for (message, out, consecutive) in [
                ("input drift detected", "out=1.0", "consecutive=1"),
                ("input drift recovered", "out=0.0", "consecutive=0"),
            ] {
                let line = text.lines().find(|l| l.contains(message));
                let line = line.unwrap_or_else(|| panic!("no `{message}` in:\n{text}"));
                let package = format!("package={id}");
                for want in ["WARN", &package, r#"column="x""#, out, consecutive] {
                    assert!(line.contains(want), "missing {want}: {line}");
                }
            }
            assert!(!text.contains("987654") && !text.contains("4321"), "{text}");
        }

        /// A fake webhook answering `status`; each request arrives as `(authorization, body)`.
        #[cfg(feature = "serve-on-drift")]
        async fn webhook(status: StatusCode) -> (String, mpsc::Receiver<(String, Value)>) {
            let (tx, rx) = mpsc::channel(8);
            let hook = axum::routing::post(
                move |headers: axum::http::HeaderMap, body: Bytes| async move {
                    let auth = headers
                        .get("authorization")
                        .map_or("", |v| v.to_str().unwrap());
                    let body = serde_json::from_slice(&body).unwrap();
                    tx.send((auth.to_owned(), body)).await.unwrap();
                    status
                },
            );
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/hook", l.local_addr().unwrap());
            let app = Router::new().route("/hook", hook);
            tokio::spawn(async move { axum::serve(l, app).await });
            (url, rx)
        }

        /// Serves a package monitoring `x` (one window of 10 rows = drift) with the webhook `url`.
        #[cfg(feature = "serve-on-drift")]
        async fn hooked(url: String) -> (ArtifactId, Running) {
            let store = new_store();
            let p = x_profile(&store).await;
            let id = profiled_package(&store, "A", None, &p).await;
            let opts = ServeOptions {
                on_drift: Some(url),
                on_drift_token: Some(Secret::new("hook-s3cret")),
                ..ServeOptions::default()
            };
            let s = serve(&store, &id, opts).await;
            (id, s)
        }

        /// One full window of `x = value`.
        #[cfg(feature = "serve-on-drift")]
        async fn window(addr: SocketAddr, value: i64) {
            let rows = serde_json::to_string(&vec![json!({ "x": value }); 10]).unwrap();
            assert_eq!(post(addr, &[], &rows).await.0, 200);
        }

        #[cfg(feature = "serve-on-drift")]
        #[tokio::test]
        async fn serve_http_on_drift_posts_once_per_start_of_drift() {
            let (url, mut hits) = webhook(StatusCode::ACCEPTED).await;
            let (id, s) = hooked(url).await;
            let want = json!({
                "source": "mallops-serve", "status": "firing", "package": id, "columns": ["x"]
            });
            let hit = async |hits: &mut mpsc::Receiver<(String, Value)>| {
                let got = tokio::time::timeout(Duration::from_secs(5), hits.recv()).await;
                got.expect("no POST").unwrap()
            };
            let quiet = async |hits: &mut mpsc::Receiver<(String, Value)>| {
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert!(hits.try_recv().is_err());
            };
            window(s.addr, -5).await;
            assert_eq!(
                hit(&mut hits).await,
                ("Bearer hook-s3cret".into(), want.clone())
            );
            window(s.addr, -5).await; // still drifting
            window(s.addr, 5000).await; // recovered
            quiet(&mut hits).await;
            window(s.addr, -5).await;
            assert_eq!(hit(&mut hits).await.1, want);
            quiet(&mut hits).await;
            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
        }

        #[cfg(feature = "serve-on-drift")]
        #[tokio::test]
        async fn serve_http_on_drift_never_delays_predict() {
            // accepts the connection (backlog) and never answers
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (_, s) = hooked(format!("http://{}/hook", l.local_addr().unwrap())).await;
            let start = Instant::now();
            window(s.addr, -5).await;
            assert!(
                start.elapsed() < Duration::from_secs(4),
                "{:?}",
                start.elapsed()
            );
            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
        }

        #[cfg(feature = "serve-on-drift")]
        #[tokio::test]
        async fn serve_http_on_drift_failure_is_logged_without_url_or_values() {
            global_sink();
            let logs = Logs::default();
            let w = logs.clone();
            let sub = tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .with_ansi(false)
                .without_time()
                .with_max_level(tracing::Level::WARN)
                .finish();
            let _guard = tracing::subscriber::set_default(sub);
            let (rejecting, _hits) = webhook(StatusCode::INTERNAL_SERVER_ERROR).await;
            // nothing listens on the second URL
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let closed = format!("http://{}/hook", l.local_addr().unwrap());
            drop(l);
            for (url, message) in [
                (rejecting, "drift notification rejected"),
                (closed, "drift notification failed"),
            ] {
                let (_, s) = hooked(url).await;
                window(s.addr, -987_654).await;
                let text = async {
                    loop {
                        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
                        if text.contains(message) {
                            break text;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                };
                let text = tokio::time::timeout(Duration::from_secs(10), text).await;
                let text = text.expect("no warning");
                for secret in ["/hook", "s3cret", "987654"] {
                    assert!(!text.contains(secret), "{secret}: {text}");
                }
                s.stop.send(()).unwrap();
                s.task.await.unwrap().unwrap();
            }
        }

        #[cfg(feature = "preprocess-tabular")]
        #[tokio::test]
        async fn serve_http_monitor_ignores_rejected_rows() {
            let store = new_store();
            let p = x_profile(&store).await;
            let files = std::collections::BTreeMap::from([(
                mallops_core::RelPath::parse(crate::TRANSFORM_FILE).unwrap(),
                br#"{"v":1,"target":"y","input":[{"name":"x","type":"float64"}],"steps":[]}"#
                    .as_slice(),
            )]);
            let m = Manifest::new(ArtifactKind::Transform, "json");
            let t = put(&store, m, PayloadSource::Files(files)).await;
            let id = profiled_package(&store, "A", Some(&t), &p).await;
            let s = serve(&store, &id, ServeOptions::default()).await;
            assert_eq!(post(s.addr, &[], r#"{"x": 1}"#).await.0, 200);
            let (status, v) = post(s.addr, &[], r#"[{"x": 2}, {"x": "a"}]"#).await;
            assert_eq!(status, 400, "{v}");
            assert_eq!(report(s.addr).await["nodes"]["profile"]["rows"], 1);
            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
        }

        #[cfg(feature = "serve-grpc")]
        #[tokio::test]
        async fn serve_grpc_metrics_port_has_monitor() {
            global_sink();
            let store = new_store();
            let p = x_profile(&store).await;
            let id = profiled_package(&store, "A", None, &p).await;
            let srv = Server::load(store.as_ref(), &id, &predictors(), ServeOptions::default())
                .await
                .unwrap();
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let m = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let maddr = m.local_addr().unwrap();
            let (stop, rx) = oneshot::channel();
            let task = tokio::spawn(srv.run_grpc_with_metrics(l, m, async {
                let _ = rx.await;
            }));
            assert_eq!(report(maddr).await["package"], json!(id));
            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
        }
    }

    /// The packages of the section `inference`.
    mod graph {
        use tokio::sync::Notify;

        use super::*;
        use crate::inference::{Fixture, chain, scripts};

        /// `http` → the `models`, one after the other → `out`. A model answers its own id and
        /// reads every column.
        pub(super) async fn graph(
            store: &Arc<dyn ArtifactStore>,
            flavor: &str,
            models: &[&str],
        ) -> ArtifactId {
            graph_with(store, flavor, models, |_| {}).await
        }

        /// The same, with its nodes changed by `change`.
        async fn graph_with(
            store: &Arc<dyn ArtifactStore>,
            flavor: &str,
            models: &[&str],
            change: impl Fn(&mut Value),
        ) -> ArtifactId {
            let mut f = Fixture::on(Arc::clone(store)).await;
            let m = Manifest::new(ArtifactKind::Model, "txt").with_flavor(flavor);
            for id in models {
                let files = [("data", id.as_bytes())];
                f.put(&format!("step.{id}"), m.clone(), &files).await;
            }
            let nodes: Vec<_> = models.iter().map(|id| (*id, "t/model", None)).collect();
            let mut with = chain(&nodes);
            change(&mut with["nodes"]);
            f.package(with).await.unwrap().id()
        }

        /// `source` → `m`, a model that reads the column `x` → `out`.
        pub(super) async fn needs_x(store: &Arc<dyn ArtifactStore>, source: &str) -> ArtifactId {
            let mut f = Fixture::on(Arc::clone(store)).await;
            let m = Manifest::new(ArtifactKind::Model, "txt")
                .with_flavor(MOCK)
                .with_io_schema(json!({"input": [{"name": "x", "type": "int64"}]}));
            f.put("step.m", m, &[("data", b"A")]).await;
            let mut with = chain(&[("m", "t/model", None)]);
            with["nodes"]["http"]["use"] = json!(source);
            f.package(with).await.unwrap().id()
        }

        /// The same model in a package of 0.2 and in a graph.
        async fn both(store: &Arc<dyn ArtifactStore>, flavor: &str) -> [ArtifactId; 2] {
            let old = mock_package(store, flavor, "A").await;
            [old, graph(store, flavor, &["A"]).await]
        }

        async fn until(what: &str, done: impl Fn() -> bool) {
            let t0 = Instant::now();
            while !done() {
                assert!(t0.elapsed() < Duration::from_secs(30), "never: {what}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        async fn stop(s: Running) {
            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
        }

        #[cfg(feature = "preprocess-tabular")]
        #[tokio::test]
        async fn same_answers_as_the_package_of_0_2() {
            use crate::ingest::{Column, ColumnType};
            use crate::preprocess::transform::{Affine, FittedStep};

            let col = |name: &str, ty| Column {
                name: name.into(),
                ty,
            };
            let affine = Affine {
                offset: 1.0,
                scale: 2.0,
            };
            let transform = FittedTransform::new(
                "y".into(),
                vec![col("id", ColumnType::Float64), col("y", ColumnType::Int64)],
                vec![FittedStep::Scale {
                    params: [("id".to_owned(), affine)].into(),
                }],
            );
            let id = json!({"name": "id", "type": "float64"});
            let y = json!({"name": "y", "type": "int64"});
            let columns = json!([id, y]);
            let tm = Manifest::new(ArtifactKind::Transform, "json")
                .with_io_schema(json!({"input": columns, "output": columns}));
            let mm = Manifest::new(ArtifactKind::Model, "txt")
                .with_flavor(MOCK)
                .with_io_schema(json!({"input": [id], "output": [y]}));

            let store = new_store();
            let mut f = Fixture::on(Arc::clone(&store)).await;
            let json = transform.to_json().unwrap();
            f.put("step.scale", tm, &[(crate::TRANSFORM_FILE, &json)])
                .await;
            f.put("step.model", mm, &[("data", b"A")]).await;
            let step = |id| f.inputs.get(id).unwrap().clone();
            let old = package(&store, &step("step.model"), Some(&step("step.scale"))).await;
            let nodes = [
                ("scale", "std/preprocess.tabular", None),
                ("model", "t/model", None),
            ];
            let new = f.package(chain(&nodes)).await.unwrap().id();

            let old = serve(&store, &old, ServeOptions::default()).await;
            let new = serve(&store, &new, ServeOptions::default()).await;
            for (body, want) in [
                (r#"{"id": 5}"#, json!({"answer": "A", "id": 2.0})),
                (
                    r#"[{"id": 3, "more": 0}, {"id": 1}]"#,
                    json!([{"answer": "A", "id": 1.0}, {"answer": "A", "id": 0.0}]),
                ),
                (r#"[{"id": 3}]"#, json!([{"answer": "A", "id": 1.0}])),
                ("[]", json!([])),
            ] {
                let want = (200, want);
                assert_eq!(post(old.addr, &[], body).await, want, "{body}");
                assert_eq!(post(new.addr, &[], body).await, want, "{body}");
            }
            for body in ["1", "[1]", "{"] {
                let want = post(old.addr, &[], body).await;
                assert_eq!(want.0, 400);
                assert_eq!(post(new.addr, &[], body).await, want, "{body}");
            }
        }

        #[tokio::test]
        async fn a_refusal_has_node_and_index_and_a_failure_is_generic() {
            let store = new_store();
            let id = needs_x(&store, "std/source.http").await;
            let s = serve(&store, &id, ServeOptions::default()).await;
            let body = r#"[{"x": 1, "z": "PRIVATE"}, {"z": "PRIVATE"}]"#;
            let want = json!({
                "error": "row 1 refused by `m`: missing column 'x'", "node": "m", "index": 1,
            });
            assert_eq!(post(s.addr, &[], body).await, (400, want));

            let id = graph(&store, MOCK, &["A"]).await;
            let s = serve(&store, &id, ServeOptions::default()).await;
            let want = (500, json!({"error": "prediction failed"}));
            assert_eq!(post(s.addr, &[], r#"{"fail": true}"#).await, want);

            // A refusal of the whole request has no index.
            let fail = Fail::from(Failure {
                node: "n".into(),
                index: None,
                message: "why".into(),
                kind: FailureKind::Refused,
            });
            assert_eq!(json!(fail), json!({"error": "why", "node": "n"}));
        }

        // current_thread runtime: the thread-local subscriber also sees the server's tasks.
        #[tokio::test]
        async fn a_stopped_graph_request_is_a_timeout_not_a_failure() {
            global_sink();
            let logs = Logs::default();
            let w = logs.clone();
            let sub = tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish();
            let _guard = tracing::subscriber::set_default(sub);

            let store = new_store();
            let id = graph(&store, MOCK, &["A"]).await;
            let (reg, calls) = counting();
            let opts = ServeOptions {
                timeout: Duration::from_millis(300),
                ..batching(2, Duration::from_millis(5))
            };
            let s = serve_with(&store, &id, &reg, opts).await;
            let addr = s.addr;
            let busy = r#"[{"until_calls": 2}, {}]"#;
            let busy = tokio::spawn(async move { post(addr, &[], busy).await.0 });
            until("the model", || calls.load(Ordering::SeqCst) == 1).await;
            assert_eq!(post(s.addr, &[], "{}").await.0, 504);
            assert_eq!(busy.await.unwrap(), 504);
            calls.fetch_add(1, Ordering::SeqCst);
            stop(s).await;

            let fail = Fail::from(Failure {
                node: "m".into(),
                index: None,
                message: "stopped".into(),
                kind: FailureKind::Stopped,
            });
            assert_eq!(fail.status, StatusCode::GATEWAY_TIMEOUT);
            let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            assert!(text.contains("status=504"), "{text}");
            assert!(!text.contains("prediction failed"), "{text}");
        }

        #[tokio::test]
        async fn after_a_timeout_the_next_node_does_not_start() {
            let store = new_store();
            let id = graph(&store, MOCK, &["A", "B"]).await;
            let (reg, calls) = counting();
            let opts = ServeOptions {
                timeout: Duration::from_millis(300),
                ..ServeOptions::default()
            };
            let s = serve_with(&store, &id, &reg, opts).await;
            assert_eq!(answer(s.addr, "{}").await, "B");
            assert_eq!(calls.load(Ordering::SeqCst), 2);

            let (status, v) = post(s.addr, &[], r#"{"until_calls": 4}"#).await;
            assert_eq!((status, v), (504, json!({"error": "request timed out"})));
            until("the first node", || calls.load(Ordering::SeqCst) == 3).await;
            // This lets the first node end; `run` returns when the whole computation has.
            calls.fetch_add(1, Ordering::SeqCst);
            stop(s).await;
            assert_eq!(calls.load(Ordering::SeqCst), 4);
        }

        #[tokio::test]
        async fn two_requests_share_a_model_call() {
            let store = new_store();
            let id = graph(&store, MOCK, &["A"]).await;
            let (reg, calls) = counting();
            // flushes by size (3 rows), never by the delay
            let s = serve_with(&store, &id, &reg, batching(3, Duration::from_secs(10))).await;
            let addr = s.addr;
            let one = tokio::spawn(async move { post(addr, &[], r#"{"id": 0}"#).await });
            let two = post(s.addr, &[], r#"[{"id": 1}, {"id": 2}]"#).await;
            let row = |id: u64| json!({"answer": "A", "id": id});
            assert_eq!(one.await.unwrap(), (200, row(0)));
            assert_eq!(two, (200, json!([row(1), row(2)])));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn a_request_that_expires_in_the_queue_never_reaches_the_model() {
            let store = new_store();
            for id in both(&store, MOCK).await {
                let (reg, calls) = counting();
                let opts = ServeOptions {
                    timeout: Duration::from_millis(300),
                    ..batching(2, Duration::from_millis(5))
                };
                let s = serve_with(&store, &id, &reg, opts).await;
                let addr = s.addr;
                // A full batch, which keeps the model busy until this test lets it go.
                let busy = r#"[{"until_calls": 2}, {}]"#;
                let busy = tokio::spawn(async move { post(addr, &[], busy).await.0 });
                until("the model", || calls.load(Ordering::SeqCst) == 1).await;
                assert_eq!(post(s.addr, &[], "{}").await.0, 504);
                assert_eq!(busy.await.unwrap(), 504);
                calls.fetch_add(1, Ordering::SeqCst);
                // `run` returns when the queue has dealt with both.
                stop(s).await;
                assert_eq!(calls.load(Ordering::SeqCst), 2);
            }
        }

        /// A model that notes whether its directory exists at the end of a call, which waits for
        /// `open`, and when it is freed.
        #[derive(Clone, Default)]
        struct Watched {
            dir: PathBuf,
            called: Arc<Notify>,
            open: Arc<Notify>,
            seen: Arc<std::sync::Mutex<Vec<bool>>>,
        }

        impl Predictor for Watched {
            fn flavors(&self) -> &[&str] {
                &["mock-watched"]
            }
            fn executes_code(&self) -> bool {
                false
            }
            fn load<'a>(
                &'a self,
                _: &'a Artifact,
                dir: &'a Path,
            ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
                let mut model = self.clone();
                model.dir = dir.to_owned();
                Box::pin(async { Ok(Box::new(WatchedModel(model)) as Box<dyn LoadedPredictor>) })
            }
        }

        struct WatchedModel(Watched);

        impl WatchedModel {
            fn look(&self) {
                self.0.seen.lock().unwrap().push(self.0.dir.exists());
            }
        }

        impl Drop for WatchedModel {
            fn drop(&mut self) {
                self.look();
            }
        }

        impl LoadedPredictor for WatchedModel {
            fn predict(&self, _: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
                unreachable!("the server sends batches")
            }
            fn predict_batch(
                &self,
                inputs: Vec<PredictInput>,
            ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
                Box::pin(async move {
                    self.0.called.notify_one();
                    self.0.open.notified().await;
                    self.look();
                    Ok(inputs)
                })
            }
        }

        #[tokio::test]
        async fn the_directory_outlives_a_call_after_a_timeout_and_a_swap() {
            let store = new_store();
            let next = both(&store, MOCK).await;
            for (id, next) in both(&store, "mock-watched").await.into_iter().zip(next) {
                let watched = Watched::default();
                let mut reg = predictors();
                reg.register(Arc::new(watched.clone())).unwrap();
                let opts = ServeOptions {
                    timeout: Duration::from_millis(300),
                    ..batching(2, Duration::from_millis(5))
                };
                let s = serve_with(&store, &id, &reg, opts).await;
                let dir = pkg_dir(&s.handle);
                assert_eq!(post(s.addr, &[], "{}").await.0, 504);
                watched.called.notified().await;
                assert!(s.handle.swap(store.as_ref(), &next, &reg).await.unwrap());
                assert!(dir.exists(), "in use by the model");
                watched.open.notify_one();
                until("the directory is freed", || !dir.exists()).await;
                assert_eq!(*watched.seen.lock().unwrap(), [true, true]);
                stop(s).await;
            }
        }

        #[tokio::test]
        async fn batching_needs_exactly_one_model() {
            let store = new_store();
            // Loading a model would be another error: no flavor is registered.
            let reg = PredictorRegistry::new();
            let load = async |id, size| {
                let opts = batching(size, Duration::from_millis(5));
                let err = Server::load(store.as_ref(), &id, &reg, opts).await.err();
                err.map(|e| e.to_string()).unwrap_or_default()
            };
            for models in [&[][..], &["A", "B"]] {
                let id = graph(&store, MOCK, models).await;
                let e = load(id, 2).await;
                let want = format!(
                    "config error: package {id} has {} models: --max-batch-size above 1 needs \
                     exactly one",
                    models.len()
                );
                assert_eq!(e, want);
                assert_ne!(load(id, 1).await, want);
            }
        }

        #[tokio::test]
        async fn health_ready_and_monitor() {
            let store = new_store();
            let id = graph(&store, MOCK, &["A"]).await;
            let s = serve(&store, &id, ServeOptions::default()).await;
            let want = json!({
                "status": "ok", "package": id, "flavor": "mallops-graph",
                "pid": std::process::id(),
            });
            assert_eq!(health(s.addr).await, want);
            let want = json!({"status": "ready", "package": id, "flavor": "mallops-graph"});
            assert_eq!(get(s.addr, "/ready").await, (200, want));
            let want = json!({"package": id, "nodes": {}});
            assert_eq!(get(s.addr, "/monitor").await, (200, want));
        }

        /// Counts the downloads; `first` is the manifest that the first `get` answers with.
        struct Spy {
            store: Arc<dyn ArtifactStore>,
            fetches: AtomicUsize,
            first: std::sync::Mutex<Option<Manifest>>,
        }

        impl Spy {
            fn new(store: &Arc<dyn ArtifactStore>, first: Option<Manifest>) -> Self {
                Self {
                    store: Arc::clone(store),
                    fetches: AtomicUsize::new(0),
                    first: std::sync::Mutex::new(first),
                }
            }

            /// The error of a server that starts with `id`, and the downloads.
            async fn refusal(&self, id: &ArtifactId, opts: &ServeOptions) -> (String, usize) {
                let r = Server::load(self, id, &predictors(), opts.clone()).await;
                let e = r.map(drop).unwrap_err().to_string();
                (e, self.fetches.load(Ordering::SeqCst))
            }
        }

        impl ArtifactStore for Spy {
            fn put<'a>(
                &'a self,
                manifest: Manifest,
                payload: PayloadSource<'a>,
            ) -> BoxFuture<'a, Result<ArtifactId, Error>> {
                self.store.put(manifest, payload)
            }
            fn get<'a>(
                &'a self,
                id: &'a ArtifactId,
            ) -> BoxFuture<'a, Result<Option<Artifact>, Error>> {
                match self.first.lock().unwrap().take() {
                    Some(m) => Box::pin(async { Ok(Some(Artifact::new(*id, m))) }),
                    None => self.store.get(id),
                }
            }
            fn fetch<'a>(
                &'a self,
                id: &'a ArtifactId,
                dest: &'a Path,
            ) -> BoxFuture<'a, Result<PathBuf, Error>> {
                self.fetches.fetch_add(1, Ordering::SeqCst);
                self.store.fetch(id, dest)
            }
            fn verify<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<(), Error>> {
                self.store.verify(id)
            }
            fn exists<'a>(&'a self, id: &'a ArtifactId) -> BoxFuture<'a, Result<bool, Error>> {
                self.store.exists(id)
            }
            fn put_meta<'a>(
                &'a self,
                key: &'a RelPath,
                data: &'a [u8],
            ) -> BoxFuture<'a, Result<(), Error>> {
                self.store.put_meta(key, data)
            }
            fn get_meta<'a>(
                &'a self,
                key: &'a RelPath,
            ) -> BoxFuture<'a, Result<Option<Vec<u8>>, Error>> {
                self.store.get_meta(key)
            }
            fn list_meta<'a>(
                &'a self,
                prefix: &'a RelPath,
            ) -> BoxFuture<'a, Result<Vec<RelPath>, Error>> {
                self.store.list_meta(prefix)
            }
            fn delete_meta<'a>(&'a self, key: &'a RelPath) -> BoxFuture<'a, Result<(), Error>> {
                self.store.delete_meta(key)
            }
        }

        /// A summary that asks for nothing.
        fn nothing() -> Value {
            json!({
                "source": "std/source.http", "sinks": ["std/sink.reply"], "flavors": [MOCK],
                "code": [], "env": [], "secrets": [], "connections": [], "tls_files": [],
            })
        }

        fn everything() -> Value {
            let mut all = nothing();
            all["env"] = json!(["LANG", "BROKER_URL"]);
            all["secrets"] = json!(["MQTT_PASSWORD"]);
            all["connections"] = json!([
                {"node": "mqtt", "url": "${env:BROKER_URL}"},
                {"node": "out", "url": "mqtt://b"},
            ]);
            all["tls_files"] = json!(["ca.pem\n\u{1b}[2J"]);
            all
        }

        fn manifest(summary: Value) -> Manifest {
            Manifest::new(ArtifactKind::Package, "dir")
                .with_flavor(GRAPH_FLAVOR)
                .with_metadata_entry(SUMMARY, summary)
        }

        /// A package that has only a manifest: what reads its contents fails.
        async fn claims(store: &Arc<dyn ArtifactStore>, m: Manifest) -> ArtifactId {
            put(store, m, PayloadSource::Bytes(b"x")).await.id()
        }

        /// A graph with scripts, which name `LANG`, `PYTHON` and the secret `TOKEN`.
        async fn with_scripts(store: &Arc<dyn ArtifactStore>) -> Artifact {
            let f = Fixture::on(Arc::clone(store)).await;
            f.package(scripts()).await.unwrap()
        }

        fn trust(code: bool, io: bool) -> ServeOptions {
            ServeOptions {
                trust_unsafe_flavors: code,
                trust_package_io: io,
                ..ServeOptions::default()
            }
        }

        #[cfg(not(feature = "external"))]
        const CANNOT_RUN: &str =
            "config error: this build cannot run `std/external` (node `clean`)";

        #[tokio::test]
        async fn what_a_graph_uses_is_refused_before_the_download() {
            let store = new_store();
            let id = claims(&store, manifest(everything())).await;
            let want = format!(
                "config error: package {id} uses the environment of this machine, which is not \
                 allowed by default:\n  \
                 env: BROKER_URL, LANG\n  \
                 secrets: MQTT_PASSWORD\n  \
                 connections: ${{env:BROKER_URL}} (mqtt), mqtt://b (out)\n  \
                 TLS files: ca.pem\\n\\u{{1b}}[2J\n\
                 Sign it and use --require-signature, or pass --trust-package-io."
            );
            let spy = Spy::new(&store, None);
            let opts = ServeOptions::default();
            assert_eq!(spy.refusal(&id, &opts).await, (want.clone(), 0));

            let a = graph(&store, MOCK, &["A"]).await;
            let s = serve(&store, &a, opts).await;
            let r = s.handle.swap(&spy, &id, &predictors()).await;
            assert_eq!(r.unwrap_err().to_string(), want);
            assert_eq!(spy.fetches.load(Ordering::SeqCst), 0);
            assert_eq!(answer(s.addr, "{}").await, "A");

            // Each kind is enough.
            for kind in ["env", "secrets", "connections", "tls_files"] {
                let mut one = nothing();
                one[kind] = everything()[kind].clone();
                let id = claims(&store, manifest(one)).await;
                let (e, fetches) = spy.refusal(&id, &trust(true, false)).await;
                assert!(e.contains("--trust-package-io"), "{kind}: {e}");
                assert_eq!(fetches, 0);
            }
        }

        #[tokio::test]
        async fn trust_allows_what_a_graph_uses() {
            let (store, reg) = (new_store(), predictors());
            let id = claims(&store, manifest(everything())).await;
            let source = trust(false, true).check(&*store, &id, &reg).await.unwrap();
            assert_eq!(source.as_deref(), Some("std/source.http"));
            let old = mock_package(&store, MOCK, "A").await;
            let source = trust(false, false).check(&*store, &old, &reg).await;
            assert_eq!(source.unwrap(), None);

            // One error has all that is missing, and only that.
            let id = with_scripts(&store).await.id();
            let spy = Spy::new(&store, None);
            for (code, io) in [(false, false), (false, true), (true, false)] {
                let (e, fetches) = spy.refusal(&id, &trust(code, io)).await;
                assert_eq!(e.contains("\n  code: clean, media\n"), !code, "{e}");
                assert_eq!(e.contains("--trust-unsafe-flavors"), !code, "{e}");
                let names = "\n  env: LANG, PYTHON\n  secrets: TOKEN\n";
                assert_eq!(e.contains(names), !io, "{e}");
                assert_eq!(e.contains("--trust-package-io"), !io, "{e}");
                assert_eq!(fetches, 0);
            }
            let (e, _) = spy.refusal(&id, &trust(true, true)).await;
            #[cfg(not(feature = "external"))]
            assert_eq!(e, CANNOT_RUN);
            #[cfg(feature = "external")]
            assert!(
                e.contains("missing environment variable") || e.contains("secret `TOKEN`"),
                "{e}"
            );
        }

        #[cfg(feature = "signing")]
        #[tokio::test]
        async fn a_signature_allows_what_a_graph_uses_but_not_its_code() {
            use crate::signing::{TrustedKeys, sign};

            let key = Secret::new(include_str!("../tests/fixtures/signing/a.pem"));
            let trusted = include_str!("../tests/fixtures/signing/a.pub.pem");
            let signed = |code, io| ServeOptions {
                require_signature: Some(TrustedKeys::from_pem(trusted).unwrap()),
                ..trust(code, io)
            };
            let (store, reg) = (new_store(), predictors());
            let id = claims(&store, manifest(everything())).await;
            let e = signed(true, true).check(&*store, &id, &reg).await;
            let e = e.unwrap_err().to_string();
            assert!(e.contains("not signed by a trusted key"), "{e}");
            sign(&*store, &id, &key).await.unwrap();
            let source = signed(false, false).check(&*store, &id, &reg).await;
            assert_eq!(source.unwrap().as_deref(), Some("std/source.http"));

            let id = with_scripts(&store).await.id();
            sign(&*store, &id, &key).await.unwrap();
            let spy = Spy::new(&store, None);
            let (e, fetches) = spy.refusal(&id, &signed(false, false)).await;
            assert!(e.contains("code: clean, media"), "{e}");
            assert!(!e.contains("LANG"), "{e}");
            assert_eq!(fetches, 0);
            let (e, _) = spy.refusal(&id, &signed(true, false)).await;
            #[cfg(not(feature = "external"))]
            assert_eq!(e, CANNOT_RUN);
            #[cfg(feature = "external")]
            assert!(
                e.contains("missing environment variable") || e.contains("secret `TOKEN`"),
                "{e}"
            );
        }

        #[tokio::test]
        async fn a_flavor_that_executes_code_is_refused_before_the_download() {
            let store = new_store();
            let id = graph(&store, UNSAFE, &["A"]).await;
            let spy = Spy::new(&store, None);
            let (e, fetches) = spy.refusal(&id, &trust(false, true)).await;
            assert!(e.contains("\n  flavors: mock-unsafe\n"), "{e}");
            assert!(e.contains("--trust-unsafe-flavors"), "{e}");
            assert_eq!(fetches, 0);
            let s = serve(&store, &id, trust(true, false)).await;
            assert_eq!(answer(s.addr, "{}").await, "A");

            // Without a predictor nothing says that it executes code.
            let mut m = nothing();
            m["flavors"] = json!(["mallops-rules", "unknown"]);
            let id = claims(&store, manifest(m)).await;
            let opts = ServeOptions::default();
            opts.check(&*store, &id, &predictors()).await.unwrap();
        }

        #[tokio::test]
        async fn a_wrong_summary_is_refused() {
            let store = new_store();
            let opts = trust(true, true);
            let mut wrong = vec![Value::Null, json!({}), json!("none")];
            for field in nothing().as_object().unwrap().keys() {
                let mut m = nothing();
                m.as_object_mut().unwrap().remove(field);
                wrong.push(m);
                let mut m = nothing();
                m[field] = json!(1);
                wrong.push(m);
            }
            let mut m = nothing();
            m["devices"] = json!(["gpu"]);
            wrong.push(m);
            let mut wrong: Vec<_> = wrong.into_iter().map(manifest).collect();
            let mut absent = manifest(Value::Null);
            absent.metadata.clear();
            wrong.push(absent);
            for m in wrong {
                let text = format!("{:?}", m.metadata);
                let id = claims(&store, m).await;
                let (e, fetches) = Spy::new(&store, None).refusal(&id, &opts).await;
                assert!(e.contains("invalid package: `metadata.inference`"), "{e}");
                assert_eq!(fetches, 0, "{text}");
            }

            // A field name of the package adds no line and no control code.
            let mut m = nothing();
            m["\u{1b}[2J\nerror: fake"] = json!(1);
            let id = claims(&store, manifest(m)).await;
            let (e, _) = Spy::new(&store, None).refusal(&id, &opts).await;
            assert!(e.contains("unknown field"), "{e}");
            assert!(!e.contains(['\u{1b}', '\n']), "{e:?}");

            // A package that lies has a valid id.
            let real = with_scripts(&store).await;
            let mut lie = real.manifest().clone();
            lie.metadata.insert(SUMMARY.into(), nothing());
            let dir = tempfile::tempdir().unwrap();
            let dir = store
                .fetch(&real.id(), &dir.path().join("p"))
                .await
                .unwrap();
            let id = put(&store, lie.clone(), PayloadSource::Dir(&dir))
                .await
                .id();
            let opts = ServeOptions::default();
            let (e, _) = Spy::new(&store, None).refusal(&id, &opts).await;
            assert!(e.contains("differs from the contents"), "{e}");

            // A store that lies only the first time.
            let (e, fetches) = Spy::new(&store, Some(lie)).refusal(&real.id(), &opts).await;
            assert!(e.contains("env: LANG, PYTHON"), "{e}");
            assert!(e.contains("code: clean, media"), "{e}");
            assert_eq!(fetches, 1);
        }

        #[cfg(not(feature = "serve-grpc"))]
        #[tokio::test]
        async fn a_build_without_grpc_refuses_its_source_after_the_permissions() {
            let store = new_store();
            let spy = Spy::new(&store, None);
            let want = "config error: this build cannot run `std/source.grpc` (node `http`)";
            let id = needs_x(&store, "std/source.grpc").await;
            let (e, _) = spy.refusal(&id, &ServeOptions::default()).await;
            assert_eq!(e, want);

            let mut with = scripts();
            with["nodes"]["http"]["use"] = json!("std/source.grpc");
            let f = Fixture::on(Arc::clone(&store)).await;
            let id = f.package(with).await.unwrap().id();
            let (e, _) = spy.refusal(&id, &ServeOptions::default()).await;
            assert!(e.contains("--trust-package-io"), "{e}");
            let (e, _) = spy.refusal(&id, &trust(true, true)).await;
            assert_eq!(e, want);
        }

        /// `next` cannot replace `id`, which stays in service.
        async fn needs_restart(
            store: &Arc<dyn ArtifactStore>,
            (id, next): (&ArtifactId, &ArtifactId),
            opts: ServeOptions,
            why: &str,
        ) {
            let s = serve(store, id, opts).await;
            let r = s.handle.swap(store.as_ref(), next, &predictors()).await;
            let e = r.unwrap_err().to_string();
            assert!(e.contains("restart the server"), "{e}");
            assert!(e.contains(why), "{e}");
            assert_eq!(health(s.addr).await["package"], json!(id));
            assert_eq!(answer(s.addr, "{}").await, "A");
        }

        #[tokio::test]
        async fn a_swap_that_needs_a_restart_keeps_the_old_package() {
            let store = new_store();
            let [old, a] = both(&store, MOCK).await;
            let opts = ServeOptions::default;
            let why = "made from the section `inference`";
            needs_restart(&store, (&a, &old), opts(), why).await;
            needs_restart(&store, (&old, &a), opts(), why).await;

            type Change = fn(&mut Value);
            let changes: &[Change] = &[
                |g| {
                    let http = g.as_object_mut().unwrap().remove("http").unwrap();
                    g["api"] = http;
                    g["B"]["in"]["data"] = json!("api.rows");
                },
                |g| {
                    let out = g.as_object_mut().unwrap().remove("out").unwrap();
                    g["reply"] = out;
                },
                |g| g["out"]["with"] = Value::Null,
                #[cfg(feature = "serve-grpc")]
                |g| g["http"]["use"] = json!("std/source.grpc"),
            ];
            for change in changes {
                let next = graph_with(&store, MOCK, &["B"], change).await;
                let why = "its source or its sinks are different";
                needs_restart(&store, (&a, &next), opts(), why).await;
            }

            // Also when it is trusted.
            let next = with_scripts(&store).await.id();
            let why = "it also uses\n  env: LANG, PYTHON\n  secrets: TOKEN";
            needs_restart(&store, (&a, &next), trust(true, true), why).await;

            let next = graph(&store, MOCK, &["B", "C"]).await;
            let batch = batching(2, Duration::from_millis(5));
            let why = "has 2 models: --max-batch-size above 1 needs exactly one";
            needs_restart(&store, (&a, &next), batch, why).await;
            // Without batching nothing else is different.
            let s = serve(&store, &a, opts()).await;
            let r = s.handle.swap(store.as_ref(), &next, &predictors()).await;
            assert!(r.unwrap());
            assert_eq!(answer(s.addr, "{}").await, "C");
        }

        /// The rules of `v` → a model that reads the columns `reads`, or does not say.
        #[cfg(feature = "validate")]
        async fn ruled(
            store: &Arc<dyn ArtifactStore>,
            config: Value,
            reads: Option<Value>,
        ) -> ArtifactId {
            let mut f = Fixture::on(Arc::clone(store)).await;
            f.put_rules("step.v", config).await;
            let mut m = Manifest::new(ArtifactKind::Model, "txt").with_flavor(MOCK);
            if let Some(reads) = reads {
                m = m.with_io_schema(json!({ "input": reads }));
            }
            f.put("step.m", m, &[("data", b"A")]).await;
            let nodes = [("v", "std/validate.tabular", None), ("m", "t/model", None)];
            f.package(chain(&nodes)).await.unwrap().id()
        }

        #[cfg(feature = "validate")]
        #[tokio::test]
        async fn the_limits_of_the_rules_are_logged_once_when_a_package_goes_into_service() {
            global_sink();
            let logs = Logs::default();
            let w = logs.clone();
            let sub = tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish();
            let _guard = tracing::subscriber::set_default(sub);
            // What was logged since the last call about the rules.
            let logged = || {
                let text = std::mem::take(&mut *logs.0.lock().unwrap());
                let text = String::from_utf8(text).unwrap();
                let lines = text.lines().filter(|l| l.contains("validation rules"));
                lines.map(str::to_owned).collect::<Vec<_>>()
            };

            let store = new_store();
            let config = json!({
                "min_rows": 1,
                "checks": {"x": {"min": 0, "unique": true}, "y": {"min": 0}},
            });
            let x = Some(json!([{"name": "x", "type": "int64"}]));
            let known = ruled(&store, config.clone(), x.clone()).await;
            let s = serve(&store, &known, ServeOptions::default()).await;
            assert_eq!(post(s.addr, &[], r#"{"x": 1}"#).await.0, 200);
            assert_eq!(post(s.addr, &[], r#"{"x": -1}"#).await.0, 400);
            let lines = logged();
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(lines[0].contains(" INFO "), "{lines:?}");
            let fields = r#"node="v" only_in_build="min_rows, checks.x.unique""#;
            assert!(lines[0].ends_with(fields), "{lines:?}");

            // A refused reload: the graph is loaded, its model is not.
            let next = ruled(&store, config, None).await;
            let none = PredictorRegistry::new();
            let r = s.handle.swap(store.as_ref(), &next, &none).await;
            assert!(r.is_err());
            assert_eq!(logged(), [""; 0]);

            let reg = predictors();
            let swap = |id| s.handle.swap(store.as_ref(), id, &reg);
            assert!(swap(&next).await.unwrap());
            assert!(!swap(&next).await.unwrap());
            let lines = logged();
            assert_eq!(lines.len(), 1, "{lines:?}");
            let fields = format!(r#"{fields} absence_not_checked="x, y""#);
            assert!(lines[0].ends_with(&fields), "{lines:?}");

            let quiet = ruled(&store, json!({"checks": {"x": {"min": 0}}}), x).await;
            assert!(swap(&quiet).await.unwrap());
            assert_eq!(logged(), [""; 0]);
        }

        #[test]
        fn only_what_the_old_graph_does_not_use_is_more() {
            let summary = |v: Value| Summary::parse(&v).unwrap();
            let all = summary(everything());
            assert_eq!(all.io_beyond(&all), "");
            assert_eq!(summary(nothing()).io_beyond(&all), "");
            let mut more = everything();
            more["env"] = json!(["NEW", "LANG"]);
            more["connections"][1]["url"] = json!("mqtt://c");
            assert_eq!(
                summary(more).io_beyond(&all),
                "  env: NEW\n  connections: mqtt://c (out)\n"
            );
        }

        #[test]
        fn serve_options_debug_hides_secrets() {
            let provider =
                MemorySecretProvider::default().with_secret("TOK", "SUPER_SECRET_VALUE_999");
            let opts = ServeOptions {
                secrets: Some(Arc::new(provider)),
                ..ServeOptions::default()
            };
            let dbg = format!("{opts:?}");
            assert!(!dbg.contains("SUPER_SECRET_VALUE_999"), "{dbg}");
            assert!(!dbg.contains("TOK"), "{dbg}");
        }

        /// Builds a graph package with a single shared `std/external` script (with a file in
        /// `state/` so read-only permissions are exercised) on `source`.
        #[cfg(all(unix, feature = "external"))]
        pub(super) async fn script_graph(
            store: &Arc<dyn ArtifactStore>,
            source: &str,
            py: &str,
            state_val: &str,
        ) -> ArtifactId {
            let mut f = Fixture::on(Arc::clone(store)).await;
            let step = json!({
                "v": 1,
                "config": {
                    "inputs": {"data": "dataset"},
                    "outputs": {"data": "dataset"},
                    "command": ["python3", "./s.py"],
                    "files": ["s.py"],
                },
                "input_columns": {"data": []},
                "output_columns": null,
            })
            .to_string();
            let manifest =
                Manifest::new(ArtifactKind::Transform, "dir").with_flavor("mallops-rows");
            f.put(
                "step.s",
                manifest,
                &[
                    ("step.json", step.as_bytes()),
                    ("files/s.py", py.as_bytes()),
                    ("state/val.txt", state_val.as_bytes()),
                ],
            )
            .await;
            let mut with = chain(&[("s", "std/external", None)]);
            with["nodes"]["http"]["use"] = json!(source);
            f.package(with).await.unwrap().id()
        }

        #[cfg(all(unix, feature = "external"))]
        #[tokio::test]
        async fn swap_cleans_up_old_script_workdir_with_readonly_state() {
            let py = r#"import json, os, sys
from pathlib import Path
val = Path("state/val.txt").read_text()
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    outs = [{"cwd": os.getcwd(), "state": val} for _ in req["inputs"]]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#;
            let store = new_store();
            let id1 = script_graph(&store, "std/source.http", py, "v1").await;
            let id2 = script_graph(&store, "std/source.http", py, "v2").await;
            let s = serve(&store, &id1, trust(true, false)).await;

            let (status, r1) = post(s.addr, &[], "{}").await;
            assert_eq!(status, 200, "{r1}");
            assert_eq!(r1["state"], "v1");
            let old_cwd = PathBuf::from(r1["cwd"].as_str().unwrap());
            // `old_cwd` is `<tempdir>/work/000`, strictly outside `<tempdir>/package`.
            let old_root = old_cwd.parent().unwrap().parent().unwrap().to_path_buf();
            assert!(old_cwd.exists());
            assert!(
                !old_cwd.components().any(|c| c.as_os_str() == "package"),
                "script must not run inside the verified package copy: {}",
                old_cwd.display()
            );
            assert!(old_root.join("package").join("package.json").is_file());

            assert!(
                s.handle
                    .swap(store.as_ref(), &id2, &predictors())
                    .await
                    .unwrap()
            );
            let (status, r2) = post(s.addr, &[], "{}").await;
            assert_eq!(status, 200, "{r2}");
            assert_eq!(r2["state"], "v2");
            let new_cwd = PathBuf::from(r2["cwd"].as_str().unwrap());
            assert_ne!(new_cwd, old_cwd);
            assert!(!old_cwd.exists(), "old workdir must be removed after swap");
            assert!(
                !old_root.exists(),
                "old package tempdir must be removed after swap"
            );
        }

        #[cfg(all(unix, feature = "external"))]
        #[tokio::test]
        async fn swap_keeps_script_workdir_alive_for_inflight_request() {
            let py = r#"import json, os, sys, time
from pathlib import Path
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    rows = req["inputs"]
    if rows and rows[0].get("hold"):
        Path(rows[0]["hold"]).write_text(os.getcwd())
        rel = Path(rows[0]["release"])
        while not rel.exists():
            time.sleep(0.01)
    # Read `state/val.txt` at answer time: fails if the package tempdir was already deleted.
    val = Path("state/val.txt").read_text()
    if rows and rows[0].get("done"):
        Path(rows[0]["done"]).write_text(val)
    outs = [{"state": val} for _ in rows]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#;
            let store = new_store();
            let id1 = script_graph(&store, "std/source.http", py, "v1").await;
            let id2 = script_graph(&store, "std/source.http", py, "v2").await;
            let id3 = script_graph(&store, "std/source.http", py, "v3").await;
            let opts = ServeOptions {
                trust_unsafe_flavors: true,
                timeout: Duration::from_millis(400),
                ..ServeOptions::default()
            };
            let s = serve(&store, &id1, opts).await;

            // Case 1: in-flight request across a swap finishes 200 reading v1's `state/val.txt`.
            let sig = tempfile::tempdir().unwrap();
            let inflight = sig.path().join("inflight1");
            let release = sig.path().join("release1");
            let body = json!({
                "hold": inflight.to_str().unwrap(),
                "release": release.to_str().unwrap(),
            })
            .to_string();
            let addr = s.addr;
            let req1 = tokio::spawn(async move { post(addr, &[], &body).await });
            let deadline = Instant::now() + Duration::from_secs(5);
            while !inflight.exists() {
                assert!(
                    Instant::now() < deadline,
                    "in-flight request never reached script"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                s.handle
                    .swap(store.as_ref(), &id2, &predictors())
                    .await
                    .unwrap()
            );
            assert_eq!(post(s.addr, &[], "{}").await, (200, json!({"state": "v2"})));
            std::fs::write(&release, "go").unwrap();
            assert_eq!(req1.await.unwrap(), (200, json!({"state": "v1"})));

            // Case 2: timed-out (504) request drops `LoadedState`, then a swap replaces the server
            // state — ONLY `Script`'s own dir guard keeps v2's `state/val.txt` alive until done.
            let inflight2 = sig.path().join("inflight2");
            let release2 = sig.path().join("release2");
            let done2 = sig.path().join("done2");
            let body2 = json!({
                "hold": inflight2.to_str().unwrap(),
                "release": release2.to_str().unwrap(),
                "done": done2.to_str().unwrap(),
            })
            .to_string();
            let (status, _) = post(s.addr, &[], &body2).await;
            assert_eq!(status, 504);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !inflight2.exists() {
                assert!(
                    Instant::now() < deadline,
                    "timed-out request never reached script"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let old_cwd = PathBuf::from(std::fs::read_to_string(&inflight2).unwrap());
            let old_root = old_cwd.parent().unwrap().parent().unwrap().to_path_buf();

            assert!(
                s.handle
                    .swap(store.as_ref(), &id3, &predictors())
                    .await
                    .unwrap()
            );
            assert_eq!(post(s.addr, &[], "{}").await, (200, json!({"state": "v3"})));
            assert!(
                old_cwd.exists(),
                "old workdir must stay alive after 504 + swap while script is still running"
            );

            std::fs::write(&release2, "go").unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while !done2.exists() {
                assert!(
                    Instant::now() < deadline,
                    "script failed to read state/val.txt after 504 + swap"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(std::fs::read_to_string(&done2).unwrap(), "v2");

            let deadline = Instant::now() + Duration::from_secs(5);
            while old_root.exists() {
                assert!(
                    Instant::now() < deadline,
                    "old package tempdir was not removed after timed-out script finished"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        const NUM_MOCK: &str = "num-mock";

        /// Numeric mock predictor: returns `{"prediction": x * 2.0, "probability": prob}` (default
        /// `prob = 0.5`), and honours `sleep_ms` / `fail` for timeout and 500 tests.
        struct NumericMock;

        impl Predictor for NumericMock {
            fn flavors(&self) -> &[&str] {
                &[NUM_MOCK]
            }
            fn executes_code(&self) -> bool {
                false
            }
            fn load<'a>(
                &'a self,
                _: &'a Artifact,
                _: &'a Path,
            ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
                Box::pin(async { Ok(Box::new(NumericLoaded) as Box<dyn LoadedPredictor>) })
            }
        }

        struct NumericLoaded;

        impl LoadedPredictor for NumericLoaded {
            fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
                Box::pin(async move {
                    let PredictInput::Json(row) = input else {
                        return Err(Error::Runtime("json only".into()));
                    };
                    if let Some(ms) = row.get("sleep_ms").and_then(Value::as_u64) {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    if row.get("fail").is_some() {
                        return Err(Error::Runtime("numeric mock failure".into()));
                    }
                    let x = row
                        .get("x")
                        .and_then(Value::as_f64)
                        .ok_or_else(|| Error::Runtime("non-numeric x".into()))?;
                    let prob = row.get("p").and_then(Value::as_f64).unwrap_or(0.5);
                    Ok(PredictInput::Json(json!({
                        "prediction": x * 2.0,
                        "probability": prob,
                    })))
                })
            }

            fn predict_batch(
                &self,
                inputs: Vec<PredictInput>,
            ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
                Box::pin(async move {
                    let mut out = Vec::with_capacity(inputs.len());
                    for i in inputs {
                        out.push(self.predict(i).await?);
                    }
                    Ok(out)
                })
            }
        }

        pub(super) fn numeric_predictors() -> PredictorRegistry {
            let mut r = predictors();
            r.register(Arc::new(NumericMock)).unwrap();
            r
        }

        pub(super) fn profile_bytes(
            window: usize,
            consecutive: usize,
            cols: &[(&str, f64, f64)],
        ) -> Vec<u8> {
            let columns: serde_json::Map<String, Value> = cols
                .iter()
                .map(|(n, lo, hi)| ((*n).into(), json!({"lo": lo, "hi": hi})))
                .collect();
            serde_json::to_vec(&json!({
                "schema_version": 1,
                "method": "quantile",
                "window": window,
                "consecutive": consecutive,
                "max_out": 0.05,
                "columns": columns,
            }))
            .unwrap()
        }

        /// Builds `source -> raw_watch -> m -> pred_watch -> out`.
        ///
        /// - `raw_watch` profiles `x` (0..=100) and `target` (0..=10) with `window: 10`; only `x`
        ///   is in `io_schema.input`, so `target` is excluded.
        /// - `m` reads `x` (or no declared input when `opaque = true`, making `io_schema.input`
        ///   empty so `raw_watch` keeps all profile columns).
        /// - `pred_watch` profiles `prediction` (0..=200), `probability` (0..=1, a `maybe` column),
        ///   and `x` (dropped by `m`, so excluded) with `window: 20`.
        pub(super) async fn monitored_graph(
            store: &Arc<dyn ArtifactStore>,
            source: &str,
            tag: &[u8],
            opaque: bool,
        ) -> ArtifactId {
            let mut f = Fixture::on(Arc::clone(store)).await;
            let raw = profile_bytes(10, 1, &[("x", 0.0, 100.0), ("target", 0.0, 10.0)]);
            let pred = profile_bytes(
                20,
                1,
                &[
                    ("prediction", 0.0, 200.0),
                    ("probability", 0.0, 1.0),
                    ("x", 0.0, 100.0),
                ],
            );
            let pm = || {
                Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR)
            };
            f.put(
                "step.raw_watch",
                pm(),
                &[(crate::PROFILE_FILE, raw.as_slice())],
            )
            .await;
            f.put(
                "step.pred_watch",
                pm(),
                &[(crate::PROFILE_FILE, pred.as_slice())],
            )
            .await;
            let mut model_m = Manifest::new(ArtifactKind::Model, "txt").with_flavor(NUM_MOCK);
            if !opaque {
                model_m = model_m.with_io_schema(json!({
                    "input": [{"name": "x", "type": "float64"}],
                    "output": [{"name": "y", "type": "float64"}],
                }));
            }
            f.put("step.m", model_m, &[("data", tag)]).await;
            let mut with = chain(&[
                ("raw_watch", "std/monitor.profile", None),
                ("m", "t/model", None),
                ("pred_watch", "std/monitor.profile", None),
            ]);
            with["nodes"]["http"]["use"] = json!(source);
            f.package(with).await.unwrap().id()
        }

        async fn serve_num(
            store: &Arc<dyn ArtifactStore>,
            id: &ArtifactId,
            opts: ServeOptions,
        ) -> Running {
            let srv = Server::load(store.as_ref(), id, &numeric_predictors(), opts)
                .await
                .unwrap();
            start(srv).await
        }

        #[tokio::test]
        async fn two_monitors_separate_windows_columns_swap_and_errors_do_not_count() {
            let store = new_store();
            // Opaque model (`io_schema.input == []`): `raw_watch` monitors all its columns,
            // including `target`.
            let opaque_id = monitored_graph(&store, "std/source.http", b"O", true).await;
            let s_opaque = serve_num(&store, &opaque_id, ServeOptions::default()).await;
            let (status, mon) = get(s_opaque.addr, "/monitor").await;
            assert_eq!(status, 200, "{mon}");
            let raw_cols: Vec<_> = mon["nodes"]["raw_watch"]["columns"]
                .as_object()
                .unwrap()
                .keys()
                .collect();
            assert_eq!(raw_cols, ["target", "x"]);
            // 500 (`fail`) after `raw_watch` must not count on either node (no short timeout).
            assert_eq!(
                post(s_opaque.addr, &[], r#"{"x": 10.0, "fail": true}"#)
                    .await
                    .0,
                500
            );
            let (_, mon_err) = get(s_opaque.addr, "/monitor").await;
            assert_eq!(mon_err["nodes"]["raw_watch"]["rows"], 0);
            assert_eq!(mon_err["nodes"]["pred_watch"]["rows"], 0);
            stop(s_opaque).await;

            // Typed model (`io_schema.input == [x]`): `raw_watch` keeps only `x`, `pred_watch`
            // keeps `prediction` and `probability` (maybe), dropping `x`.
            let a = monitored_graph(&store, "std/source.http", b"A", false).await;
            let b = monitored_graph(&store, "std/source.http", b"B", false).await;
            let s = serve_num(&store, &a, ServeOptions::default()).await;

            // 12 rows out of range: `raw_watch` (window 10) closes 1 window + 2 open; `pred_watch`
            // (window 20) has 12 open and no closed window yet.
            let body = serde_json::to_string(&vec![json!({"x": 150.0}); 12]).unwrap();
            assert_eq!(post(s.addr, &[], &body).await.0, 200);
            let (status, mon) = get(s.addr, "/monitor").await;
            assert_eq!(status, 200);
            assert_eq!(mon["package"], json!(a));
            assert_eq!(
                mon["nodes"]["raw_watch"],
                json!({
                    "window": 10,
                    "rows": 2,
                    "columns": {
                        "x": {"out": 1.0, "missing": 0.0, "consecutive": 1, "drifting": true}
                    }
                })
            );
            assert_eq!(
                mon["nodes"]["pred_watch"],
                json!({
                    "window": 20,
                    "rows": 12,
                    "columns": {
                        "prediction": {"out": null, "missing": null, "consecutive": 0, "drifting": false},
                        "probability": {"out": null, "missing": null, "consecutive": 0, "drifting": false},
                    }
                })
            );

            // 400 (refused by `m` AFTER `raw_watch`), 500 (`m` fails AFTER `raw_watch`), and 504
            // (`m` times out AFTER `raw_watch`) must NOT count on either node.
            assert_eq!(post(s.addr, &[], "{").await.0, 400);
            assert_eq!(post(s.addr, &[], r#"{"z": 1}"#).await.0, 400);
            assert_eq!(post(s.addr, &[], r#"{"x": "bad"}"#).await.0, 500);
            // Trigger 504 (`sleep_ms`) on the opaque-input graph where extra keys reach `m` after
            // `raw_watch`.
            let s_timeout = serve_num(
                &store,
                &opaque_id,
                ServeOptions {
                    timeout: Duration::from_millis(150),
                    ..ServeOptions::default()
                },
            )
            .await;
            assert_eq!(
                post(s_timeout.addr, &[], r#"{"x": 10.0, "sleep_ms": 400}"#)
                    .await
                    .0,
                504
            );
            // Wait until the timed-out model call finishes so we verify it still never counted.
            tokio::time::sleep(Duration::from_millis(350)).await;
            let (_, mon_t) = get(s_timeout.addr, "/monitor").await;
            assert_eq!(mon_t["nodes"]["raw_watch"]["rows"], 0);
            assert_eq!(mon_t["nodes"]["pred_watch"]["rows"], 0);
            stop(s_timeout).await;

            // Back on `s`: counters unchanged after 400 and 500.
            let (_, mon2) = get(s.addr, "/monitor").await;
            assert_eq!(mon2["nodes"]["raw_watch"]["rows"], 2);
            assert_eq!(mon2["nodes"]["pred_watch"]["rows"], 12);

            // 8 more in-range rows close `pred_watch`'s 20-row window (12/20 = 0.6 out -> drift).
            let body = serde_json::to_string(&vec![json!({"x": 50.0}); 8]).unwrap();
            assert_eq!(post(s.addr, &[], &body).await.0, 200);
            let (_, mon3) = get(s.addr, "/monitor").await;
            assert_eq!(mon3["nodes"]["raw_watch"]["rows"], 0);
            assert_eq!(mon3["nodes"]["pred_watch"]["rows"], 0);
            assert_eq!(
                mon3["nodes"]["pred_watch"]["columns"]["prediction"]["out"],
                0.6
            );
            assert_eq!(
                mon3["nodes"]["pred_watch"]["columns"]["prediction"]["drifting"],
                true
            );
            assert_eq!(
                mon3["nodes"]["pred_watch"]["columns"]["probability"]["out"],
                0.0
            );
            assert_eq!(
                mon3["nodes"]["pred_watch"]["columns"]["probability"]["drifting"],
                false
            );

            // Invalid profile on swap keeps `a` in service and its counters intact; error names node.
            let tmp = tempfile::tempdir().unwrap();
            let dir = store.fetch(&b, &tmp.path().join("bad")).await.unwrap();
            // Find whichever `nodes/NNN` holds `raw_watch`'s profile (window == 10).
            for entry in std::fs::read_dir(dir.join("nodes")).unwrap() {
                let p = entry.unwrap().path().join(crate::PROFILE_FILE);
                if p.is_file()
                    && std::fs::read_to_string(&p)
                        .unwrap()
                        .contains("\"window\":10")
                {
                    std::fs::write(&p, b"{}").unwrap();
                }
            }
            let b_manifest = store.get(&b).await.unwrap().unwrap().manifest().clone();
            let bad_id = put(&store, b_manifest, PayloadSource::Dir(&dir)).await.id();
            let err = s
                .handle
                .swap(store.as_ref(), &bad_id, &numeric_predictors())
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("node `raw_watch`:"), "{err}");
            assert_eq!(health(s.addr).await["package"], json!(a));
            let (_, mon_after_bad) = get(s.addr, "/monitor").await;
            assert_eq!(mon_after_bad["package"], json!(a));
            assert_eq!(
                mon_after_bad["nodes"]["pred_watch"]["columns"]["prediction"]["drifting"],
                true
            );

            // Valid swap to `b` resets all monitor windows and counters.
            assert!(
                s.handle
                    .swap(store.as_ref(), &b, &numeric_predictors())
                    .await
                    .unwrap()
            );
            let (_, mon_b) = get(s.addr, "/monitor").await;
            assert_eq!(mon_b["package"], json!(b));
            assert_eq!(mon_b["nodes"]["raw_watch"]["rows"], 0);
            assert_eq!(
                mon_b["nodes"]["raw_watch"]["columns"]["x"]["drifting"],
                false
            );
            assert_eq!(mon_b["nodes"]["pred_watch"]["rows"], 0);
            assert_eq!(
                mon_b["nodes"]["pred_watch"]["columns"]["prediction"]["drifting"],
                false
            );
            stop(s).await;
        }

        #[tokio::test]
        async fn concurrent_graph_requests_lose_no_monitored_rows() {
            let store = new_store();
            let mut f = Fixture::on(Arc::clone(&store)).await;
            let raw = profile_bytes(100, 1, &[("x", 0.0, 100.0)]);
            let pm =
                Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
            f.put("step.w", pm, &[(crate::PROFILE_FILE, raw.as_slice())])
                .await;
            let id = f
                .package(chain(&[("w", "std/monitor.profile", None)]))
                .await
                .unwrap()
                .id();
            let s = serve(&store, &id, ServeOptions::default()).await;
            let tasks: Vec<_> = (0..20)
                .map(|_| {
                    let addr = s.addr;
                    tokio::spawn(async move {
                        let body = r#"[{"x": 1}, {"x": 2}, {"x": 3}]"#;
                        assert_eq!(post(addr, &[], body).await.0, 200);
                    })
                })
                .collect();
            for t in tasks {
                t.await.unwrap();
            }
            let (_, mon) = get(s.addr, "/monitor").await;
            assert_eq!(mon["nodes"]["w"]["rows"], 60);
            stop(s).await;
        }

        #[tokio::test]
        async fn graph_monitor_logs_node_escaped_without_values_and_warns_when_empty() {
            global_sink();
            let logs = Logs::default();
            let w = logs.clone();
            let sub = tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .with_ansi(false)
                .without_time()
                .with_max_level(tracing::Level::WARN)
                .finish();
            let _guard = tracing::subscriber::set_default(sub);

            let store = new_store();
            // 1. Drift detected & recovered with escaped column name and no values in log.
            let mut f = Fixture::on(Arc::clone(&store)).await;
            let prof = profile_bytes(10, 1, &[("x\nfake", 0.0, 100.0)]);
            let pm =
                Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
            f.put(
                "step.watch_in",
                pm,
                &[(crate::PROFILE_FILE, prof.as_slice())],
            )
            .await;
            let id = f
                .package(chain(&[("watch_in", "std/monitor.profile", None)]))
                .await
                .unwrap()
                .id();
            let s = serve(&store, &id, ServeOptions::default()).await;
            for val in [-987_654.0, 43.21] {
                let body = serde_json::to_string(&vec![json!({"x\nfake": val}); 10]).unwrap();
                assert_eq!(post(s.addr, &[], &body).await.0, 200);
            }
            let text = String::from_utf8(std::mem::take(&mut *logs.0.lock().unwrap())).unwrap();
            for (msg, out, consecutive) in [
                ("input drift detected", "out=1.0", "consecutive=1"),
                ("input drift recovered", "out=0.0", "consecutive=0"),
            ] {
                let line = text
                    .lines()
                    .find(|l| l.contains(msg))
                    .unwrap_or_else(|| panic!("no `{msg}` in:\n{text}"));
                let package = format!("package={id}");
                for want in [
                    "WARN",
                    &package,
                    r#"node="watch_in""#,
                    r#"column="x\nfake""#,
                    out,
                    consecutive,
                ] {
                    assert!(line.contains(want), "missing {want}: {line}");
                }
            }
            assert!(
                !text.contains("987654") && !text.contains("43.21"),
                "request value leaked in log:\n{text}"
            );
            stop(s).await;

            // 2. No profile column reaches the monitor node -> WARN with node name, still loads.
            let mut f = Fixture::on(Arc::clone(&store)).await;
            let model_m = Manifest::new(ArtifactKind::Model, "txt")
                .with_flavor(NUM_MOCK)
                .with_io_schema(json!({"input": [{"name": "x", "type": "float64"}]}));
            f.put("step.m", model_m, &[("data", b"A")]).await;
            let empty_prof = profile_bytes(10, 1, &[("unrelated", 0.0, 100.0)]);
            let pm =
                Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
            f.put(
                "step.empty_watch",
                pm,
                &[(crate::PROFILE_FILE, empty_prof.as_slice())],
            )
            .await;
            let id_empty = f
                .package(chain(&[
                    ("m", "t/model", None),
                    ("empty_watch", "std/monitor.profile", None),
                ]))
                .await
                .unwrap()
                .id();
            let s_empty = serve_num(&store, &id_empty, ServeOptions::default()).await;
            let text = String::from_utf8(std::mem::take(&mut *logs.0.lock().unwrap())).unwrap();
            let warn = text
                .lines()
                .find(|l| l.contains("nothing to monitor"))
                .unwrap_or_else(|| panic!("no empty-monitor warning in:\n{text}"));
            assert!(warn.contains(r#"node="empty_watch""#), "{warn}");
            assert_eq!(post(s_empty.addr, &[], r#"{"x": 1.0}"#).await.0, 200);
            let (_, mon) = get(s_empty.addr, "/monitor").await;
            assert_eq!(
                mon["nodes"]["empty_watch"],
                json!({"window": 10, "rows": 1, "columns": {}})
            );
            stop(s_empty).await;
        }

        #[cfg(all(unix, feature = "external"))]
        #[tokio::test]
        async fn script_null_rows_are_not_counted_and_undeclared_outputs_monitor_all() {
            let py = r#"import json, sys
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    outs = [None if r.get("wait") else {"z": r.get("z")} for r in req["inputs"]]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#;
            let store = new_store();
            let mut f = Fixture::on(Arc::clone(&store)).await;
            let step = json!({
                "v": 1,
                "config": {
                    "inputs": {"data": "dataset"},
                    "outputs": {"data": "dataset"},
                    "command": ["python3", "./s.py"],
                    "files": ["s.py"],
                },
                "input_columns": {"data": []},
                "output_columns": null,
            })
            .to_string();
            let sm = Manifest::new(ArtifactKind::Transform, "dir").with_flavor("mallops-rows");
            f.put(
                "step.s",
                sm,
                &[
                    ("step.json", step.as_bytes()),
                    ("files/s.py", py.as_bytes()),
                ],
            )
            .await;
            let prof = profile_bytes(10, 1, &[("z", 0.0, 100.0)]);
            let pm =
                Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
            f.put("step.watch", pm, &[(crate::PROFILE_FILE, prof.as_slice())])
                .await;
            let id = f
                .package(chain(&[
                    ("s", "std/external", None),
                    ("watch", "std/monitor.profile", None),
                ]))
                .await
                .unwrap()
                .id();
            let s = serve(&store, &id, trust(true, false)).await;

            // `s` has `output_columns: null` -> `watch` monitors all profile columns (`z`).
            let body = r#"[{"wait": true}, {"z": 500.0}, {"wait": true}]"#;
            assert_eq!(
                post(s.addr, &[], body).await,
                (200, json!([null, {"z": 500.0}, null]))
            );
            let (_, mon) = get(s.addr, "/monitor").await;
            assert_eq!(mon["nodes"]["watch"]["rows"], 1);
            assert!(mon["nodes"]["watch"]["columns"].get("z").is_some());

            // All-null batch adds 0 rows.
            assert_eq!(
                post(s.addr, &[], r#"[{"wait": true}, {"wait": true}]"#).await,
                (200, json!([null, null]))
            );
            let (_, mon) = get(s.addr, "/monitor").await;
            assert_eq!(mon["nodes"]["watch"]["rows"], 1);
            stop(s).await;
        }
    }

    #[cfg(feature = "serve-grpc")]
    mod grpc {
        use tonic::Code;
        use tonic::transport::Channel;
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_check_response::ServingStatus;
        use tonic_health::pb::health_client::HealthClient;

        use super::*;
        use crate::serve::grpc::pb::PredictRequest;
        use crate::serve::grpc::pb::predictor_client::PredictorClient;

        async fn start_grpc(server: Server) -> Running {
            global_sink();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = server.handle();
            let (stop, rx) = oneshot::channel();
            let task = tokio::spawn(server.run_grpc(listener, async {
                let _ = rx.await;
            }));
            Running {
                addr,
                handle,
                stop,
                task,
            }
        }

        async fn channel(addr: SocketAddr) -> Channel {
            Channel::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect()
                .await
                .unwrap()
        }

        /// `Predict` with `body` and an optional bearer token: the response JSON, or the error.
        async fn predict(
            addr: SocketAddr,
            token: Option<&str>,
            body: &str,
        ) -> Result<Value, (Code, String)> {
            let mut req = tonic::Request::new(PredictRequest {
                json: body.as_bytes().to_vec(),
            });
            if let Some(t) = token {
                let v = format!("Bearer {t}").parse().unwrap();
                req.metadata_mut().insert("authorization", v);
            }
            PredictorClient::new(channel(addr).await)
                .predict(req)
                .await
                .map(|r| serde_json::from_slice(&r.into_inner().json).unwrap())
                .map_err(|s| (s.code(), s.message().to_owned()))
        }

        async fn health(addr: SocketAddr, service: &str) -> ServingStatus {
            let req = HealthCheckRequest {
                service: service.into(),
            };
            let resp = HealthClient::new(channel(addr).await)
                .check(req)
                .await
                .unwrap();
            resp.into_inner().status()
        }

        const SERVICES: [&str; 2] = ["", "mallops.v1.Predictor"];

        #[tokio::test]
        async fn serve_grpc_graph_answers_as_http() {
            let store = new_store();
            let id = graph::needs_x(&store, "std/source.http").await;
            let http = serve(&store, &id, ServeOptions::default()).await;
            let id = graph::needs_x(&store, "std/source.grpc").await;
            let server =
                Server::load(store.as_ref(), &id, &predictors(), ServeOptions::default()).await;
            let grpc = start_grpc(server.unwrap()).await;
            for body in [r#"{"x": 1}"#, r#"[{"x": 2}, {"x": 3}]"#, "[]"] {
                let (status, want) = post(http.addr, &[], body).await;
                assert_eq!(status, 200);
                assert_eq!(predict(grpc.addr, None, body).await.unwrap(), want);
            }
            let (status, want) = post(http.addr, &[], r#"{"z": 1}"#).await;
            assert_eq!(status, 400);
            let (code, text) = predict(grpc.addr, None, r#"{"z": 1}"#).await.unwrap_err();
            assert_eq!(
                (code, json!(text)),
                (Code::InvalidArgument, want["error"].clone())
            );
        }

        #[tokio::test]
        async fn serve_grpc_metrics_outside_limits_and_in_flight() {
            global_sink();
            let store = new_store();
            let id = mock_package(&store, MOCK, "A").await;
            let opts = ServeOptions {
                timeout: Duration::from_millis(300),
                max_concurrency: 1,
                ..ServeOptions::default()
            };
            let srv = Server::load(store.as_ref(), &id, &predictors(), opts)
                .await
                .unwrap();
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let m = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (addr, maddr) = (l.local_addr().unwrap(), m.local_addr().unwrap());
            let (stop, rx) = oneshot::channel();
            let task = tokio::spawn(srv.run_grpc_with_metrics(l, m, async {
                let _ = rx.await;
            }));
            let slow =
                tokio::spawn(async move { predict(addr, None, r#"{"sleep_ms": 900}"#).await });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let (status, _, t) = call(maddr, "GET", "/metrics", &[], "").await;
            assert_eq!(status, 200);
            assert_eq!(sample(&t, "mallops_serve_requests_in_flight"), 1.0);
            assert_eq!(slow.await.unwrap().unwrap_err().0, Code::DeadlineExceeded);
            let (status, _, t) = call(maddr, "GET", "/metrics", &[], "").await;
            assert_eq!(status, 200);
            assert_eq!(sample(&t, "mallops_serve_requests_in_flight"), 0.0);
            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn serve_grpc_metrics_port() {
            global_sink();
            let store = new_store();
            let id = mock_package(&store, MOCK, "A").await;
            let opts = ServeOptions {
                auth_token: Some(Secret::new("s3cret")),
                ..ServeOptions::default()
            };
            let srv = Server::load(store.as_ref(), &id, &predictors(), opts)
                .await
                .unwrap();
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let m = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (addr, maddr) = (l.local_addr().unwrap(), m.local_addr().unwrap());
            let (stop, rx) = oneshot::channel();
            let task = tokio::spawn(srv.run_grpc_with_metrics(l, m, async {
                let _ = rx.await;
            }));
            let ok = [("Authorization", "Bearer s3cret")];

            assert_eq!(
                predict(addr, Some("s3cret"), r#"{"id": 1}"#).await.unwrap()["id"],
                1
            );
            assert_eq!(
                predict(addr, Some("s3cret"), "{").await.unwrap_err().0,
                Code::InvalidArgument
            );
            assert_eq!(
                predict(addr, None, "{}").await.unwrap_err().0,
                Code::Unauthenticated
            );

            // only /metrics and /monitor, with the same token
            assert_eq!(call(maddr, "GET", "/monitor", &[], "").await.0, 401);
            let (st, _, mon) = call(maddr, "GET", "/monitor", &ok, "").await;
            assert_eq!(st, 200);
            assert_eq!(
                serde_json::from_str::<Value>(&mon).unwrap(),
                json!({"package": id, "nodes": {}})
            );
            assert_eq!(call(maddr, "GET", "/metrics", &[], "").await.0, 401);
            assert_eq!(call(maddr, "GET", "/health", &ok, "").await.0, 404);
            let (status, _, t) = call(maddr, "GET", "/metrics", &ok, "").await;
            assert_eq!(status, 200);
            let req = |c: &str| {
                format!("mallops_serve_requests_total{{route=\"Predict\",status=\"{c}\"}}")
            };
            assert_eq!(sample(&t, &req("Ok")), 1.0);
            assert_eq!(sample(&t, &req("InvalidArgument")), 1.0);
            assert_eq!(sample(&t, &req("Unauthenticated")), 1.0);
            assert_eq!(
                sample(&t, "mallops_serve_request_duration_seconds_count"),
                3.0
            );
            assert!(t.contains(&format!("mallops_serve_package_info{{package=\"{id}\"")));

            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn serve_grpc_same_predictions_as_http() {
            let store = new_store();
            let id = mock_package(&store, MOCK, "A").await;
            let bodies = [
                r#"{"id": 1}"#,
                r#"[{"id": 2}, {"id": 3}]"#,
                "[]",
                r#"{"x": "é"}"#,
            ];
            for opts in [
                ServeOptions::default(),
                batching(4, Duration::from_millis(20)),
            ] {
                let http = serve(&store, &id, opts.clone()).await;
                let srv = Server::load(store.as_ref(), &id, &predictors(), opts)
                    .await
                    .unwrap();
                let g = start_grpc(srv).await;
                for body in bodies {
                    let (status, want) = post(http.addr, &[], body).await;
                    assert_eq!(status, 200, "{want}");
                    assert_eq!(predict(g.addr, None, body).await, Ok(want), "{body}");
                }
                for body in ["{", "1", r#"{"fail": true}"#] {
                    let (status, v) = post(http.addr, &[], body).await;
                    let (code, msg) = predict(g.addr, None, body).await.unwrap_err();
                    let want = if status == 400 {
                        Code::InvalidArgument
                    } else {
                        Code::Internal
                    };
                    assert_eq!((code, json!(msg)), (want, v["error"].clone()), "{body}");
                }
                g.stop.send(()).unwrap();
                g.task.await.unwrap().unwrap();
            }
        }

        #[tokio::test]
        async fn serve_grpc_batching_one_call_own_rows() {
            let store = new_store();
            let id = mock_package(&store, MOCK, "A").await;
            let (reg, calls) = counting();
            let srv = Server::load(
                store.as_ref(),
                &id,
                &reg,
                batching(4, Duration::from_secs(10)),
            )
            .await
            .unwrap();
            let s = start_grpc(srv).await;
            let bodies = [r#"{"id": 0}"#, r#"[{"id": 1}, {"id": 2}]"#, r#"{"id": 3}"#];
            let tasks: Vec<_> = bodies
                .iter()
                .map(|b| {
                    let (addr, b) = (s.addr, (*b).to_owned());
                    tokio::spawn(async move { predict(addr, None, &b).await })
                })
                .collect();
            let mut got = Vec::new();
            for t in tasks {
                got.push(t.await.unwrap().unwrap());
            }
            let row = |i: u64| json!({"answer": "A", "id": i});
            assert_eq!(got, [row(0), json!([row(1), row(2)]), row(3)]);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn serve_grpc_unsafe_flavor_gate() {
            let store = new_store();
            let id = mock_package(&store, UNSAFE, "U").await;
            let s = start_grpc(Server::new(ServeOptions::default()).unwrap()).await;
            let err = s
                .handle
                .swap(store.as_ref(), &id, &predictors())
                .await
                .unwrap_err();
            assert!(err.to_string().contains("--trust-unsafe-flavors"), "{err}");
            assert_eq!(
                predict(s.addr, None, "{}").await,
                Err((Code::Unavailable, "package not loaded".into()))
            );
            assert_eq!(health(s.addr, "").await, ServingStatus::NotServing);

            let trusted = ServeOptions {
                trust_unsafe_flavors: true,
                ..ServeOptions::default()
            };
            let srv = Server::load(store.as_ref(), &id, &predictors(), trusted)
                .await
                .unwrap();
            let s = start_grpc(srv).await;
            assert_eq!(
                predict(s.addr, None, "{}").await,
                Ok(json!({"answer": "U"}))
            );
        }

        #[tokio::test]
        async fn serve_grpc_health_not_serving_until_loaded() {
            let store = new_store();
            let id = mock_package(&store, "mock-gated", "G").await;
            let gate = Arc::new(tokio::sync::Notify::new());
            let mut reg = PredictorRegistry::new();
            reg.register(Arc::new(Gated(Arc::clone(&gate)))).unwrap();
            let s = start_grpc(Server::new(ServeOptions::default()).unwrap()).await;

            let handle = s.handle.clone();
            let st = Arc::clone(&store);
            let load = tokio::spawn(async move { handle.swap(st.as_ref(), &id, &reg).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!load.is_finished());
            let own = crate::pid_service(std::process::id());
            let services = [SERVICES[0], SERVICES[1], &own];
            let other = HealthCheckRequest {
                service: crate::pid_service(0),
            };
            let status = HealthClient::new(channel(s.addr).await)
                .check(other)
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::NotFound);
            for svc in services {
                assert_eq!(
                    health(s.addr, svc).await,
                    ServingStatus::NotServing,
                    "{svc:?}"
                );
            }
            assert_eq!(
                predict(s.addr, None, "{}").await,
                Err((Code::Unavailable, "package not loaded".into()))
            );

            gate.notify_one();
            assert!(load.await.unwrap().unwrap());
            for svc in services {
                // set by a task woken by the swap: allow it a moment
                let mut tries = 0;
                while health(s.addr, svc).await != ServingStatus::Serving {
                    tries += 1;
                    assert!(tries < 100, "{svc:?} never SERVING");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            assert_eq!(
                predict(s.addr, None, "{}").await,
                Ok(json!({"answer": "G"}))
            );
        }

        #[tokio::test]
        async fn serve_grpc_shutdown_ends_health_watch() {
            let s = start_grpc(Server::new(ServeOptions::default()).unwrap()).await;
            let req = HealthCheckRequest {
                service: crate::pid_service(std::process::id()),
            };
            let mut watch = HealthClient::new(channel(s.addr).await)
                .watch(req)
                .await
                .unwrap()
                .into_inner();
            assert!(watch.message().await.unwrap().is_some());

            s.stop.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), s.task)
                .await
                .expect("an open Watch stream held the shutdown")
                .unwrap()
                .unwrap();
            assert!(watch.message().await.unwrap().is_none());
        }

        // current_thread runtime: the thread-local subscriber also sees the server's tasks.
        #[tokio::test]
        async fn serve_grpc_hardening() {
            global_sink();
            let logs = Logs::default();
            let w = logs.clone();
            let sub = tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish();
            let _guard = tracing::subscriber::set_default(sub);

            let store = new_store();
            let id = mock_package(&store, MOCK, "A").await;
            let opts = ServeOptions {
                max_body_bytes: 256,
                timeout: Duration::from_millis(300),
                max_concurrency: 1,
                auth_token: Some(Secret::new("s3cret")),
                ..ServeOptions::default()
            };
            let srv = Server::load(store.as_ref(), &id, &predictors(), opts)
                .await
                .unwrap();
            let s = start_grpc(srv).await;
            let ok = Some("s3cret");

            // health needs no token
            for svc in SERVICES {
                assert_eq!(health(s.addr, svc).await, ServingStatus::Serving, "{svc:?}");
            }
            // auth
            for token in [None, Some("wrong"), Some("")] {
                let (code, _) = predict(s.addr, token, "{}").await.unwrap_err();
                assert_eq!(code, Code::Unauthenticated, "{token:?}");
            }
            assert_eq!(predict(s.addr, ok, "{}").await, Ok(json!({"answer": "A"})));
            let mut req = tonic::Request::new(PredictRequest {
                json: b"{}".to_vec(),
            });
            let auth = "bearer s3cret".parse().unwrap();
            req.metadata_mut().insert("authorization", auth);
            assert!(
                PredictorClient::new(channel(s.addr).await)
                    .predict(req)
                    .await
                    .is_ok()
            );
            // message limit (tonic's own check)
            let big = json!({ "pad": "x".repeat(1000) }).to_string();
            assert_eq!(
                predict(s.addr, ok, &big).await.unwrap_err().0,
                Code::OutOfRange
            );
            // timeout; the computation goes on and keeps the only permit
            let (code, _) = predict(s.addr, ok, r#"{"sleep_ms": 1000}"#)
                .await
                .unwrap_err();
            assert_eq!(code, Code::DeadlineExceeded);
            let (code, _) = predict(s.addr, ok, "{}").await.unwrap_err();
            assert_eq!(code, Code::Unavailable);
            // ... until it ends
            let t0 = Instant::now();
            let freed = loop {
                let r = predict(s.addr, ok, "{}").await;
                if r.is_ok() || t0.elapsed() > Duration::from_secs(5) {
                    break r;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            assert_eq!(freed, Ok(json!({"answer": "A"})));
            // concurrency: one slow request holds the only permit
            let addr = s.addr;
            let slow = tokio::spawn(async move { predict(addr, ok, r#"{"sleep_ms": 200}"#).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let (code, _) = predict(s.addr, ok, "{}").await.unwrap_err();
            assert_eq!(code, Code::Unavailable);
            assert!(slow.await.unwrap().is_ok());

            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
            let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            for want in [
                "path=\"/mallops.v1.Predictor/Predict\"",
                "code=Unauthenticated",
                "code=DeadlineExceeded",
                "code=Unavailable",
                "latency_ms=",
            ] {
                assert!(text.contains(want), "missing {want} in logs:\n{text}");
            }
        }

        /// gRPC with batching: a `DEADLINE_EXCEEDED` keeps the permit until the batch ends, and
        /// shutdown waits for it.
        #[tokio::test]
        async fn serve_grpc_batching_timeout_keeps_permit() {
            let store = new_store();
            let id = mock_package(&store, MOCK, "A").await;
            let opts = ServeOptions {
                timeout: Duration::from_millis(300),
                max_concurrency: 1,
                ..batching(2, Duration::from_millis(5))
            };
            let srv = Server::load(store.as_ref(), &id, &predictors(), opts)
                .await
                .unwrap();
            let s = start_grpc(srv).await;
            let t0 = Instant::now();
            let slow = predict(s.addr, None, r#"{"sleep_ms": 1000}"#).await;
            assert_eq!(slow.unwrap_err().0, Code::DeadlineExceeded);
            let next = predict(s.addr, None, "{}").await;
            assert_eq!(next.unwrap_err().0, Code::Unavailable);
            s.stop.send(()).unwrap();
            s.task.await.unwrap().unwrap();
            assert!(
                t0.elapsed() >= Duration::from_millis(1000),
                "{:?}",
                t0.elapsed()
            );
        }

        #[cfg(all(unix, feature = "external"))]
        #[tokio::test]
        async fn serve_grpc_script_null_errors_and_not_ready_metric() {
            let py = r#"import json, sys, time
from pathlib import Path
print(json.dumps({"v": 1, "type": "ready"}), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    rows = req["inputs"]
    if any(r.get("sleep") for r in rows):
        rel = Path(rows[0]["sleep"])
        while not rel.exists():
            time.sleep(0.01)
        print(json.dumps({"id": req["id"], "ok": True, "outputs": [None for _ in rows]}), flush=True)
        continue
    if any(r.get("err") for r in rows):
        print(json.dumps({"id": req["id"], "ok": False, "error": "GRPC_ERR_42"}), flush=True)
        continue
    rej = next((i for i, r in enumerate(rows) if r.get("bad")), None)
    if rej is not None:
        print(json.dumps({"id": req["id"], "ok": False, "reject": {"index": rej, "message": "GRPC_REJ_99"}}), flush=True)
        continue
    outs = [None if r.get("wait") else {"ok": r.get("x")} for r in rows]
    print(json.dumps({"id": req["id"], "ok": True, "outputs": outs}), flush=True)
"#;
            let store = new_store();
            let id = graph::script_graph(&store, "std/source.grpc", py, "ok").await;
            let opts = ServeOptions {
                trust_unsafe_flavors: true,
                timeout: Duration::from_millis(600),
                ..ServeOptions::default()
            };
            let srv = Server::load(store.as_ref(), &id, &predictors(), opts)
                .await
                .unwrap();
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let m = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (addr, maddr) = (l.local_addr().unwrap(), m.local_addr().unwrap());
            let (stop, rx) = oneshot::channel();
            let task = tokio::spawn(srv.run_grpc_with_metrics(l, m, async {
                let _ = rx.await;
            }));

            // Single object -> `null`; asymmetric array -> `[null, {"ok": 7}, {"ok": 8}]`.
            assert_eq!(
                predict(addr, None, r#"{"wait": true}"#).await,
                Ok(Value::Null)
            );
            assert_eq!(
                predict(addr, None, r#"[{"wait": true}, {"x": 7}, {"x": 8}]"#).await,
                Ok(json!([null, {"ok": 7}, {"ok": 8}]))
            );
            let (_, _, text) = call(maddr, "GET", "/metrics", &[], "").await;
            assert_eq!(
                sample(&text, r#"mallops_serve_not_ready_total{node="s"}"#),
                2.0
            );

            // Timed-out request (DeadlineExceeded) that returns `null` must NOT increment metric.
            let sig = tempfile::tempdir().unwrap();
            let release = sig.path().join("release");
            let slow_body = json!({"sleep": release.to_str().unwrap()}).to_string();
            let (code, _) = predict(addr, None, &slow_body).await.unwrap_err();
            assert_eq!(code, Code::DeadlineExceeded);
            std::fs::write(&release, "go").unwrap();
            // Follow-up fast call queues behind the released call, proving it finished.
            assert_eq!(
                predict(addr, None, r#"{"x": 1}"#).await,
                Ok(json!({"ok": 1}))
            );
            let (_, _, text) = call(maddr, "GET", "/metrics", &[], "").await;
            assert_eq!(
                sample(&text, r#"mallops_serve_not_ready_total{node="s"}"#),
                2.0
            );

            // Script `error` and `reject`.
            assert_eq!(
                predict(addr, None, r#"{"err": true}"#).await,
                Err((Code::Internal, "s: GRPC_ERR_42".into()))
            );
            assert_eq!(
                predict(addr, None, r#"[{"x": 1}, {"bad": true}]"#).await,
                Err((
                    Code::InvalidArgument,
                    "row 1 refused by `s`: GRPC_REJ_99".into()
                ))
            );

            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn serve_grpc_graph_monitor_on_metrics_port() {
            global_sink();
            let store = new_store();
            let id = graph::monitored_graph(&store, "std/source.grpc", b"G", false).await;
            let srv = Server::load(
                store.as_ref(),
                &id,
                &graph::numeric_predictors(),
                ServeOptions::default(),
            )
            .await
            .unwrap();
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let m = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (addr, maddr) = (l.local_addr().unwrap(), m.local_addr().unwrap());
            let (stop, rx) = oneshot::channel();
            let task = tokio::spawn(srv.run_grpc_with_metrics(l, m, async {
                let _ = rx.await;
            }));

            let body = serde_json::to_string(&vec![json!({"x": 150.0}); 10]).unwrap();
            assert!(predict(addr, None, &body).await.is_ok());
            // Refused request (400 / InvalidArgument) must not count.
            assert_eq!(
                predict(addr, None, r#"{"z": 1}"#).await.unwrap_err().0,
                Code::InvalidArgument
            );

            let (status, mon) = get(maddr, "/monitor").await;
            assert_eq!(status, 200, "{mon}");
            assert_eq!(mon["package"], json!(id));
            assert_eq!(
                mon["nodes"]["raw_watch"],
                json!({
                    "window": 10,
                    "rows": 0,
                    "columns": {
                        "x": {"out": 1.0, "missing": 0.0, "consecutive": 1, "drifting": true}
                    }
                })
            );
            assert_eq!(mon["nodes"]["pred_watch"]["window"], 20);
            assert_eq!(mon["nodes"]["pred_watch"]["rows"], 10);

            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
        }
    }
}
