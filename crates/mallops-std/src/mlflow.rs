//! MLflow tracking sink (`lineage-mlflow`, #111): a pipeline run becomes an MLflow run, every
//! node a nested run with the node's `with:` as params and the `metrics.json` of its `metrics`
//! artifacts as metrics (MLflow REST 2.0).
//!
//! Best effort: `record` never waits for the network except on `RunFinished`, which drains the
//! queue within `2 × timeout_secs`. Delivery failures are logged, never returned. If the drain
//! expires the parent run stays `RUNNING` in MLflow.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, UNIX_EPOCH};

use mallops_core::{
    ArtifactId, ArtifactKind, ArtifactStore, BoxFuture, Error, LineageEvent, LineageSink, RunId,
    Secret, Status, Timestamp,
};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Url, redirect};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

const QUEUE: usize = 1024;
/// `metrics.json` larger than this is not read.
const MAX_METRICS_BYTES: u64 = 1 << 20;
const MAX_PARAM_VALUE: usize = 500;
const MAX_TAG_VALUE: usize = 5000;
const MAX_KEY: usize = 250;
const MAX_PARAMS_PER_BATCH: usize = 100;
const MAX_METRICS_PER_BATCH: usize = 1000;

enum Msg {
    Event(Box<LineageEvent>),
    Flush(oneshot::Sender<()>),
}

#[derive(Clone)]
struct Target {
    client: Client,
    /// Tracking URI with a trailing `/`, so `join` keeps a path prefix.
    base: Url,
    auth: Option<HeaderValue>,
}

/// Lineage sink logging runs, params and metrics to an MLflow tracking server.
///
/// One tokio runtime per sink: the worker is spawned on the runtime of the first `record`.
pub struct MlflowSink {
    /// Taken by the first `record`, which spawns it.
    worker: Mutex<Option<Worker>>,
    timeout: Duration,
    tx: OnceLock<mpsc::Sender<Msg>>,
}

impl fmt::Debug for MlflowSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MlflowSink").finish_non_exhaustive()
    }
}

impl MlflowSink {
    /// Validates the sink options without touching the network or any credential.
    ///
    /// `tracking_uri` is the base of the server (`http(s)`, no userinfo, query or fragment, a
    /// path prefix is kept); `has_token` is whether a token will be sent, which needs `https` or
    /// a loopback host. Returns the base URL with a trailing `/`. Messages never repeat the URL.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] on any invalid option.
    pub fn check_config(
        tracking_uri: &str,
        experiment: &str,
        timeout_secs: u64,
        has_token: bool,
    ) -> Result<Url, Error> {
        let bad = |m: &str| Error::Config(m.to_owned());
        if tracking_uri.contains("${secret:") || experiment.contains("${secret:") {
            return Err(bad(
                "`tracking_uri` and `experiment` cannot reference a secret",
            ));
        }
        if experiment.trim().is_empty() {
            return Err(bad("`experiment` must not be empty"));
        }
        if timeout_secs == 0 {
            return Err(bad("`timeout_secs` must be greater than 0"));
        }
        let mut url =
            crate::check_http_url(tracking_uri, "tracking_uri", has_token, "token_secret")?;
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(url)
    }

    /// Builds a sink for the pipeline `pipeline` logging into `experiment`.
    ///
    /// `params` maps a node id to its `with:` (sent as MLflow params; the CLI passes it as written in
    /// the YAML, so `${env:…}` and `${secret:…}` stay literal); `store` is read for the `metrics` artifacts; `token` is sent as
    /// `Authorization: Bearer`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] on invalid options (see [`check_config`](Self::check_config)) or when
    /// the HTTP client cannot be built.
    pub fn new(
        tracking_uri: &str,
        experiment: &str,
        pipeline: &str,
        params: impl IntoIterator<Item = (String, Value)>,
        store: Arc<dyn ArtifactStore>,
        token: Option<&Secret>,
        timeout_secs: u64,
    ) -> Result<Self, Error> {
        let base = Self::check_config(tracking_uri, experiment, timeout_secs, token.is_some())?;
        let auth = token
            .map(|k| {
                let mut v =
                    HeaderValue::from_str(&format!("Bearer {}", k.expose())).map_err(|_| {
                        Error::Config("`token_secret` is not a valid header value".into())
                    })?;
                v.set_sensitive(true);
                Ok::<_, Error>(v)
            })
            .transpose()?;
        crate::install_tls();
        let timeout = Duration::from_secs(timeout_secs);
        let client = Client::builder()
            .timeout(timeout)
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|_| Error::Config("cannot build the HTTP client".into()))?;
        let worker = Worker {
            target: Target { client, base, auth },
            store,
            experiment: experiment.to_owned(),
            pipeline: pipeline.to_owned(),
            params: params.into_iter().collect(),
            run_params: Vec::new(),
            experiment_id: None,
            runs: HashMap::new(),
            failed: 0,
            dropped: 0,
        };
        Ok(Self {
            worker: Mutex::new(Some(worker)),
            timeout,
            tx: OnceLock::new(),
        })
    }

    /// Sets params logged on the parent run of every pipeline run (`log-batch` calls of up to 100
    /// params right after the run is created). Keys MLflow rejects are dropped and counted like node params.
    #[must_use]
    pub fn with_run_params(mut self, params: impl IntoIterator<Item = (String, String)>) -> Self {
        if let Some(w) = self.worker.get_mut().ok().and_then(Option::as_mut) {
            w.run_params = params.into_iter().collect();
        }
        self
    }

    fn sender(&self) -> &mpsc::Sender<Msg> {
        self.tx.get_or_init(|| {
            let (tx, rx) = mpsc::channel(QUEUE);
            let worker = self.worker.lock().ok().and_then(|mut w| w.take());
            if let Some(worker) = worker {
                tokio::spawn(worker.run(rx));
            }
            tx
        })
    }
}

impl LineageSink for MlflowSink {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let tx = self.sender();
            let event = Box::new(event.clone());
            if !matches!(*event, LineageEvent::RunFinished { .. }) {
                return tx.try_send(Msg::Event(event)).map_err(|e| {
                    Error::Runtime(match e {
                        mpsc::error::TrySendError::Full(_) => "mlflow queue is full".into(),
                        mpsc::error::TrySendError::Closed(_) => "mlflow worker stopped".into(),
                    })
                });
            }
            let (done_tx, done_rx) = oneshot::channel();
            let drained = tokio::time::timeout(self.timeout.saturating_mul(2), async {
                tx.send(Msg::Event(event)).await.ok()?;
                tx.send(Msg::Flush(done_tx)).await.ok()?;
                done_rx.await.ok()
            })
            .await;
            if !matches!(drained, Ok(Some(()))) {
                tracing::warn!(
                    "mlflow: {} events may be undelivered",
                    tx.max_capacity() - tx.capacity()
                );
            }
            Ok(())
        })
    }
}

/// A failed step: the message holds a status or an error class, never a body or the URL.
struct Fail {
    code: Option<String>,
    what: String,
}

impl Fail {
    fn msg(what: &str) -> Self {
        Self {
            code: None,
            what: what.to_owned(),
        }
    }
}

struct RunState {
    /// MLflow run id of the pipeline run.
    parent: String,
    nodes: BTreeMap<String, NodeState>,
}

struct NodeState {
    run_id: String,
    outputs: Vec<String>,
    metrics: Vec<(String, f64)>,
}

struct Worker {
    target: Target,
    store: Arc<dyn ArtifactStore>,
    experiment: String,
    pipeline: String,
    params: BTreeMap<String, Value>,
    /// Resolved once per sink.
    experiment_id: Option<String>,
    /// Logged once on every parent run.
    run_params: Vec<(String, String)>,
    /// Emptied on `RunFinished`.
    runs: HashMap<RunId, RunState>,
    /// Failed deliveries since the last drain.
    failed: u64,
    /// Params and metrics with a name MLflow rejects, since the last drain.
    dropped: u64,
}

impl Worker {
    async fn run(mut self, mut rx: mpsc::Receiver<Msg>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                Msg::Event(event) => {
                    if let Err(why) = self.handle(*event).await {
                        if self.failed == 0 {
                            tracing::warn!(
                                "mlflow: delivery failed ({}); further failures are only counted",
                                why.what
                            );
                        }
                        self.failed += 1;
                    }
                }
                Msg::Flush(done) => {
                    if self.failed > 0 {
                        tracing::warn!("mlflow: {} events failed to deliver", self.failed);
                    }
                    if self.dropped > 0 {
                        tracing::warn!(
                            "mlflow: {} keys dropped (invalid MLflow names)",
                            self.dropped
                        );
                    }
                    self.failed = 0;
                    self.dropped = 0;
                    let _ = done.send(());
                }
            }
        }
    }

    async fn handle(&mut self, event: LineageEvent) -> Result<(), Fail> {
        match event {
            LineageEvent::RunStarted {
                run,
                timestamp,
                pipeline_hash,
                git_commit,
                ..
            } => {
                let experiment = self.experiment_id().await?;
                let mut tags = vec![
                    tag("mallops.run", run.to_string()),
                    tag("mallops.pipeline_hash", pipeline_hash.to_string()),
                ];
                if let Some(commit) = git_commit {
                    tags.push(tag("mlflow.source.git.commit", commit));
                }
                let name = self.pipeline.clone();
                let parent = self
                    .create_run(&experiment, &name, ms(timestamp), tags)
                    .await?;
                self.runs.insert(
                    run,
                    RunState {
                        parent: parent.clone(),
                        nodes: BTreeMap::new(),
                    },
                );
                let (params, dropped) = keep_valid(
                    self.run_params.clone(),
                    |key, value| json!({"key": key, "value": truncate(value, MAX_PARAM_VALUE)}),
                );
                self.dropped += dropped;
                for chunk in params.chunks(MAX_PARAMS_PER_BATCH) {
                    self.log_batch(&parent, chunk, &[], &[]).await?;
                }
                Ok(())
            }
            LineageEvent::BlockStarted {
                run,
                timestamp,
                node,
                block,
                block_version,
                config_hash,
                seed,
                inputs,
                ..
            } => {
                let parent = self.run_state(run)?.parent.clone();
                let experiment = self.experiment_id().await?;
                let mut tags = vec![
                    tag("mlflow.parentRunId", parent),
                    tag("mallops.block", block.to_string()),
                    tag("mallops.block_version", block_version),
                    tag("mallops.config_hash", config_hash.to_string()),
                ];
                if let Some(seed) = seed {
                    tags.push(tag("mallops.seed", seed.to_string()));
                }
                let inputs: Vec<String> = inputs.iter().map(ArtifactId::to_string).collect();
                tags.push(tag(
                    "mallops.inputs",
                    truncate(inputs.join(","), MAX_TAG_VALUE),
                ));
                let run_id = self
                    .create_run(&experiment, &node, ms(timestamp), tags)
                    .await?;
                let (params, dropped) = flatten(self.params.get(&node));
                self.dropped += dropped;
                self.run_state(run)?.nodes.insert(
                    node,
                    NodeState {
                        run_id: run_id.clone(),
                        outputs: Vec::new(),
                        metrics: Vec::new(),
                    },
                );
                for chunk in params.chunks(MAX_PARAMS_PER_BATCH) {
                    self.log_batch(&run_id, chunk, &[], &[]).await?;
                }
                Ok(())
            }
            LineageEvent::ArtifactProduced {
                run,
                node,
                artifact,
                ..
            } => {
                let metrics = read_metrics(self.store.as_ref(), &artifact)
                    .await
                    .map_err(|_| Fail::msg("artifact store read failed"))?;
                if let Some(state) = self.run_state(run)?.nodes.get_mut(&node) {
                    state.outputs.push(artifact.to_string());
                    state.metrics.extend(metrics);
                }
                Ok(())
            }
            LineageEvent::BlockFinished {
                run,
                timestamp,
                node,
                status,
                ..
            } => {
                let Some(state) = self.run_state(run)?.nodes.get_mut(&node) else {
                    return Ok(()); // never started
                };
                let run_id = state.run_id.clone();
                let outputs = std::mem::take(&mut state.outputs);
                let metrics = state.metrics.clone();
                let tags = if outputs.is_empty() {
                    vec![]
                } else {
                    vec![tag(
                        "mallops.outputs",
                        truncate(outputs.join(","), MAX_TAG_VALUE),
                    )]
                };
                let (metrics, dropped) = metric_entities(&metrics, ms(timestamp), "");
                self.dropped += dropped;
                let logged = self.log_metrics(&run_id, &metrics, &tags).await;
                self.update_run(&run_id, status, timestamp).await?;
                logged
            }
            LineageEvent::RunFinished {
                run,
                timestamp,
                status,
                ..
            } => {
                let Some(state) = self.runs.remove(&run) else {
                    return Err(Fail::msg("run has no MLflow run"));
                };
                let mut metrics = Vec::new();
                for (node, n) in &state.nodes {
                    let (m, dropped) =
                        metric_entities(&n.metrics, ms(timestamp), &format!("{node}."));
                    metrics.extend(m);
                    self.dropped += dropped;
                }
                let logged = self.log_metrics(&state.parent, &metrics, &[]).await;
                self.update_run(&state.parent, status, timestamp).await?;
                logged
            }
            _ => Ok(()),
        }
    }

    fn run_state(&mut self, run: RunId) -> Result<&mut RunState, Fail> {
        self.runs
            .get_mut(&run)
            .ok_or_else(|| Fail::msg("run has no MLflow run"))
    }

    /// The id of the experiment, created when missing; cached once found.
    async fn experiment_id(&mut self) -> Result<String, Fail> {
        if let Some(id) = &self.experiment_id {
            return Ok(id.clone());
        }
        let id = match self.get_experiment().await {
            Err(f) if f.code.as_deref() == Some("RESOURCE_DOES_NOT_EXIST") => {
                match self
                    .post("experiments/create", &json!({"name": self.experiment}))
                    .await
                {
                    Ok(v) => v["experiment_id"].clone(),
                    // Another run created it meanwhile.
                    Err(f) if f.code.as_deref() == Some("RESOURCE_ALREADY_EXISTS") => {
                        self.get_experiment().await?["experiment"]["experiment_id"].clone()
                    }
                    Err(f) => return Err(f),
                }
            }
            other => other?["experiment"]["experiment_id"].clone(),
        };
        let id = id
            .as_str()
            .ok_or_else(|| Fail::msg("experiment: bad response"))?
            .to_owned();
        self.experiment_id = Some(id.clone());
        Ok(id)
    }

    async fn create_run(
        &self,
        experiment: &str,
        name: &str,
        start_ms: i64,
        tags: Vec<Value>,
    ) -> Result<String, Fail> {
        let v = self
            .post(
                "runs/create",
                &json!({
                    "experiment_id": experiment,
                    "run_name": name,
                    "start_time": start_ms,
                    "tags": tags,
                }),
            )
            .await?;
        v["run"]["info"]["run_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Fail::msg("runs/create: bad response"))
    }

    async fn update_run(
        &self,
        run_id: &str,
        status: Status,
        timestamp: Timestamp,
    ) -> Result<(), Fail> {
        self.post(
            "runs/update",
            &json!({"run_id": run_id, "status": run_status(status), "end_time": ms(timestamp)}),
        )
        .await
        .map(drop)
    }

    /// `tags` in a request of their own, then the metrics in chunks of the MLflow limit.
    async fn log_metrics(
        &self,
        run_id: &str,
        metrics: &[Value],
        tags: &[Value],
    ) -> Result<(), Fail> {
        if !tags.is_empty() {
            self.log_batch(run_id, &[], &[], tags).await?;
        }
        for chunk in metrics.chunks(MAX_METRICS_PER_BATCH) {
            self.log_batch(run_id, &[], chunk, &[]).await?;
        }
        Ok(())
    }

    async fn log_batch(
        &self,
        run_id: &str,
        params: &[Value],
        metrics: &[Value],
        tags: &[Value],
    ) -> Result<(), Fail> {
        self.post(
            "runs/log-batch",
            &json!({"run_id": run_id, "params": params, "metrics": metrics, "tags": tags}),
        )
        .await
        .map(drop)
    }

    async fn post(&self, path: &str, body: &Value) -> Result<Value, Fail> {
        self.target.send(path, &[], Some(body)).await
    }

    async fn get_experiment(&self) -> Result<Value, Fail> {
        let query = [("experiment_name", self.experiment.as_str())];
        self.target
            .send("experiments/get-by-name", &query, None)
            .await
    }
}

impl Target {
    /// One request to `api/2.0/mlflow/<path>`: GET with `query`, or POST of `body`.
    async fn send(
        &self,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<Value, Fail> {
        let mut url = self
            .base
            .join(&format!("api/2.0/mlflow/{path}"))
            .map_err(|_| Fail::msg(&format!("{path}: bad URL")))?;
        let mut req = match body {
            Some(body) => {
                let bytes = serde_json::to_vec(body)
                    .map_err(|_| Fail::msg(&format!("{path}: cannot serialize")))?;
                self.client
                    .post(url)
                    .header(CONTENT_TYPE, "application/json")
                    .body(bytes)
            }
            None => {
                url.query_pairs_mut().extend_pairs(query);
                self.client.get(url)
            }
        };
        if let Some(auth) = &self.auth {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        let received = match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                resp.bytes().await.map(|bytes| (status, bytes))
            }
            Err(e) => Err(e),
        };
        let (status, bytes) = received.map_err(|e| {
            let class = if e.is_timeout() {
                "timeout"
            } else {
                "request failed"
            };
            Fail::msg(&format!("{path}: {class}"))
        })?;
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        if status.is_success() {
            Ok(value)
        } else {
            Err(Fail {
                code: value["error_code"].as_str().map(str::to_owned),
                what: format!("{path}: HTTP {}", status.as_u16()),
            })
        }
    }
}

/// Finite top-level numbers of the `metrics.json` of `id`; empty for anything else
/// (unknown artifact, other kinds, missing, oversized or malformed file).
///
/// # Errors
///
/// [`Error::Store`] when the artifact cannot be read from the store; [`Error::Runtime`] when no
/// temporary directory can be created or the read task fails.
pub async fn read_metrics(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
) -> Result<Vec<(String, f64)>, Error> {
    let Some(artifact) = store.get(id).await? else {
        return Ok(Vec::new());
    };
    if artifact.manifest().kind != ArtifactKind::Metrics {
        return Ok(Vec::new());
    }
    let dir = tempfile::tempdir()
        .map_err(|_| Error::Runtime("cannot create a temporary directory".into()))?;
    store.fetch(id, dir.path()).await?;
    let file = dir.path().join("metrics.json");
    // The tempdir lives until the blocking read is done.
    tokio::task::spawn_blocking(move || {
        let _dir = dir;
        read_metrics_file(&file)
    })
    .await
    .map_err(|_| Error::Runtime("metrics read failed".into()))
}

fn read_metrics_file(file: &std::path::Path) -> Vec<(String, f64)> {
    let Ok(meta) = std::fs::metadata(file) else {
        return Vec::new();
    };
    if meta.len() > MAX_METRICS_BYTES {
        return Vec::new();
    }
    let parsed = std::fs::read(file)
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
    match parsed {
        Some(Value::Object(map)) => map
            .into_iter()
            .filter_map(|(k, v)| v.as_f64().filter(|f| f.is_finite()).map(|f| (k, f)))
            .collect(),
        _ => Vec::new(),
    }
}

/// Entities for the entries whose key MLflow accepts once every character it rejects is
/// mapped to `_` (first occurrence of a mapped key wins), and how many were dropped (still
/// invalid or duplicate key).
fn keep_valid<V>(
    items: impl IntoIterator<Item = (String, V)>,
    entity: impl Fn(String, V) -> Value,
) -> (Vec<Value>, u64) {
    let mut seen = HashSet::new();
    let mut dropped = 0;
    let entities = items
        .into_iter()
        .filter_map(|(key, v)| {
            let key = map_key(&key);
            if valid_key(&key) && seen.insert(key.clone()) {
                Some(entity(key, v))
            } else {
                dropped += 1;
                None
            }
        })
        .collect();
    (entities, dropped)
}

/// MLflow metric entities named `<prefix><name>`, and how many names were dropped.
fn metric_entities(metrics: &[(String, f64)], at_ms: i64, prefix: &str) -> (Vec<Value>, u64) {
    keep_valid(
        metrics.iter().map(|(n, v)| (format!("{prefix}{n}"), *v)),
        |key, value| json!({"key": key, "value": value, "timestamp": at_ms, "step": 0}),
    )
}

/// The `with:` of a node as MLflow param entities (`a.b` for nested mappings; strings as they
/// are, anything else as JSON; values cut to the MLflow 1.x limit), and how many were dropped.
fn flatten(with: Option<&Value>) -> (Vec<Value>, u64) {
    fn walk(prefix: &str, v: &Value, out: &mut Vec<(String, String)>) {
        match v {
            Value::Object(map) => {
                for (k, v) in map {
                    let key = if prefix.is_empty() {
                        k.clone()
                    } else {
                        format!("{prefix}.{k}")
                    };
                    walk(&key, v, out);
                }
            }
            Value::Null if prefix.is_empty() => {}
            Value::String(s) => out.push((prefix.to_owned(), s.clone())),
            other => out.push((prefix.to_owned(), other.to_string())),
        }
    }
    let mut flat = Vec::new();
    if let Some(with) = with {
        walk("", with, &mut flat);
    }
    keep_valid(
        flat,
        |key, value| json!({"key": key, "value": truncate(value, MAX_PARAM_VALUE)}),
    )
}

/// `key` with every character MLflow does not accept replaced by `_` (one per character).
fn map_key(key: &str) -> String {
    key.chars()
        .map(|c| if allowed_char(c) { c } else { '_' })
        .collect()
}

fn allowed_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ' ' | '/')
}

/// MLflow's rule for param and metric names: alphanumerics and `_ - . /` and space, at most
/// 250 characters, a normalized relative path.
fn valid_key(key: &str) -> bool {
    key.len() <= MAX_KEY
        && key.chars().all(allowed_char)
        && key
            .split('/')
            .all(|s| !s.is_empty() && s != "." && s != "..")
}

fn tag(key: &str, value: impl Into<String>) -> Value {
    json!({"key": key, "value": value.into()})
}

fn truncate(s: String, max_chars: usize) -> String {
    if s.len() <= max_chars {
        s
    } else {
        s.chars().take(max_chars).collect()
    }
}

/// MLflow run status of a node or pipeline status.
fn run_status(status: Status) -> &'static str {
    match status {
        Status::Succeeded | Status::Skipped => "FINISHED",
        Status::Failed => "FAILED",
        _ => "KILLED",
    }
}

/// Milliseconds since the epoch, as MLflow wants them.
fn ms(timestamp: Timestamp) -> i64 {
    timestamp
        .system_time()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_follow_the_mlflow_rule() {
        for ok in ["a", "a.b", "a b/c", "acc-1_x", "a..b"] {
            assert!(valid_key(ok), "{ok}");
        }
        for bad in [
            "",
            "/a",
            "a/",
            "a//b",
            "a/../b",
            "a/./b",
            "a:b",
            "é",
            &"x".repeat(251),
        ] {
            assert!(!valid_key(bad), "{bad}");
        }
    }

    #[test]
    fn invalid_characters_are_mapped_to_underscores() {
        let items = [
            ("c=x.importance_mean", 1),
            ("a:b", 2),
            ("é€", 3),
            ("a_b", 4),  // collides with `a:b` after mapping
            ("a//b", 5), // still invalid
        ];
        let (out, dropped) = keep_valid(
            items.map(|(k, v)| (k.to_owned(), v)),
            |k, v| json!({"key": k, "value": v}),
        );
        let keys: Vec<_> = out.iter().map(|e| e["key"].as_str().unwrap()).collect();
        assert_eq!(keys, ["c_x.importance_mean", "a_b", "__"]);
        assert_eq!(out[1]["value"], 2); // the first one wins
        assert_eq!(dropped, 2);
    }

    #[test]
    fn params_are_flattened_truncated_filtered_and_deduplicated() {
        let with = json!({"a": {"b": 1, "c": "x"}, "a.b": 9, "bad//key": 2, "list": [1, 2], "long": "y".repeat(600)});
        let (params, dropped) = flatten(Some(&with));
        assert_eq!(dropped, 2); // the invalid name and the second `a.b`
        let get = |k: &str| {
            params
                .iter()
                .find(|p| p["key"] == k)
                .map(|p| p["value"].clone())
        };
        assert_eq!(get("a.b"), Some(json!("1")));
        assert_eq!(get("a.c"), Some(json!("x")));
        assert_eq!(get("list"), Some(json!("[1,2]")));
        assert_eq!(get("long").unwrap().as_str().unwrap().len(), 500);
        assert!(flatten(Some(&Value::Null)).0.is_empty());
    }

    #[test]
    fn tags_are_cut_to_the_mlflow_limit_on_a_char_boundary() {
        assert_eq!(truncate("a".repeat(5000), MAX_TAG_VALUE).len(), 5000);
        assert_eq!(truncate("a".repeat(6000), MAX_TAG_VALUE).len(), 5000);
        assert_eq!(
            truncate("é".repeat(6000), MAX_TAG_VALUE).chars().count(),
            5000
        );
    }

    #[test]
    fn statuses_map_to_mlflow() {
        assert_eq!(run_status(Status::Succeeded), "FINISHED");
        assert_eq!(run_status(Status::Skipped), "FINISHED");
        assert_eq!(run_status(Status::Failed), "FAILED");
        assert_eq!(run_status(Status::Cancelled), "KILLED");
    }
}
