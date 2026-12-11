//! OpenLineage HTTP sink (`lineage-openlineage`, #110): every mallops event becomes one
//! OpenLineage 2-0-2 `RunEvent` POSTed to the configured endpoint (e.g. Marquez).
//!
//! Best effort: `record` never waits for the network except on `RunFinished`, which drains the
//! queue within `2 × timeout_secs`. Delivery failures are logged, never returned.

use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use mallops_core::{BoxFuture, Error, LineageEvent, LineageSink, Secret};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Url, redirect};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

const PRODUCER: &str = "https://github.com/bighands2304/mallops";
const SCHEMA_URL: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent";
const PARENT_SCHEMA: &str = "https://openlineage.io/spec/facets/1-0-1/ParentRunFacet.json";
const MALLOPS_SCHEMA: &str =
    "https://bighands2304.github.io/mallops/reference/lineage/#openlineage";
const QUEUE: usize = 1024;

enum Msg {
    Event(Vec<u8>),
    Flush(oneshot::Sender<()>),
}

struct Target {
    client: Client,
    url: Url,
    auth: Option<HeaderValue>,
}

#[derive(Default)]
struct Counters {
    /// Queued events not yet POSTed.
    pending: AtomicU64,
    /// Failed POSTs since the last drain.
    failed: AtomicU64,
    warned: AtomicBool,
}

/// Lineage sink POSTing OpenLineage `RunEvent`s to an HTTP endpoint.
///
/// One tokio runtime per sink: the worker is spawned on the runtime of the first `record`.
pub struct OpenLineageSink {
    target: Arc<Target>,
    counters: Arc<Counters>,
    namespace: String,
    pipeline: String,
    timeout: Duration,
    tx: OnceLock<mpsc::Sender<Msg>>,
}

impl fmt::Debug for OpenLineageSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenLineageSink").finish_non_exhaustive()
    }
}

impl OpenLineageSink {
    /// Validates the sink options without touching the network or any credential.
    ///
    /// `url` is the full endpoint (`http(s)`, no userinfo, query or fragment); `has_token` is
    /// whether an API key will be sent, which needs `https` or a loopback host. Messages never
    /// repeat the URL.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] on any invalid option.
    pub fn check_config(
        url: &str,
        namespace: &str,
        timeout_secs: u64,
        has_token: bool,
    ) -> Result<Url, Error> {
        let bad = |m: &str| Error::Config(m.to_owned());
        if url.contains("${secret:") || namespace.contains("${secret:") {
            return Err(bad("`url` and `namespace` cannot reference a secret"));
        }
        if namespace.trim().is_empty() {
            return Err(bad("`namespace` must not be empty"));
        }
        if timeout_secs == 0 {
            return Err(bad("`timeout_secs` must be greater than 0"));
        }
        let url = Url::parse(url).map_err(|_| bad("`url` is not a valid URL"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(bad("`url` must be an http(s) URL"));
        }
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(bad("`url` must not contain userinfo, query or fragment"));
        }
        let Some(host) = url.host_str() else {
            return Err(bad("`url` has no host"));
        };
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if has_token && url.scheme() == "http" && !loopback {
            return Err(bad(
                "`api_key_secret` needs an https `url` (or http on a loopback host)",
            ));
        }
        Ok(url)
    }

    /// Builds a sink for the pipeline `pipeline`, sending `api_key` as `Authorization: Bearer`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] on invalid options (see [`check_config`](Self::check_config)) or when
    /// the HTTP client cannot be built.
    pub fn new(
        url: &str,
        namespace: &str,
        pipeline: &str,
        api_key: Option<&Secret>,
        timeout_secs: u64,
    ) -> Result<Self, Error> {
        let url = Self::check_config(url, namespace, timeout_secs, api_key.is_some())?;
        let auth = api_key
            .map(|k| {
                let mut v =
                    HeaderValue::from_str(&format!("Bearer {}", k.expose())).map_err(|_| {
                        Error::Config("`api_key_secret` is not a valid header value".into())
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
        Ok(Self {
            target: Arc::new(Target { client, url, auth }),
            counters: Arc::default(),
            namespace: namespace.to_owned(),
            pipeline: pipeline.to_owned(),
            timeout,
            tx: OnceLock::new(),
        })
    }

    fn sender(&self) -> &mpsc::Sender<Msg> {
        self.tx.get_or_init(|| {
            let (tx, rx) = mpsc::channel(QUEUE);
            tokio::spawn(worker(
                Arc::clone(&self.target),
                Arc::clone(&self.counters),
                rx,
            ));
            tx
        })
    }

    /// The `RunEvent` of `v` (a serialized [`LineageEvent`]); `None` for events it does not map.
    fn build(&self, v: &Value) -> Option<Value> {
        let kind = v["event"].as_str()?;
        let run = v["run"].as_str()?;
        let pipeline_run = uuid(run, None);
        let node = v["node"].as_str();
        let (event_type, mut facets) = match kind {
            "run_started" => (
                "START",
                json!({"mallops": facet(json!({
                    "run": run,
                    "pipeline_hash": v["pipeline_hash"],
                    "git_commit": v["git_commit"],
                }))}),
            ),
            "block_started" => (
                "START",
                json!({"mallops": facet(json!({
                    "block": v["block"],
                    "block_version": v["block_version"],
                    "config_hash": v["config_hash"],
                    "seed": v["seed"],
                }))}),
            ),
            "artifact_produced" => ("RUNNING", json!({})),
            "block_finished" => (
                status_type(&v["status"]),
                json!({"mallops": facet(json!({"cached": v["cached"]}))}),
            ),
            "run_finished" => (status_type(&v["status"]), json!({})),
            _ => return None,
        };
        let (run_id, job_name) = match node {
            Some(n) => {
                facets["parent"] = json!({
                    "_producer": PRODUCER,
                    "_schemaURL": PARENT_SCHEMA,
                    "run": {"runId": pipeline_run},
                    "job": {"namespace": self.namespace, "name": self.pipeline},
                });
                (uuid(run, Some(n)), format!("{}.{n}", self.pipeline))
            }
            None => (pipeline_run, self.pipeline.clone()),
        };
        let dataset = |id: &Value| json!({"namespace": self.namespace, "name": id});
        let list = |key: &str| -> Vec<Value> {
            v[key]
                .as_array()
                .map_or_else(Vec::new, |a| a.iter().map(dataset).collect())
        };
        let mut inputs = list("inputs");
        let mut outputs = Vec::new();
        if kind == "artifact_produced" {
            outputs.push(dataset(&v["artifact"]));
        }
        if kind != "block_started" {
            inputs.clear();
        }
        Some(json!({
            "eventType": event_type,
            "eventTime": v["timestamp"],
            "run": {"runId": run_id, "facets": facets},
            "job": {"namespace": self.namespace, "name": job_name},
            "inputs": inputs,
            "outputs": outputs,
            "producer": PRODUCER,
            "schemaURL": SCHEMA_URL,
        }))
    }

    fn warn_undelivered(&self) {
        tracing::warn!(
            "openlineage: {} events may be undelivered",
            self.counters.pending.load(Ordering::Relaxed)
        );
    }
}

impl LineageSink for OpenLineageSink {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let v = serde_json::to_value(event)
                .map_err(|e| Error::Runtime(format!("cannot serialize lineage event: {e}")))?;
            let Some(ol) = self.build(&v) else {
                return Ok(());
            };
            let body = serde_json::to_vec(&ol)
                .map_err(|e| Error::Runtime(format!("cannot serialize lineage event: {e}")))?;
            let tx = self.sender();
            self.counters.pending.fetch_add(1, Ordering::Relaxed);
            if v["event"] != "run_finished" {
                return tx.try_send(Msg::Event(body)).map_err(|e| {
                    self.counters.pending.fetch_sub(1, Ordering::Relaxed);
                    Error::Runtime(match e {
                        mpsc::error::TrySendError::Full(_) => "openlineage queue is full".into(),
                        mpsc::error::TrySendError::Closed(_) => "openlineage worker stopped".into(),
                    })
                });
            }
            let (done_tx, done_rx) = oneshot::channel();
            let drained = tokio::time::timeout(self.timeout.saturating_mul(2), async {
                tx.send(Msg::Event(body)).await.ok()?;
                tx.send(Msg::Flush(done_tx)).await.ok()?;
                done_rx.await.ok()
            })
            .await;
            if !matches!(drained, Ok(Some(()))) {
                self.warn_undelivered();
            }
            Ok(())
        })
    }
}

async fn worker(target: Arc<Target>, counters: Arc<Counters>, mut rx: mpsc::Receiver<Msg>) {
    while let Some(msg) = rx.recv().await {
        match msg {
            Msg::Event(body) => {
                if let Err(why) = target.post(body).await {
                    counters.failed.fetch_add(1, Ordering::Relaxed);
                    if !counters.warned.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            "openlineage: delivery failed ({why}); further failures are only counted"
                        );
                    }
                }
                counters.pending.fetch_sub(1, Ordering::Relaxed);
            }
            Msg::Flush(done) => {
                let failed = counters.failed.swap(0, Ordering::Relaxed);
                if failed > 0 {
                    tracing::warn!("openlineage: {failed} events failed to deliver");
                }
                let _ = done.send(());
            }
        }
    }
}

impl Target {
    /// One POST; the error is only a status or an error class, never a body or the URL.
    async fn post(&self, body: Vec<u8>) -> Result<(), String> {
        let mut req = self
            .client
            .post(self.url.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(auth) = &self.auth {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        match req.send().await {
            Ok(r) if r.status().is_success() => Ok(()),
            Ok(r) => Err(format!("HTTP {}", r.status().as_u16())),
            Err(e) if e.is_timeout() => Err("timeout".into()),
            Err(e) if e.is_connect() => Err("connection failed".into()),
            Err(_) => Err("request failed".into()),
        }
    }
}

/// `COMPLETE` / `FAIL` / `ABORT` of a serialized `Status` (unknown statuses abort).
fn status_type(status: &Value) -> &'static str {
    match status.as_str() {
        Some("succeeded") => "COMPLETE",
        Some("failed") => "FAIL",
        _ => "ABORT",
    }
}

/// A custom `mallops` run facet; null fields are dropped.
fn facet(fields: Value) -> Value {
    let mut facet = json!({"_producer": PRODUCER, "_schemaURL": MALLOPS_SCHEMA});
    if let (Some(dst), Value::Object(src)) = (facet.as_object_mut(), fields) {
        dst.extend(src.into_iter().filter(|(_, v)| !v.is_null()));
    }
    facet
}

/// Stable UUIDv8 of a run (and node): the first 16 bytes of a domain-separated BLAKE3.
fn uuid(run: &str, node: Option<&str>) -> String {
    let mut h = blake3::Hasher::new_derive_key("mallops openlineage run v1");
    h.update(run.as_bytes());
    if let Some(n) = node {
        h.update(b"\0");
        h.update(n.as_bytes());
    }
    let mut b = [0u8; 16];
    b.copy_from_slice(&h.finalize().as_bytes()[..16]);
    b[6] = b[6] & 0x0f | 0x80;
    b[8] = b[8] & 0x3f | 0x80;
    let mut s = String::with_capacity(36);
    for (i, x) in b.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            s.push('-');
        }
        let _ = write!(s, "{x:02x}");
    }
    s
}
