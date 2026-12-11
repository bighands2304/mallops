//! MLflow sink: conformance against a mock tracking server, mapping, best-effort and anti-leak (#111).
#![cfg(feature = "lineage-mlflow")]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mallops_core::lineage::conformance::check_sink;
use mallops_core::{
    ArtifactKind, ArtifactStore, Block, BlockOutcome, BlockRegistry, BlockSpec, BoxFuture, Context,
    DraftPayload, Error, Inputs, LineageEvent, LineageSink, Manifest, MemoryStore, OutputDraft,
    OutputDrafts, PipelineBuilder, Port, Runtime, RuntimeConfig, Secret, Stage,
};
use mallops_std::MlflowSink;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Path of the MLflow API behind the tracking-URI prefix of the mock.
const PREFIX: &str = "/prefix/mlflow/api/2.0/mlflow/";

type Captured = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Mock {
    uri: String,
    reqs: Captured,
}

#[derive(Clone, Copy)]
enum Mode {
    Normal,
    /// Accepts and reads but never answers.
    Mute,
    /// Answers every request with this status and body.
    Fail(u16, &'static str),
}

/// HTTP/1.1 mock of an MLflow server (`Connection: close`): records head + body and routes by
/// path: `get-by-name` is a 404 `RESOURCE_DOES_NOT_EXIST`, `experiments/create` returns
/// experiment `1`, `runs/create` returns `r1`, `r2`, … and everything else `{}`.
async fn mock(mode: Mode) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/prefix/mlflow", listener.local_addr().unwrap());
    let reqs: Captured = Arc::default();
    let seen = Arc::clone(&reqs);
    let run_ids = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let seen = Arc::clone(&seen);
            let run_ids = Arc::clone(&run_ids);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                };
                let head = lower_names(&String::from_utf8_lossy(&buf[..head_end]));
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                while buf.len() < head_end + len {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let request_line = head.lines().next().unwrap_or_default().to_owned();
                seen.lock()
                    .unwrap()
                    .push((head, buf[head_end..head_end + len].to_vec()));
                let (status, reply) = match mode {
                    Mode::Mute => std::future::pending().await,
                    Mode::Fail(status, reply) => (status, reply.to_owned()),
                    Mode::Normal if request_line.contains("experiments/get-by-name") => (
                        404,
                        r#"{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"nope"}"#.to_owned(),
                    ),
                    Mode::Normal if request_line.contains("experiments/create") => {
                        (200, r#"{"experiment_id":"1"}"#.to_owned())
                    }
                    Mode::Normal if request_line.contains("runs/create") => {
                        let n = run_ids.fetch_add(1, Ordering::SeqCst) + 1;
                        (200, format!(r#"{{"run":{{"info":{{"run_id":"r{n}"}}}}}}"#))
                    }
                    Mode::Normal => (200, "{}".to_owned()),
                };
                let resp = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    Mock { uri, reqs }
}

/// Lower-cases the header names of an HTTP head, leaving values as sent.
fn lower_names(head: &str) -> String {
    head.lines()
        .map(|l| match l.split_once(':') {
            Some((n, v)) => format!("{}:{v}", n.to_lowercase()),
            None => l.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

impl Mock {
    /// `(METHOD, endpoint with query, JSON body)` of every request received so far.
    fn calls(&self) -> Vec<(String, String, Value)> {
        self.reqs
            .lock()
            .unwrap()
            .iter()
            .map(|(head, body)| {
                let mut line = head.lines().next().unwrap().split(' ');
                let method = line.next().unwrap().to_owned();
                let path = line.next().unwrap();
                let endpoint = path
                    .strip_prefix(PREFIX)
                    .unwrap_or_else(|| panic!("outside the tracking-URI prefix: {path}"))
                    .to_owned();
                let body = serde_json::from_slice(body).unwrap_or(Value::Null);
                (method, endpoint, body)
            })
            .collect()
    }
}

fn sink(uri: &str, token: Option<&str>, timeout_secs: u64) -> MlflowSink {
    sink_with(
        uri,
        token,
        timeout_secs,
        BTreeMap::new(),
        Arc::new(MemoryStore::new()),
    )
}

fn sink_with(
    uri: &str,
    token: Option<&str>,
    timeout_secs: u64,
    params: BTreeMap<String, Value>,
    store: Arc<dyn ArtifactStore>,
) -> MlflowSink {
    let token = token.map(Secret::new);
    MlflowSink::new(
        uri,
        "exp",
        "pipe",
        params,
        store,
        token.as_ref(),
        timeout_secs,
    )
    .unwrap()
}

fn tag<'a>(body: &'a Value, key: &str) -> Option<&'a str> {
    body["tags"].as_array()?.iter().find(|t| t["key"] == key)?["value"].as_str()
}

#[tokio::test]
async fn lineage_mlflow_conformance_write_only() {
    let m = mock(Mode::Normal).await;
    check_sink(&sink(&m.uri, None, 5), |_| async { None }).await;

    let calls = m.calls();
    // The experiment is resolved once for the whole sink, before anything else.
    assert_eq!(calls[0].0, "GET");
    assert_eq!(calls[0].1, "experiments/get-by-name?experiment_name=exp");
    assert_eq!(calls[1].1, "experiments/create");
    assert_eq!(calls[1].2, json!({"name": "exp"}));
    assert_eq!(
        calls
            .iter()
            .filter(|c| c.1.starts_with("experiments/"))
            .count(),
        2
    );
    for (method, endpoint, _) in &calls {
        let get = endpoint.starts_with("experiments/get-by-name");
        assert_eq!(method == "GET", get, "{method} {endpoint}");
    }

    let creates: Vec<&Value> = calls
        .iter()
        .filter(|c| c.1 == "runs/create")
        .map(|c| &c.2)
        .collect();
    // Three pipeline runs (one in the full sequence, two interleaved), plus one nested run per started node.
    let parents: Vec<&&Value> = creates.iter().filter(|b| b["run_name"] == "pipe").collect();
    assert_eq!(parents.len(), 3);
    assert_eq!(creates.len(), 6);
    let first = parents[0];
    assert_eq!(first["experiment_id"], "1");
    // 2026-11-23T10:00:00.100Z in epoch milliseconds, as a number.
    assert_eq!(first["start_time"], 1_795_428_000_100_i64);
    assert_eq!(tag(first, "mallops.pipeline_hash"), Some(&*"11".repeat(32)));
    assert_eq!(tag(first, "mlflow.source.git.commit"), Some("deadbeef"));
    assert!(tag(first, "mallops.run").is_some());
    let nested = creates.iter().find(|b| b["run_name"] == "n_ok").unwrap();
    assert_eq!(nested["start_time"], 1_795_428_000_110_i64);
    assert_eq!(tag(nested, "mlflow.parentRunId"), Some("r1"));
    assert_eq!(tag(nested, "mallops.block"), Some("std/external"));
    assert_eq!(tag(nested, "mallops.block_version"), Some("1.2.3"));
    assert_eq!(tag(nested, "mallops.seed"), Some("42"));
    assert_eq!(tag(nested, "mallops.inputs"), Some(&*"33".repeat(32)));

    // The output is not in the store: no metrics, but its id is a tag of the nested run.
    let outputs = calls
        .iter()
        .find(|c| c.1 == "runs/log-batch" && c.2["run_id"] == "r2")
        .unwrap();
    assert_eq!(outputs.2["tags"][0]["key"], "mallops.outputs");
    assert_eq!(outputs.2["tags"][0]["value"], "44".repeat(32));

    // Statuses and end times of the first run: n_ok, then the parent (failed run).
    let updates: Vec<&Value> = calls
        .iter()
        .filter(|c| c.1 == "runs/update")
        .map(|c| &c.2)
        .collect();
    let status_of = |id: &str| {
        updates
            .iter()
            .find(|u| u["run_id"] == id)
            .map(|u| u["status"].clone())
    };
    assert_eq!(status_of("r2"), Some(json!("FINISHED")));
    assert_eq!(status_of("r1"), Some(json!("FAILED")));
    let ok = updates.iter().find(|u| u["run_id"] == "r2").unwrap();
    assert_eq!(ok["end_time"], 1_795_428_000_130_i64);
    // Nodes the run never started (skipped, failed, cancelled) have no run to update.
    assert_eq!(updates.len(), 6);
}

/// Produces a `metrics` artifact whose `metrics.json` has numbers and a string.
struct Train(BlockSpec);

impl Block for Train {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }
    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let file = ctx.workdir().join("metrics.json");
            std::fs::write(&file, r#"{"acc":0.9,"n":3,"note":"x","bad:name":1}"#).unwrap();
            let draft = OutputDraft::new(
                Manifest::new(ArtifactKind::Metrics, "json"),
                DraftPayload::File(file),
            );
            Ok(BlockOutcome::Produced(
                OutputDrafts::new().with("metrics", draft),
            ))
        })
    }
}

#[tokio::test]
async fn lineage_mlflow_logs_params_and_metrics_of_a_real_run() {
    let m = mock(Mode::Normal).await;
    let mut reg = BlockRegistry::new();
    reg.register(Arc::new(Train(
        BlockSpec::new("t/train", "1", Stage::Train)
            .with_output(Port::new("metrics", ArtifactKind::Metrics)),
    )))
    .unwrap();
    let mut b = PipelineBuilder::new("pipe");
    b.block("train", "t/train".parse().unwrap())
        .with(json!({"lr": 0.1, "opt": {"name": "sgd"}, "bad:key": 1}));
    let pipeline = b.build(&reg).unwrap();

    let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
    let params = BTreeMap::from([(
        "train".to_owned(),
        json!({"lr": 0.1, "opt": {"name": "sgd"}, "bad:key": 1}),
    )]);
    let sink = sink_with(&m.uri, None, 5, params, Arc::clone(&store));
    let mut cfg = RuntimeConfig::new(store);
    cfg.lineage = vec![Arc::new(sink)];
    let summary = Runtime::new(cfg).run(&pipeline).await.unwrap();
    assert!(summary.is_success());

    let calls = m.calls();
    let batches = |run: &str| -> Vec<Value> {
        calls
            .iter()
            .filter(|c| c.1 == "runs/log-batch" && c.2["run_id"] == run)
            .map(|c| c.2.clone())
            .collect()
    };
    let entities = |run: &str, kind: &str| -> Vec<Value> {
        batches(run)
            .iter()
            .flat_map(|b| b[kind].as_array().unwrap().clone())
            .collect()
    };
    let value = |list: &[Value], key: &str| {
        list.iter()
            .find(|e| e["key"] == key)
            .map(|e| e["value"].clone())
    };

    let params = entities("r2", "params");
    assert_eq!(params.len(), 2, "{params:?}"); // `bad:key` is dropped
    assert_eq!(value(&params, "lr"), Some(json!("0.1")));
    assert_eq!(value(&params, "opt.name"), Some(json!("sgd")));

    let metrics = entities("r2", "metrics");
    assert_eq!(metrics.len(), 2, "{metrics:?}"); // numbers only, valid names only
    assert_eq!(value(&metrics, "acc"), Some(json!(0.9)));
    assert_eq!(value(&metrics, "n"), Some(json!(3.0)));
    assert!(
        metrics
            .iter()
            .all(|e| e["timestamp"].is_i64() && e["step"] == 0)
    );
    assert_eq!(entities("r2", "tags")[0]["key"], "mallops.outputs");

    // The parent gets the metrics as `<node>.<metric>` and is the last thing updated.
    let parent = entities("r1", "metrics");
    assert_eq!(value(&parent, "train.acc"), Some(json!(0.9)));
    assert_eq!(value(&parent, "train.n"), Some(json!(3.0)));
    let last = calls.last().unwrap();
    assert_eq!(
        (last.1.as_str(), &last.2["run_id"], &last.2["status"]),
        ("runs/update", &json!("r1"), &json!("FINISHED"))
    );
}

/// Delegates to `inner`, timing every `record`; only the first `run_finished` is forwarded
/// (each one waits up to the drain deadline on an unresponsive endpoint).
struct Timed {
    inner: MlflowSink,
    times: Mutex<Vec<(bool, Duration)>>,
    finals: AtomicUsize,
}

impl LineageSink for Timed {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let last = matches!(event, LineageEvent::RunFinished { .. });
            if last && self.finals.fetch_add(1, Ordering::Relaxed) > 0 {
                return Ok(());
            }
            let t = Instant::now();
            let r = self.inner.record(event).await;
            self.times.lock().unwrap().push((last, t.elapsed()));
            r
        })
    }
}

async fn assert_best_effort(uri: &str) {
    let timed = Timed {
        inner: sink(uri, None, 1),
        times: Mutex::default(),
        finals: AtomicUsize::new(0),
    };
    check_sink(&timed, |_| async { None }).await; // panics on any `Err`
    let times = timed.times.lock().unwrap();
    assert!(times.iter().any(|(last, _)| *last));
    for (last, d) in times.iter() {
        if *last {
            assert!(*d < Duration::from_millis(2500), "RunFinished took {d:?}");
        } else {
            assert!(*d < Duration::from_millis(100), "record took {d:?}");
        }
    }
}

#[tokio::test]
async fn lineage_mlflow_mute_endpoint_never_blocks_or_fails() {
    assert_best_effort(&mock(Mode::Mute).await.uri).await;
}

#[tokio::test]
async fn lineage_mlflow_down_endpoint_never_blocks_or_fails() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", l.local_addr().unwrap());
    drop(l);
    assert_best_effort(&uri).await;
}

#[test]
fn lineage_mlflow_check_config_rejects_bad_options() {
    let check = |uri: &str, exp: &str| MlflowSink::check_config(uri, exp, 5, false);
    assert!(check("https://h", "e").is_ok());
    // A path prefix is kept, with a trailing slash so that `join` does not drop its last segment.
    assert_eq!(
        check("http://h/a/b", "e").unwrap().as_str(),
        "http://h/a/b/"
    );
    assert_eq!(
        check("http://h/a/b/", "e").unwrap().as_str(),
        "http://h/a/b/"
    );
    for uri in [
        "ftp://h",
        "file:///x",
        "http://user:pw@h",
        "http://h/x?a=1",
        "http://h/x#f",
        "not a url",
        "http://h/${secret:K}",
    ] {
        let err = check(uri, "e").unwrap_err().to_string();
        assert!(
            !err.contains("user:") && !err.contains("pw") && !err.contains("h/x"),
            "{uri}: {err}"
        );
    }
    for exp in ["", "  ", "${secret:K}"] {
        assert!(check("https://h", exp).is_err(), "experiment {exp:?}");
    }
    assert!(MlflowSink::check_config("https://h", "e", 0, false).is_err());
    assert!(MlflowSink::check_config("http://example.com", "e", 5, true).is_err());
    assert!(MlflowSink::check_config("http://[::1]:5000", "e", 5, true).is_ok());
}

std::thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

struct LogWriter;

impl std::io::Write for LogWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        LOG.with(|l| l.borrow_mut().extend_from_slice(b));
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Global subscriber (a thread-local one would lose events to callsite interest caching) that
/// writes into a per-thread buffer: every test runs on its own thread, so logs stay isolated.
fn init_logs() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt().with_writer(|| LogWriter).finish(),
        )
        .unwrap();
    });
}

#[tokio::test]
async fn lineage_anti_leak_mlflow() {
    const TOKEN: &str = "tok-SECRET-4f9a";
    init_logs();
    // The server rejects every request and echoes the token in its reply.
    let m = mock(Mode::Fail(500, "boom tok-SECRET-4f9a")).await;
    let s = sink(&m.uri, Some(TOKEN), 1);
    check_sink(&s, |_| async { None }).await;

    let reqs = m.reqs.lock().unwrap();
    assert!(!reqs.is_empty());
    for (head, body) in reqs.iter() {
        assert!(
            head.contains(&format!("authorization: Bearer {TOKEN}")),
            "{head}"
        );
        assert!(!String::from_utf8_lossy(body).contains(TOKEN));
    }
    assert!(!format!("{s:?}").contains(TOKEN));
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert!(logged.contains("mlflow"), "no warning logged: {logged}");
    assert!(
        !logged.contains(TOKEN) && !logged.contains("boom") && !logged.contains("127.0.0.1"),
        "{logged}"
    );

    let new = |uri: &str, token: &str| {
        MlflowSink::new(
            uri,
            "e",
            "p",
            BTreeMap::new(),
            Arc::new(MemoryStore::new()),
            Some(&Secret::new(token)),
            1,
        )
        .unwrap_err()
        .to_string()
    };
    let err = new(&m.uri, &format!("{TOKEN}\n"));
    assert!(!err.contains(TOKEN), "{err}");
    let err = new("http://example.com", TOKEN);
    assert!(
        !err.contains(TOKEN) && !err.contains("example.com"),
        "{err}"
    );
}
