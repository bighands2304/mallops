//! MLflow sink: conformance against a mock tracking server, mapping, limits, best-effort and
//! anti-leak (#111).
#![cfg(feature = "lineage-mlflow")]

use std::cell::RefCell;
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
use tokio::sync::Semaphore;

/// Path of the MLflow API behind the tracking-URI prefix of the mock.
const PREFIX: &str = "/prefix/mlflow/api/2.0/mlflow/";

type Captured = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Mock {
    uri: String,
    reqs: Captured,
}

#[derive(Clone)]
enum Mode {
    /// `get-by-name` is a 404, `experiments/create` returns experiment `1`, `runs/create`
    /// returns `r1`, `r2`, … and everything else `{}`.
    Normal,
    /// Accepts and reads but never answers.
    Mute,
    /// Like `Normal`, but every request waits for a permit of the gate.
    Gated(Arc<Semaphore>),
    /// Answers every request with this status and body.
    Fail(u16, &'static str),
    /// The experiment exists (`7`).
    Existing,
    /// Someone else creates the experiment first: `get-by-name` is a 404 once, `create` a
    /// `RESOURCE_ALREADY_EXISTS` and the second `get-by-name` finds experiment `9`.
    Race,
    /// Experiments and `runs/create` work, everything else never answers.
    HangAfterRun,
    /// `log-batch` is a 500, the rest works.
    FailBatch,
    /// Answers every request with a 302 to this URL.
    Redirect(String),
}

/// HTTP/1.1 mock of an MLflow server (`Connection: close`): records head + body and routes by
/// path according to its [`Mode`].
async fn mock(mode: Mode) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/prefix/mlflow", listener.local_addr().unwrap());
    let reqs: Captured = Arc::default();
    let seen = Arc::clone(&reqs);
    let run_ids = Arc::new(AtomicUsize::new(0));
    let gets = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let seen = Arc::clone(&seen);
            let run_ids = Arc::clone(&run_ids);
            let gets = Arc::clone(&gets);
            let mode = mode.clone();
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
                let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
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
                let path = head
                    .lines()
                    .next()
                    .and_then(|l| l.split(' ').nth(1))
                    .unwrap_or_default()
                    .to_owned();
                seen.lock()
                    .unwrap()
                    .push((head, buf[head_end..head_end + len].to_vec()));
                let get = path.contains("experiments/get-by-name");
                let create_experiment = path.contains("experiments/create");
                let create_run = path.contains("runs/create");
                let batch = path.contains("log-batch");
                let does_not_exist = (
                    404,
                    r#"{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"nope"}"#.to_owned(),
                );
                let mut location = String::new();
                if let Mode::Gated(gate) = &mode {
                    let _ = gate.acquire().await;
                }
                let (status, reply) = match &mode {
                    Mode::Mute => std::future::pending().await,
                    Mode::Fail(status, reply) => (*status, (*reply).to_owned()),
                    Mode::Redirect(to) => {
                        location = format!("Location: {to}\r\n");
                        (302, String::new())
                    }
                    Mode::Existing if get => (
                        200,
                        r#"{"experiment":{"experiment_id":"7","lifecycle_stage":"active"}}"#
                            .to_owned(),
                    ),
                    Mode::Race if get => {
                        if gets.fetch_add(1, Ordering::SeqCst) == 0 {
                            does_not_exist
                        } else {
                            (200, r#"{"experiment":{"experiment_id":"9"}}"#.to_owned())
                        }
                    }
                    Mode::Race if create_experiment => (
                        400,
                        r#"{"error_code":"RESOURCE_ALREADY_EXISTS"}"#.to_owned(),
                    ),
                    Mode::FailBatch if batch => (500, "boom".to_owned()),
                    Mode::HangAfterRun if !(get || create_experiment || create_run) => {
                        std::future::pending().await
                    }
                    _ if get => does_not_exist,
                    _ if create_experiment => (200, r#"{"experiment_id":"1"}"#.to_owned()),
                    _ if create_run => {
                        let n = run_ids.fetch_add(1, Ordering::SeqCst) + 1;
                        (200, format!(r#"{{"run":{{"info":{{"run_id":"r{n}"}}}}}}"#))
                    }
                    _ => (200, "{}".to_owned()),
                };
                let resp = format!(
                    "HTTP/1.1 {status} X\r\n{location}Content-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    Mock { uri, reqs }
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
                let method = line.next().unwrap().to_uppercase();
                let path = line.next().unwrap();
                let endpoint = path
                    .strip_prefix(&PREFIX.to_ascii_lowercase())
                    .unwrap_or_else(|| panic!("outside the tracking-URI prefix: {path}"))
                    .to_owned();
                let body = serde_json::from_slice(body).unwrap_or(Value::Null);
                (method, endpoint, body)
            })
            .collect()
    }

    /// Bodies of the requests to `endpoint`.
    fn bodies(&self, endpoint: &str) -> Vec<Value> {
        self.calls()
            .into_iter()
            .filter(|c| c.1 == endpoint)
            .map(|c| c.2)
            .collect()
    }
}

fn sink(uri: &str, token: Option<&str>, timeout_secs: u64) -> MlflowSink {
    sink_with(
        uri,
        token,
        timeout_secs,
        vec![],
        Arc::new(MemoryStore::new()),
    )
}

fn sink_with(
    uri: &str,
    token: Option<&str>,
    timeout_secs: u64,
    params: Vec<(String, Value)>,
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

    let creates = m.bodies("runs/create");
    // Three pipeline runs (one in the full sequence, two interleaved), plus one nested run per
    // started node (`n_ok`, `alpha`, `beta`); `r<N>` is the id of the N-th created run.
    let parents: Vec<&Value> = creates.iter().filter(|b| b["run_name"] == "pipe").collect();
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
    assert_eq!(tag(nested, "mallops.config_hash"), Some(&*"22".repeat(32)));
    assert_eq!(tag(nested, "mallops.seed"), Some("42"));
    assert_eq!(tag(nested, "mallops.inputs"), Some(&*"33".repeat(32)));

    // The output is not in the store: no metrics, but its id is a tag of the nested run.
    let outputs = calls
        .iter()
        .find(|c| c.1 == "runs/log-batch" && c.2["run_id"] == "r2")
        .unwrap();
    assert_eq!(outputs.2["tags"][0]["key"], "mallops.outputs");
    assert_eq!(outputs.2["tags"][0]["value"], "44".repeat(32));

    let updates = m.bodies("runs/update");
    let status_of = |id: &str| {
        updates
            .iter()
            .find(|u| u["run_id"] == id)
            .map(|u| u["status"].clone())
    };
    let id_of = |name: &str| {
        format!(
            "r{}",
            creates.iter().position(|b| b["run_name"] == name).unwrap() + 1
        )
    };
    assert_eq!(status_of("r2"), Some(json!("FINISHED"))); // n_ok
    assert_eq!(status_of("r1"), Some(json!("FAILED"))); // the failed run
    // A started node that was skipped is FINISHED.
    assert_eq!(status_of(&id_of("beta")), Some(json!("FINISHED")));
    let ok = updates.iter().find(|u| u["run_id"] == "r2").unwrap();
    assert_eq!(ok["end_time"], 1_795_428_000_130_i64);
    // Nodes the run never started (skipped, failed, cancelled) have no run to update.
    assert_eq!(updates.len(), 6);
}

/// Produces `(port, kind, file name, content)` outputs.
struct Emit {
    spec: BlockSpec,
    outputs: Vec<(String, ArtifactKind, &'static str, Vec<u8>)>,
}

impl Block for Emit {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }
    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let mut drafts = OutputDrafts::new();
            for (i, (port, kind, name, content)) in self.outputs.iter().enumerate() {
                // One file per output; the name is only fixed for `metrics.json`.
                let file = if *kind == ArtifactKind::Metrics {
                    ctx.workdir().join(name)
                } else {
                    ctx.workdir().join(format!("{i}-{name}"))
                };
                std::fs::write(&file, content).unwrap();
                drafts = drafts.with(
                    port.as_str(),
                    OutputDraft::new(Manifest::new(*kind, "bin"), DraftPayload::File(file)),
                );
            }
            Ok(BlockOutcome::Produced(drafts))
        })
    }
}

/// Collects the events of the run.
#[derive(Default)]
struct Recorder(Mutex<Vec<LineageEvent>>);

impl LineageSink for Recorder {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        })
    }
}

struct Ran {
    sink: Arc<MlflowSink>,
    events: Arc<Recorder>,
}

fn metrics_block(id: &'static str, json: Vec<u8>) -> Arc<dyn Block> {
    Arc::new(Emit {
        spec: BlockSpec::new(id, "1", Stage::Train)
            .with_output(Port::new("metrics", ArtifactKind::Metrics)),
        outputs: vec![(
            "metrics".into(),
            ArtifactKind::Metrics,
            "metrics.json",
            json,
        )],
    })
}

type Node<'a> = (&'a str, &'a str, Vec<(String, String)>, Value);

/// Runs the pipeline `pipe` of `nodes` (`(node, block, in: wiring, with)`) through a real
/// runtime with the sink attached; the sink gets the `with:` of every node as params.
async fn run_pipeline(uri: &str, blocks: Vec<Arc<dyn Block>>, nodes: Vec<Node<'_>>) -> Ran {
    run_pipeline_with(uri, blocks, nodes, vec![]).await
}

/// Like [`run_pipeline`], with `run_params` set on the sink.
async fn run_pipeline_with(
    uri: &str,
    blocks: Vec<Arc<dyn Block>>,
    nodes: Vec<Node<'_>>,
    run_params: Vec<(String, String)>,
) -> Ran {
    let mut reg = BlockRegistry::new();
    for b in blocks {
        reg.register(b).unwrap();
    }
    let mut builder = PipelineBuilder::new("pipe");
    for (node, block, wiring, with) in &nodes {
        let mut b = builder.block(*node, block.parse().unwrap());
        for (port, from) in wiring {
            b.input(port, from);
        }
        b.with(with.clone());
    }
    let pipeline = builder.build(&reg).unwrap();
    let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
    let params = nodes
        .iter()
        .map(|(node, _, _, with)| ((*node).to_owned(), with.clone()))
        .collect();
    let sink =
        Arc::new(sink_with(uri, None, 5, params, Arc::clone(&store)).with_run_params(run_params));
    let events = Arc::new(Recorder::default());
    let mut cfg = RuntimeConfig::new(store);
    cfg.lineage = vec![events.clone(), sink.clone()];
    let summary = Runtime::new(cfg).run(&pipeline).await.unwrap();
    assert!(summary.is_success(), "{:?}", summary.nodes);
    Ran { sink, events }
}

fn entities(m: &Mock, run: &str, kind: &str) -> Vec<Value> {
    m.bodies("runs/log-batch")
        .iter()
        .filter(|b| b["run_id"] == run)
        .flat_map(|b| b[kind].as_array().unwrap().clone())
        .collect()
}

fn value(list: &[Value], key: &str) -> Option<Value> {
    list.iter()
        .find(|e| e["key"] == key)
        .map(|e| e["value"].clone())
}

#[tokio::test]
async fn lineage_mlflow_logs_params_and_metrics_of_a_real_run() {
    let m = mock(Mode::Normal).await;
    let with = json!({"lr": 0.1, "opt": {"name": "sgd"}, "a//b": 1});
    let json = br#"{"acc":0.9,"n":3,"note":"x","a//b":1}"#.to_vec();
    run_pipeline(
        &m.uri,
        vec![metrics_block("t/train", json)],
        vec![("train", "t/train", vec![], with)],
    )
    .await;

    let params = entities(&m, "r2", "params");
    assert_eq!(params.len(), 2, "{params:?}"); // `a//b` is dropped
    assert_eq!(value(&params, "lr"), Some(json!("0.1")));
    assert_eq!(value(&params, "opt.name"), Some(json!("sgd")));

    let metrics = entities(&m, "r2", "metrics");
    assert_eq!(metrics.len(), 2, "{metrics:?}"); // numbers only, valid names only
    assert_eq!(value(&metrics, "acc"), Some(json!(0.9)));
    assert_eq!(value(&metrics, "n"), Some(json!(3.0)));
    assert!(
        metrics
            .iter()
            .all(|e| e["timestamp"].is_i64() && e["step"] == 0)
    );
    assert_eq!(entities(&m, "r2", "tags")[0]["key"], "mallops.outputs");

    // The parent gets the metrics as `<node>.<metric>` and is the last thing updated.
    let parent = entities(&m, "r1", "metrics");
    assert_eq!(value(&parent, "train.acc"), Some(json!(0.9)));
    assert_eq!(value(&parent, "train.n"), Some(json!(3.0)));
    let last = m.calls().pop().unwrap();
    assert_eq!(last.1, "runs/update");
    assert_eq!(
        (&last.2["run_id"], &last.2["status"]),
        (&json!("r1"), &json!("FINISHED"))
    );
}

#[tokio::test]
async fn lineage_mlflow_maps_invalid_key_characters_to_underscores() {
    init_logs();
    let m = mock(Mode::Normal).await;
    run_pipeline(
        &m.uri,
        vec![metrics_block(
            "t/train",
            br#"{"c=x.importance_mean":1,"c=x.importance_std":2}"#.to_vec(),
        )],
        vec![("train", "t/train", vec![], json!({"a=b": 1}))],
    )
    .await;
    let nested = entities(&m, "r2", "metrics");
    assert_eq!(value(&nested, "c_x.importance_mean"), Some(json!(1.0)));
    assert_eq!(value(&nested, "c_x.importance_std"), Some(json!(2.0)));
    let params = entities(&m, "r2", "params");
    assert_eq!(value(&params, "a_b"), Some(json!("1")));
    let parent = entities(&m, "r1", "metrics");
    assert_eq!(
        value(&parent, "train.c_x.importance_mean"),
        Some(json!(1.0))
    );
    assert_eq!(value(&parent, "train.c_x.importance_std"), Some(json!(2.0)));
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert!(!logged.contains("keys dropped"), "{logged}");
}

#[tokio::test]
async fn lineage_mlflow_respects_the_log_batch_limits() {
    let m = mock(Mode::Normal).await;
    // 150 params: two requests (100 + 50). 1000 metrics and an output: the tag has a request of
    // its own, so no request carries more than 1000 entities.
    let with: serde_json::Map<String, Value> =
        (0..150).map(|i| (format!("k{i:03}"), json!(i))).collect();
    let metrics: serde_json::Map<String, Value> =
        (0..1000).map(|i| (format!("m{i:04}"), json!(i))).collect();
    run_pipeline(
        &m.uri,
        vec![metrics_block(
            "t/train",
            serde_json::to_vec(&metrics).unwrap(),
        )],
        vec![("train", "t/train", vec![], Value::Object(with))],
    )
    .await;

    let sizes: Vec<usize> = m
        .bodies("runs/log-batch")
        .iter()
        .filter(|b| b["run_id"] == "r2" && !b["params"].as_array().unwrap().is_empty())
        .map(|b| b["params"].as_array().unwrap().len())
        .collect();
    assert_eq!(sizes, [100, 50]);
    for b in m.bodies("runs/log-batch") {
        let n: usize = ["params", "metrics", "tags"]
            .iter()
            .map(|k| b[k].as_array().unwrap().len())
            .sum();
        assert!(n <= 1000, "{n} entities in one request");
    }
    assert_eq!(entities(&m, "r2", "metrics").len(), 1000);
    assert_eq!(entities(&m, "r1", "metrics").len(), 1000);
    assert_eq!(entities(&m, "r2", "tags").len(), 1);
}

#[tokio::test]
async fn lineage_mlflow_cuts_id_tags_and_ignores_other_artifacts() {
    let m = mock(Mode::Normal).await;
    // 80 outputs: 80 ids of 64 hex digits and 79 commas are more than the 5000 of a tag.
    let ports: Vec<String> = (0..80).map(|i| format!("o{i}")).collect();
    let mut gen_spec = BlockSpec::new("t/gen", "1", Stage::Preprocess);
    let mut collect_spec = BlockSpec::new("t/collect", "1", Stage::Package)
        .with_output(Port::new("out", ArtifactKind::Blob));
    for p in &ports {
        gen_spec = gen_spec.with_output(Port::new(p.clone(), ArtifactKind::Blob));
        collect_spec = collect_spec.with_input(Port::new(p.clone(), ArtifactKind::Blob));
    }
    let generated = Arc::new(Emit {
        spec: gen_spec,
        outputs: ports
            .iter()
            .enumerate()
            .map(|(i, p)| (p.clone(), ArtifactKind::Blob, "x.bin", vec![i as u8; 4]))
            .collect(),
    });
    let collected = Arc::new(Emit {
        spec: collect_spec,
        outputs: vec![("out".into(), ArtifactKind::Blob, "c.bin", vec![1])],
    });
    let wiring = ports
        .iter()
        .map(|p| (p.clone(), format!("gen.{p}")))
        .collect();
    run_pipeline(
        &m.uri,
        vec![generated, collected],
        vec![
            ("gen", "t/gen", vec![], json!({})),
            ("collect", "t/collect", wiring, json!({})),
        ],
    )
    .await;

    let creates = m.bodies("runs/create");
    let collect = creates.iter().find(|b| b["run_name"] == "collect").unwrap();
    assert_eq!(tag(collect, "mallops.inputs").unwrap().len(), 5000);
    let gen_id = format!(
        "r{}",
        creates.iter().position(|b| b["run_name"] == "gen").unwrap() + 1
    );
    let outputs = entities(&m, &gen_id, "tags");
    assert_eq!(
        value(&outputs, "mallops.outputs")
            .unwrap()
            .as_str()
            .unwrap()
            .len(),
        5000
    );
    // Blobs are not metrics: nothing but the output tag was logged for them.
    assert!(entities(&m, &gen_id, "metrics").is_empty());
}

#[tokio::test]
async fn lineage_mlflow_ignores_an_oversized_metrics_file() {
    let m = mock(Mode::Normal).await;
    let mut json = br#"{"acc":0.5,"pad":""#.to_vec();
    json.extend(std::iter::repeat_n(b'x', (1 << 20) + 16));
    json.extend_from_slice(b"\"}");
    run_pipeline(
        &m.uri,
        vec![metrics_block("t/train", json)],
        vec![("train", "t/train", vec![], json!({}))],
    )
    .await;
    assert!(entities(&m, "r2", "metrics").is_empty());
    assert_eq!(entities(&m, "r2", "tags")[0]["key"], "mallops.outputs");
}

#[tokio::test]
async fn lineage_mlflow_uses_an_existing_experiment() {
    let m = mock(Mode::Existing).await;
    check_sink(&sink(&m.uri, None, 5), |_| async { None }).await;
    assert!(m.bodies("experiments/create").is_empty());
    assert!(
        m.bodies("runs/create")
            .iter()
            .all(|b| b["experiment_id"] == "7")
    );
}

#[tokio::test]
async fn lineage_mlflow_experiment_created_by_someone_else_is_looked_up_again() {
    let m = mock(Mode::Race).await;
    check_sink(&sink(&m.uri, None, 5), |_| async { None }).await;
    let endpoints: Vec<String> = m.calls().into_iter().map(|c| c.1).take(3).collect();
    assert_eq!(
        endpoints,
        [
            "experiments/get-by-name?experiment_name=exp",
            "experiments/create",
            "experiments/get-by-name?experiment_name=exp"
        ]
    );
    assert!(
        m.bodies("runs/create")
            .iter()
            .all(|b| b["experiment_id"] == "9")
    );
}

#[tokio::test]
async fn lineage_mlflow_forgets_a_run_when_it_finishes() {
    let m = mock(Mode::Normal).await;
    let ran = run_pipeline(
        &m.uri,
        vec![metrics_block("t/train", br#"{"acc":1}"#.to_vec())],
        vec![("train", "t/train", vec![], json!({}))],
    )
    .await;
    let before = m.calls().len();
    // Late events of the finished run (and its `RunFinished`, which drains) produce no request.
    let events = ran.events.0.lock().unwrap().clone();
    for e in events.iter().filter(|e| {
        matches!(
            e,
            LineageEvent::BlockFinished { .. } | LineageEvent::RunFinished { .. }
        )
    }) {
        ran.sink.record(e).await.unwrap();
    }
    assert_eq!(m.calls().len(), before);
}

#[tokio::test]
async fn lineage_mlflow_does_not_follow_redirects() {
    const TOKEN: &str = "tok-SECRET-redirect";
    init_logs();
    let elsewhere = mock(Mode::Normal).await;
    let m = mock(Mode::Redirect(format!("{}/x", elsewhere.uri))).await;
    check_sink(&sink(&m.uri, Some(TOKEN), 5), |_| async { None }).await;
    assert!(!m.reqs.lock().unwrap().is_empty());
    assert!(
        elsewhere.reqs.lock().unwrap().is_empty(),
        "the redirect was followed"
    );
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert!(logged.contains("HTTP 302"), "{logged}");
}

#[tokio::test]
async fn lineage_mlflow_logs_run_params_on_the_parent_run() {
    let m = mock(Mode::Normal).await;
    let params = vec![
        ("env.A".to_owned(), "1".to_owned()),
        ("a//b".into(), "2".into()),
    ];
    run_pipeline_with(
        &m.uri,
        vec![metrics_block("t/train", br#"{"acc":1}"#.to_vec())],
        vec![("train", "t/train", vec![], json!({"lr": 1}))],
        params,
    )
    .await;
    let parent = entities(&m, "r1", "params");
    assert_eq!(parent.len(), 1, "{parent:?}"); // `a//b` is dropped
    assert_eq!(value(&parent, "env.A"), Some(json!("1")));
    let nested = entities(&m, "r2", "params");
    assert!(value(&nested, "env.A").is_none(), "{nested:?}");
}

#[tokio::test]
async fn lineage_mlflow_failed_run_params_batch_keeps_the_run_state() {
    let m = mock(Mode::FailBatch).await;
    run_pipeline_with(
        &m.uri,
        vec![metrics_block("t/train", br#"{"acc":1}"#.to_vec())],
        vec![("train", "t/train", vec![], json!({"lr": 1}))],
        vec![("env.A".to_owned(), "1".to_owned())],
    )
    .await;
    let calls = m.calls();
    // The nested run is still created under the parent, and the parent is still finished.
    let creates: Vec<_> = calls.iter().filter(|c| c.1 == "runs/create").collect();
    assert_eq!(creates.len(), 2, "{calls:?}");
    assert_eq!(creates[1].2["run_name"], "train");
    let last = calls.last().unwrap();
    assert_eq!(
        (last.1.as_str(), &last.2["run_id"]),
        ("runs/update", &json!("r1"))
    );
}

#[tokio::test]
async fn lineage_mlflow_counts_dropped_keys_apart_from_failed_deliveries() {
    init_logs();
    let m = mock(Mode::FailBatch).await;
    run_pipeline(
        &m.uri,
        vec![metrics_block("t/train", br#"{"acc":1}"#.to_vec())],
        vec![("train", "t/train", vec![], json!({"ok": 1, "a//b": 2}))],
    )
    .await;
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    // A dropped key does not hide the first delivery failure, and is reported on its own.
    assert!(
        logged.contains("delivery failed (runs/log-batch: HTTP 500)"),
        "{logged}"
    );
    assert!(logged.contains("1 keys dropped"), "{logged}");
    assert!(!logged.contains("boom"), "{logged}");
}

#[tokio::test]
async fn lineage_mlflow_reports_a_repeated_metric_as_duplicate_not_invalid() {
    init_logs();
    let m = mock(Mode::Normal).await;
    let two = Arc::new(Emit {
        spec: BlockSpec::new("t/two", "1", Stage::Train)
            .with_output(Port::new("a", ArtifactKind::Metrics))
            .with_output(Port::new("b", ArtifactKind::Metrics)),
        outputs: vec![
            (
                "a".into(),
                ArtifactKind::Metrics,
                "metrics.json",
                br#"{"acc":1}"#.to_vec(),
            ),
            (
                "b".into(),
                ArtifactKind::Metrics,
                "metrics.json",
                br#"{"acc":2}"#.to_vec(),
            ),
        ],
    });
    run_pipeline(&m.uri, vec![two], vec![("two", "t/two", vec![], json!({}))]).await;
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert!(
        logged.contains("2 keys dropped (duplicate names)"),
        "{logged}"
    );
    assert!(!logged.contains("invalid MLflow names"), "{logged}");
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

/// Runs the conformance suite with a 1 s timeout and returns how long `RunFinished` took.
async fn assert_best_effort(uri: &str) -> Duration {
    let timed = Timed {
        inner: sink(uri, None, 1),
        times: Mutex::default(),
        finals: AtomicUsize::new(0),
    };
    check_sink(&timed, |_| async { None }).await; // panics on any `Err`
    let times = timed.times.lock().unwrap();
    let mut finished = None;
    for (last, d) in times.iter() {
        if *last {
            assert!(*d < Duration::from_millis(2500), "RunFinished took {d:?}");
            finished = Some(*d);
        } else {
            assert!(*d < Duration::from_millis(500), "record took {d:?}");
        }
    }
    finished.expect("no RunFinished")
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

#[tokio::test]
async fn lineage_mlflow_drain_waits_up_to_twice_the_timeout() {
    // Runs and the experiment are created, then every request hangs for the 1 s timeout: the
    // queued events need more than 2 s, so `RunFinished` gives up at the 2 s deadline.
    let took = assert_best_effort(&mock(Mode::HangAfterRun).await.uri).await;
    assert!(
        took >= Duration::from_millis(1900),
        "RunFinished took {took:?}"
    );
}

/// Swallows `run_finished`, so the queue is never flushed.
struct Lossy(MlflowSink);

impl LineageSink for Lossy {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if matches!(event, LineageEvent::RunFinished { .. }) {
                return Ok(());
            }
            self.0.record(event).await
        })
    }
}

#[tokio::test]
async fn lineage_mlflow_full_queue_drops_are_counted_not_returned() {
    init_logs();
    // A long timeout: the mute endpoint must not fail the first request before the queue fills.
    let lossy = Lossy(sink(&mock(Mode::Mute).await.uri, None, 60));
    let dropped = || {
        let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
        logged.matches("events dropped").count()
    };
    // Each pass queues a few dozen events; `check_sink` panics on any `Err` of `record`.
    for _ in 0..200 {
        check_sink(&lossy, |_| async { None }).await;
        if dropped() > 0 {
            break;
        }
    }
    assert_eq!(dropped(), 1, "queue never filled");
}

const QUEUE_LEN: usize = 1024;

/// Records the events of `check_sink`.
struct Capture(Mutex<Vec<LineageEvent>>);

impl LineageSink for Capture {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        })
    }
}

/// A `RunStarted` and the `RunFinished` of the same run (events cannot be built outside the core).
async fn start_and_finish() -> (LineageEvent, LineageEvent) {
    let capture = Capture(Mutex::default());
    check_sink(&capture, |_| async { None }).await;
    let events = capture.0.into_inner().unwrap();
    let find =
        |wanted: fn(&LineageEvent) -> bool| events.iter().find(|e| wanted(e)).unwrap().clone();
    (
        find(|e| matches!(e, LineageEvent::RunStarted { .. })),
        find(|e| matches!(e, LineageEvent::RunFinished { .. })),
    )
}

/// Runs `first` against a gated endpoint: its request is held while the queue is filled with
/// `drops` more events than it holds (all counted as dropped), then the gate opens and
/// `RunFinished` drains everything; the answers are all 200, so only the drops can be failures.
async fn fill_queue_then_finish(
    sink: &dyn LineageSink,
    gate: &Semaphore,
    seen: &Captured,
    drops: usize,
) {
    let (started, finished) = start_and_finish().await;
    sink.record(&started).await.unwrap();
    while seen.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for _ in 0..QUEUE_LEN + drops {
        sink.record(&started).await.unwrap();
    }
    gate.add_permits(1 << 20);
    sink.record(&finished).await.unwrap();
}

#[tokio::test]
async fn lineage_mlflow_full_queue_drops_reach_the_final_warning() {
    init_logs();
    let gate = Arc::new(Semaphore::new(0));
    let m = mock(Mode::Gated(Arc::clone(&gate))).await;
    fill_queue_then_finish(&sink(&m.uri, None, 60), &gate, &m.reqs, 7).await;
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert_eq!(logged.matches("events dropped").count(), 1, "{logged}");
    assert!(
        logged.contains("mlflow: 7 events failed to deliver"),
        "{logged}"
    );
}

#[test]
fn lineage_mlflow_check_config_keeps_a_path_prefix() {
    let check = |uri: &str| MlflowSink::check_config(uri, "e", 5, false);
    assert_eq!(check("http://h/a/b").unwrap().as_str(), "http://h/a/b/");
    assert_eq!(check("http://h/a/b/").unwrap().as_str(), "http://h/a/b/");
    assert!(MlflowSink::check_config("http://[::1]:5000", "e", 5, true).is_ok());
    // The message never repeats the URL.
    let err = check("http://user:pw@h/x").unwrap_err().to_string();
    assert!(!err.contains("pw") && !err.contains("h/x"), "{err}");
    assert!(MlflowSink::check_config("https://h", "${secret:K}", 5, false).is_err());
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
        // The mock lower-cases the head.
        assert!(
            head.contains(&format!("authorization: bearer {}", TOKEN.to_lowercase())),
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
            vec![],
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
