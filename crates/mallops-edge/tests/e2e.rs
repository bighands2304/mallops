//! The real `mallops-edge` binary serving a package from a local store, over HTTP and MQTT.

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Read, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use mallops_core::{
    Artifact, ArtifactId, ArtifactKind, ArtifactStore as _, BlockOutcome, BlockRef, BlockRegistry,
    CancelSource, Context, Inputs, LocalStore, Manifest, MemorySecretProvider, PayloadSource,
    RelPath, RunId, Secret,
};
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v5::Packet;
use rumqttc::{AsyncClient, Event, MqttOptions, PublishOptions, SubscribeFilterInput};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_mallops-edge");
const WAIT: Duration = Duration::from_secs(20);

// ---- store and packages ----

/// A device directory: the pipeline file and a local store in `store/`.
struct Device {
    dir: tempfile::TempDir,
    store: Arc<LocalStore>,
    rt: tokio::runtime::Runtime,
}

impl Device {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalStore::new(dir.path().join("store")).unwrap());
        let rt = tokio::runtime::Runtime::new().unwrap();
        let d = Self { dir, store, rt };
        d.write_config("");
        d
    }

    /// Writes `mallops.yaml`; `serve` is appended to the `serve:` mapping.
    fn write_config(&self, serve: &str) {
        let yaml = format!(
            "version: 1\nname: edge-e2e\nblocks: {{}}\nstore: {{ path: store }}\n\
             serve:\n  package: package.package\n  port: 0\n{serve}"
        );
        std::fs::write(self.dir.path().join("mallops.yaml"), yaml).unwrap();
    }

    fn put(&self, manifest: Manifest, file: &str, bytes: &[u8]) -> Artifact {
        let files = [(RelPath::parse(file).unwrap(), bytes)].into();
        let id = self
            .rt
            .block_on(
                self.store
                    .put(manifest.clone(), PayloadSource::Files(files)),
            )
            .unwrap();
        Artifact::new(id, manifest)
    }

    /// Runs `std/package` and commits its output like the runtime does.
    fn package(&self, model: &Artifact, transform: Option<&Artifact>) -> ArtifactId {
        let mut inputs = Inputs::new().with("model", model.clone());
        if let Some(t) = transform {
            inputs = inputs.with("preprocess", t.clone());
        }
        self.build("std/package", Value::Null, inputs)
    }

    /// Runs the block that makes a package and commits its output like the runtime does.
    fn build(&self, block: &str, config: Value, inputs: Inputs) -> ArtifactId {
        let mut registry = BlockRegistry::new();
        mallops_std::register_std(&mut registry).unwrap();
        let block = registry.get(&block.parse::<BlockRef>().unwrap()).unwrap();
        let workdir = tempfile::tempdir().unwrap();
        let ctx = Context::new(
            RunId::new(),
            workdir.path().to_path_buf(),
            self.store.clone(),
            config,
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        self.rt.block_on(async {
            let BlockOutcome::Produced(drafts) = block.run(&ctx, inputs).await.unwrap() else {
                panic!("the package block skipped");
            };
            let draft = drafts.get("package").unwrap();
            self.store
                .put(draft.manifest.clone(), draft.payload.as_source())
                .await
                .unwrap()
        })
    }

    /// The package of the graph `http -> features -> model -> out` of [`smartcore_parts`].
    fn graph_package(&self) -> ArtifactId {
        let (model, transform) = smartcore_parts(self);
        let nodes = json!({
            "http": {"use": "std/source.http", "in": {}, "with": {}},
            "features": {"use": "std/preprocess.tabular", "in": {"data": "http.rows"}},
            "model": {"use": "std/train.smartcore", "in": {"data": "features.rows"}},
            "out": {"use": "std/sink.reply", "in": {"data": "model.rows"}, "with": {}},
        });
        let inputs = Inputs::new()
            .with("step.features", transform)
            .with("step.model", model);
        self.build("std/inference", json!({ "nodes": nodes }), inputs)
    }

    /// Points `runs/latest.json` at `id`.
    fn set_latest(&self, id: ArtifactId) {
        let doc = json!({
            "v": 1, "pipeline": "edge-e2e", "run": "r",
            "outputs": { "package": { "package": id } },
        });
        let key = RelPath::parse("runs/latest.json").unwrap();
        self.rt
            .block_on(self.store.put_meta(&key, doc.to_string().as_bytes()))
            .unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(BIN);
        c.arg("-f")
            .arg(self.dir.path().join("mallops.yaml"))
            .arg("serve")
            .args(args);
        c
    }

    /// Runs `serve` to its end; a binary that keeps serving is killed and fails the test.
    fn run(&self, args: &[&str]) -> Output {
        let mut child = Kill(
            self.command(args)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let out = lines(child.0.stdout.take().unwrap());
        let err = lines(child.0.stderr.take().unwrap());
        let deadline = Instant::now() + WAIT;
        let status = loop {
            if let Some(s) = child.0.try_wait().unwrap() {
                break s;
            }
            assert!(Instant::now() < deadline, "serve {args:?} did not exit");
            std::thread::sleep(Duration::from_millis(20));
        };
        let join = |rx: Receiver<String>| rx.iter().collect::<Vec<_>>().join("\n").into_bytes();
        Output {
            status,
            stdout: join(out),
            stderr: join(err),
        }
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        // The store is read-only on disk: make it writable so the temp dir can be removed.
        let mut stack = vec![self.dir.path().to_path_buf()];
        while let Some(p) = stack.pop() {
            let Ok(meta) = std::fs::symlink_metadata(&p) else {
                continue;
            };
            let mut perms = meta.permissions();
            #[cfg(unix)]
            std::os::unix::fs::PermissionsExt::set_mode(
                &mut perms,
                if meta.is_dir() { 0o755 } else { 0o644 },
            );
            #[cfg(not(unix))]
            perms.set_readonly(false);
            let _ = std::fs::set_permissions(&p, perms);
            if let Ok(entries) = std::fs::read_dir(&p) {
                stack.extend(entries.flatten().map(|e| e.path()));
            }
        }
    }
}

/// Logistic regression behind a scaling transform: `{x1: 3.0, flag: true}` scales to `x1 = 1`,
/// so `z = -0.5 + 1 + 0.5 = 1` (without the transform it would be 3).
fn smartcore_package(d: &Device) -> ArtifactId {
    let (model, transform) = smartcore_parts(d);
    d.package(&model, Some(&transform))
}

/// The model and the transform of [`smartcore_package`].
fn smartcore_parts(d: &Device) -> (Artifact, Artifact) {
    let transform = json!({
        "v": 1, "target": "y",
        "input": [
            {"name": "x1", "type": "float64"},
            {"name": "flag", "type": "bool"},
            {"name": "y", "type": "int64"},
        ],
        "steps": [{"scale": {"params": {"x1": {"offset": 1.0, "scale": 2.0}}}}],
    });
    let columns = transform["input"].clone();
    let transform = d.put(
        Manifest::new(ArtifactKind::Transform, "json")
            .with_io_schema(json!({"input": columns, "output": columns})),
        "transform.json",
        transform.to_string().as_bytes(),
    );
    let model = json!({
        "v": 1, "algorithm": "logistic_regression", "features": ["x1", "flag"],
        "target": "y", "intercept": -0.5, "coefficients": [1.0, 0.5],
        "classes": [0, 1], "threshold": 0.5,
    });
    let manifest = Manifest::new(ArtifactKind::Model, "json")
        .with_flavor("smartcore-logistic")
        .with_io_schema(json!({
            "input": [{"name": "x1", "type": "float64"}, {"name": "flag", "type": "bool"}],
            "output": [{"name": "y", "type": "int64"}],
        }));
    let model = d.put(manifest, "model.json", model.to_string().as_bytes());
    (model, transform)
}

fn smartcore_request() -> Value {
    json!({"x1": 3.0, "flag": true})
}

fn check_smartcore(got: &Value) {
    let p = 1.0 / (1.0 + (-1.0f64).exp());
    assert_eq!(got["prediction"], json!(1), "{got}");
    assert!(
        (got["probability"].as_f64().unwrap() - p).abs() < 1e-9,
        "{got}"
    );
}

const ONNX_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../mallops-std/tests/fixtures/onnx"
);
const ONNX_FEATURES: [&str; 4] = ["temp", "pressure", "humidity", "wind"];

/// The `linear.onnx` fixture, with its first evaluation row and the onnxruntime output.
fn onnx_package(d: &Device) -> (ArtifactId, Value, f64) {
    let dir = Path::new(ONNX_DIR);
    let bytes = std::fs::read(dir.join("linear.onnx")).unwrap();
    let expected: Value =
        serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let linear = &expected["models"]["linear"];
    let input: Vec<Value> = ONNX_FEATURES
        .iter()
        .map(|n| json!({"name": n, "type": "float"}))
        .collect();
    let manifest = Manifest::new(ArtifactKind::Model, "onnx")
        .with_flavor("onnx")
        .with_io_schema(json!({ "input": input }));
    let model = d.put(manifest, "model.onnx", &bytes);
    let row: serde_json::Map<String, Value> = ONNX_FEATURES
        .iter()
        .zip(linear["rows"][0].as_array().unwrap())
        .map(|(n, v)| ((*n).to_owned(), v.clone()))
        .collect();
    let want = linear["outputs_ort"]["variable"][0][0].as_f64().unwrap();
    (d.package(&model, None), Value::Object(row), want)
}

fn check_onnx(got: &Value, want: f64) {
    let got = got["prediction"].as_f64().unwrap();
    assert!((got - want).abs() < 1e-6, "{got} vs {want}");
}

// ---- processes ----

/// Kills and reaps the child on drop, so a failing assert never leaks a server.
struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Reads `r` to its end on a thread (the pipe never fills up), one message per line.
fn lines(r: impl Read + Send + 'static) -> Receiver<String> {
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in BufReader::new(r).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    rx
}

/// The first line of `rx` containing `needle`, within [`WAIT`]; `other` is the process's other
/// stream, shown on failure.
fn wait_line(rx: &Receiver<String>, other: &Receiver<String>, needle: &str) -> String {
    let deadline = Instant::now() + WAIT;
    let mut seen = Vec::new();
    while let Ok(line) = rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        if line.contains(needle) {
            return line;
        }
        seen.push(line);
    }
    let other: Vec<_> = std::iter::from_fn(|| other.recv_timeout(Duration::from_millis(200)).ok())
        .take(100)
        .collect();
    panic!("no line containing {needle:?}; seen: {seen:#?}; other stream: {other:#?}");
}

struct Server {
    #[cfg_attr(not(unix), allow(dead_code))] // read by the SIGHUP test; the drop kills it
    child: Kill,
    out: Receiver<String>,
    err: Receiver<String>,
}

fn spawn(d: &Device, args: &[&str]) -> Server {
    spawn_cmd(d.command(args))
}

fn spawn_cmd(mut cmd: Command) -> Server {
    let mut child = Kill(
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let out = lines(child.0.stdout.take().unwrap());
    let err = lines(child.0.stderr.take().unwrap());
    Server { child, out, err }
}

// ---- HTTP ----

fn http(addr: &str, method: &str, path: &str, body: &str) -> (u16, Value) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut res = String::new();
    s.read_to_string(&mut res).unwrap();
    let (head, body) = res.split_once("\r\n\r\n").unwrap();
    (
        head[9..12].parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}

/// Serves over HTTP, checks `/health` reports `id` and returns the answer to `request`.
fn predict_http(d: &Device, args: &[&str], id: ArtifactId, request: &Value) -> Value {
    let (status, answer) = post_http(d, args, id, request);
    assert_eq!(status, 200, "{answer}");
    answer
}

/// [`predict_http`] with any status.
fn post_http(d: &Device, args: &[&str], id: ArtifactId, request: &Value) -> (u16, Value) {
    let server = spawn(d, args);
    let banner = wait_line(&server.out, &server.err, "serving ");
    let (served, addr) = banner
        .strip_prefix("serving ")
        .and_then(|r| r.split_once(" on http://"))
        .unwrap_or_else(|| panic!("stdout: {banner:?}"));
    assert_eq!(served, id.to_string());
    assert!(addr.starts_with("127.0.0.1:"), "{banner}");
    let (status, health) = http(addr, "GET", "/health", "");
    assert_eq!(status, 200, "{health}");
    assert_eq!(health["package"], json!(id));
    http(addr, "POST", "/predict", &request.to_string())
}

// ---- MQTT ----

/// An in-process MQTT 5 broker on a free loopback port, running until the test process exits.
fn broker() -> u16 {
    // The port is free only until another socket takes it: if the broker cannot bind, retry.
    (0..5)
        .find_map(|_| try_broker())
        .expect("broker not listening")
}

/// `None` if the broker stopped, i.e. it could not serve on its port.
fn try_broker() -> Option<u16> {
    let addr: SocketAddr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let server = rumqttd::ServerSettings {
        name: "edge-e2e".into(),
        listen: addr,
        tls: None,
        next_connection_delay_ms: 1,
        connections: rumqttd::ConnectionSettings {
            connection_timeout_ms: 5_000,
            max_payload_size: 262_144,
            max_inflight_count: 200,
            auth: None,
            external_auth: None,
            dynamic_filters: true,
        },
    };
    let mut broker = rumqttd::Broker::new(rumqttd::Config {
        id: 0,
        router: rumqttd::RouterConfig {
            max_connections: 100,
            max_outgoing_packet_count: 200,
            max_segment_size: 1_048_576,
            max_segment_count: 10,
            ..Default::default()
        },
        v5: Some(HashMap::from([("v5.1".to_owned(), server)])),
        ..Default::default()
    });
    // `start` returns only when the server thread has ended (a bind error is just logged).
    let (stopped_tx, stopped) = channel();
    std::thread::spawn(move || {
        let _ = stopped_tx.send(broker.start().map_err(|e| e.to_string()));
    });
    let deadline = Instant::now() + WAIT;
    while TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_err() {
        assert!(Instant::now() < deadline, "broker not listening on {addr}");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Whoever answered may not be this broker: give a failed bind the time to show up.
    match stopped.recv_timeout(Duration::from_millis(200)) {
        Err(_) => Some(addr.port()),
        Ok(res) => {
            eprintln!("broker on {addr} stopped: {res:?}");
            None
        }
    }
}

/// Serves over MQTT and returns the response published for `request`.
fn predict_mqtt(d: &Device, args: &[&str], id: ArtifactId, request: &Value) -> Value {
    let port = broker();
    d.write_config(&format!(
        "  transport: mqtt\n  mqtt:\n    \
         connection: {{ url: \"mqtt://127.0.0.1:{port}\", client_id: edge-01 }}\n    \
         request_topic: sensors/+/readings\n    response_topic: predictions/{{topic.1}}\n"
    ));
    let server = spawn(d, args);
    let loaded = format!("loaded {id}, connecting to MQTT");
    wait_line(&server.out, &server.err, &loaded);
    wait_line(&server.err, &server.out, "MQTT subscribed");

    d.rt.block_on(async {
        let mut opts = MqttOptions::new("test-client", ("127.0.0.1", port));
        opts.set_clean_start(true);
        let (client, mut events) = AsyncClient::builder(opts).capacity(16).build();
        client
            .subscribe_many([SubscribeFilterInput::new("predictions/#", QoS::AtLeastOnce)])
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                match events.poll().await.unwrap() {
                    Event::Incoming(Packet::SubAck(_)) => client
                        .publish(
                            "sensors/a/readings",
                            request.to_string(),
                            PublishOptions::new(QoS::AtLeastOnce),
                        )
                        .await
                        .unwrap(),
                    Event::Incoming(Packet::Publish(p)) => {
                        assert_eq!(&p.topic[..], b"predictions/a");
                        break serde_json::from_slice(&p.payload).unwrap();
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("no MQTT response")
    })
}

// ---- tests ----

#[test]
fn smartcore_over_http_from_latest_run() {
    let d = Device::new();
    let id = smartcore_package(&d);
    d.set_latest(id);
    check_smartcore(&predict_http(&d, &[], id, &smartcore_request()));
}

#[test]
fn smartcore_over_mqtt_by_package_id() {
    let d = Device::new();
    let id = smartcore_package(&d);
    let got = predict_mqtt(&d, &[&id.to_string()], id, &smartcore_request());
    check_smartcore(&got);
}

#[test]
fn onnx_over_http_by_package_id() {
    let d = Device::new();
    let (id, request, want) = onnx_package(&d);
    check_onnx(&predict_http(&d, &[&id.to_string()], id, &request), want);
}

#[test]
fn onnx_over_mqtt_from_latest_run() {
    let d = Device::new();
    let (id, request, want) = onnx_package(&d);
    d.set_latest(id);
    check_onnx(&predict_mqtt(&d, &[], id, &request), want);
}

#[test]
fn smartcore_graph_over_http() {
    let d = Device::new();
    // Nothing of `serve:` applies to a graph: not the transport and not the host.
    d.write_config("  host: 0.0.0.0\n  transport: mqtt\n");
    let id = d.graph_package();
    let answer = predict_http(
        &d,
        &[&id.to_string(), "--port", "0"],
        id,
        &smartcore_request(),
    );
    check_smartcore(&answer);
    let err = failure(&d, &[&id.to_string(), "--transport", "http"]);
    assert!(err.contains("remove --transport"), "{err}");
    let err = failure(&d, &[&id.to_string(), "--metrics-port", "0"]);
    assert!(err.contains("--metrics-port is not allowed"), "{err}");
}

/// As `the_rules_of_build_check_the_requests` of `mallops-cli`.
#[test]
fn the_rules_of_the_graph_check_the_requests() {
    let d = Device::new();
    let (model, transform) = smartcore_parts(&d);
    let rules = json!({
        "v": 1,
        "config": {"checks": {"x1": {"min": 0, "max": 100, "max_null_fraction": 0}}},
        "columns": transform.manifest().io_schema.as_ref().unwrap()["input"],
    });
    let rules = d.put(
        Manifest::new(ArtifactKind::Transform, "json").with_flavor("mallops-rules"),
        "rules.json",
        rules.to_string().as_bytes(),
    );
    let nodes = json!({
        "http": {"use": "std/source.http", "in": {}, "with": {}},
        "validate": {"use": "std/validate.tabular", "in": {"data": "http.rows"}},
        "features": {"use": "std/preprocess.tabular", "in": {"data": "validate.rows"}},
        "model": {"use": "std/train.smartcore", "in": {"data": "features.rows"}},
        "out": {"use": "std/sink.reply", "in": {"data": "model.rows"}, "with": {}},
    });
    let inputs = Inputs::new()
        .with("step.validate", rules)
        .with("step.features", transform)
        .with("step.model", model);
    let id = d.build("std/inference", json!({ "nodes": nodes }), inputs);

    let args = [&*id.to_string(), "--port", "0"];
    let good = smartcore_request();
    check_smartcore(&predict_http(&d, &args, id, &good));
    let request = json!([good, {"x1": -500, "flag": true}]);
    let (status, answer) = post_http(&d, &args, id, &request);
    assert_eq!(status, 400, "{answer}");
    let error = "row 1 refused by `validate`: checks.x1.min: check failed";
    let want = json!({"error": error, "node": "validate", "index": 1});
    assert_eq!(answer, want);
}

#[test]
fn a_graph_that_uses_this_machine_is_refused_before_secrets_and_ports() {
    let d = Device::new();
    // Only the manifest: the source is one that no build runs, to see what comes after the check.
    let summary = json!({
        "source": "std/source.other", "sinks": ["std/sink.reply"], "flavors": [], "code": [],
        "env": ["BROKER_URL"], "secrets": ["MQTT_PASSWORD"], "connections": [], "tls_files": [],
    });
    let manifest = Manifest::new(ArtifactKind::Package, "dir")
        .with_flavor("mallops-graph")
        .with_metadata_entry("inference", summary);
    let id = d.put(manifest, "x", b"x").id().to_string();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let args = [&id, "--port", &port, "--auth-token-secret", "NOT_SET"];

    let err = failure(&d, &args);
    assert!(err.contains("env: BROKER_URL"), "{err}");
    assert!(err.contains("secrets: MQTT_PASSWORD"), "{err}");
    assert!(err.contains("--trust-package-io"), "{err}");
    assert!(!err.contains("NOT_SET") && !err.contains("bind"), "{err}");

    let err = failure(&d, &[&args[..], &["--trust-package-io"]].concat());
    assert!(
        err.contains("this build cannot run `std/source.other`"),
        "{err}"
    );
}

#[test]
fn a_package_not_in_the_store_fails_before_the_port_is_opened() {
    let d = Device::new();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let id = "a".repeat(64);
    let err = failure(&d, &[&id, "--port", &port]);
    assert!(err.contains("not found") && !err.contains("bind"), "{err}");
}

#[test]
fn a_file_with_sections_needs_only_the_store_path() {
    let d = Device::new();
    let id = d.graph_package();
    let write = |yaml: &str| std::fs::write(d.dir.path().join("mallops.yaml"), yaml).unwrap();
    let rest = "version: 1\nname: edge-e2e\nstore: { path: \"${env:EDGE_STORE}\" }\n\
                lineage: [ { sink: openlineage, with: { url: \"${env:EDGE_UNSET}\" } } ]\n\
                blocks: { raw: { use: std/ingest.csv, with: { path: \"${env:EDGE_UNSET}\" } } }\n";
    write(&format!("{rest}build: {{ raw: {{}} }}\ninference: {{}}\n"));
    let start = |args: &[&str]| {
        let mut cmd = d.command(args);
        cmd.env("EDGE_STORE", "store");
        spawn_cmd(cmd)
    };
    let server = start(&[&id.to_string(), "--port", "0"]);
    wait_line(&server.out, &server.err, "serving ");
    drop(server);

    // The form of 0.2 resolves everything, as before.
    write(&format!("{rest}serve: {{ package: package.package }}\n"));
    let server = start(&[&id.to_string()]);
    wait_line(
        &server.err,
        &server.out,
        "missing environment variable `EDGE_UNSET`",
    );

    write("version: 1\nname: edge-e2e\nblocks: {}\ninference: {}\nserve: { package: a.b }\n");
    let err = failure(&d, &[&id.to_string()]);
    assert!(err.contains("error: serve: cannot be used with"), "{err}");
}

/// Asserts exit code 1 and returns stderr.
fn failure(d: &Device, args: &[&str]) -> String {
    let out = d.run(args);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    stderr
}

#[test]
fn missing_store_is_an_error_and_is_not_created() {
    let d = Device::new();
    let yaml = "version: 1\nname: edge-e2e\nblocks: {}\nstore: { path: absent }\n\
                serve: { package: package.package }\n";
    std::fs::write(d.dir.path().join("mallops.yaml"), yaml).unwrap();
    let err = failure(&d, &[]);
    assert!(err.contains("error: store not found: "), "{err}");
    assert!(!d.dir.path().join("absent").exists());
}

#[test]
fn non_local_store_is_refused() {
    let d = Device::new();
    let yaml = "version: 1\nname: edge-e2e\nblocks: {}\nstore: { kind: memory }\n\
                serve: { package: package.package }\n";
    std::fs::write(d.dir.path().join("mallops.yaml"), yaml).unwrap();
    let err = failure(&d, &[]);
    assert!(
        err.contains("error: store kind `memory` is not supported by mallops-edge: only `local`"),
        "{err}"
    );
}

#[test]
fn missing_latest_run_does_not_advise_mallops_run() {
    let d = Device::new();
    let err = failure(&d, &[]);
    assert!(
        err.contains("error: no successful run in this store: copy the store"),
        "{err}"
    );
    assert!(!err.contains("mallops run"), "{err}");
}

#[test]
fn code_executing_flavor_is_refused() {
    let d = Device::new();
    let manifest = Manifest::new(ArtifactKind::Model, "pickle").with_flavor("sklearn-pickle");
    let model = d.put(manifest, "model.pkl", b"not a pickle");
    let id = d.package(&model, None);
    let err = failure(&d, &[&id.to_string()]);
    // The edge build has no predictor for it; a workspace build with `--all-features` unifies
    // `predict-external` in, and the trust gate refuses it instead.
    assert!(
        err.contains("no predictor for flavor `sklearn-pickle`")
            || err.contains("flavor `sklearn-pickle` executes code"),
        "{err}"
    );
}

#[cfg(not(feature = "serve-grpc"))]
#[test]
fn grpc_transport_is_refused() {
    let d = Device::new();
    d.write_config("  transport: grpc\n");
    let err = failure(&d, &[]);
    assert!(
        err.contains("error: transport `grpc` is not available"),
        "{err}"
    );
}

const KEY: &str = include_str!("../../mallops-std/tests/fixtures/signing/a.pem");
const PUBLIC_KEY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../mallops-std/tests/fixtures/signing/a.pub.pem"
);

fn sign(d: &Device, id: ArtifactId) {
    d.rt.block_on(mallops_std::signing::sign(
        &*d.store,
        &id,
        &Secret::new(KEY),
    ))
    .unwrap();
}

#[test]
fn require_signature_serves_only_signed_packages() {
    let d = Device::new();
    let id = smartcore_package(&d);
    d.set_latest(id);
    let args = ["--require-signature", PUBLIC_KEY];
    let err = failure(&d, &args);
    assert!(err.contains("is not signed by a trusted key"), "{err}");

    sign(&d, id);
    check_smartcore(&predict_http(&d, &args, id, &smartcore_request()));
}

#[cfg(unix)]
#[test]
fn sighup_keeps_the_old_package_when_the_new_one_is_unsigned() {
    let d = Device::new();
    let id = smartcore_package(&d);
    sign(&d, id);
    d.set_latest(id);
    let server = spawn(&d, &["--require-signature", PUBLIC_KEY]);
    let banner = wait_line(&server.out, &server.err, "serving ");
    let addr = banner.split_once(" on http://").unwrap().1;

    let (unsigned, _, _) = onnx_package(&d);
    d.set_latest(unsigned);
    let status = Command::new("kill")
        .args(["-HUP", &server.child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    wait_line(&server.err, &server.out, "swap failed, still serving");
    let (status, health) = http(addr, "GET", "/health", "");
    assert_eq!(status, 200, "{health}");
    assert_eq!(health["package"], json!(id));
}
