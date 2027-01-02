# `mallops serve`

<!-- md:feature serve-http -->
<!-- md:feature serve-grpc -->
<!-- md:feature serve-mqtt -->
<!-- md:feature serve-on-drift -->

Serves a `package` built by `mallops run` ([`std/package`](package.md), or the
[`inference` graph](#inference-graph) <!-- md:since 0.3.0 -->) over HTTP/JSON, gRPC <!-- md:since 0.2.0 -->, or MQTT 5 <!-- md:since 0.3.0 -->.
It is a long-running process, not a pipeline block. To start it as the last step of a pipeline, use the
[`std/deploy.local` and `std/deploy.docker`](deploy.md) blocks.

```bash
mallops serve                          # package from the last successful run (needs `serve:` or `inference:` in mallops.yaml)
mallops serve model:churn@production   # package from the model registry
mallops serve <PACKAGE_ID>             # a specific package
```

## Options

Command-line flags override the `serve:` section of `mallops.yaml`, which overrides the defaults.

| Flag | `serve:` key | Default | Meaning |
|---|---|---|---|
| `--transport http\|grpc\|mqtt` <!-- md:since 0.2.0 --> | `transport` | `http` | protocol (one per process; `mqtt` <!-- md:since 0.3.0 -->); an error with a [graph](#inference-graph), which has its own source |
| `--host` | `host` | `127.0.0.1` | bind address (with `mqtt`, applies only to `--metrics-port`) |
| `--port` | `port` | `8080` | bind port (`0` = any free port); an error with `mqtt` |
| | `mqtt` <!-- md:since 0.3.0 --> | none | MQTT 5 broker and topic settings (required with `transport: mqtt`, see [MQTT](#mqtt)) |
| `--auth-token-secret NAME` | | none | require `Authorization: Bearer <token>`; the token is read from `MALLOPS_SECRET_NAME` (with `mqtt`, requires `--metrics-port` and protects `/metrics` and `/monitor`) |
| `--trust-unsafe-flavors` | | off | allow the package to run its own code: models that run code when loaded (pickle) and the script nodes of a graph |
| `--trust-package-io` <!-- md:since 0.3.0 --> | | off | allow a [graph](#permissions) that uses variables, secrets, connections or TLS files of this machine, also without a signature |
| `--require-signature FILE` <!-- md:since 0.3.0 --> | | off | load only packages signed by one of the public keys in `FILE` (see [Signing](package.md#signing)) |
| `--max-body-bytes` | | 10 MiB | largest request |
| `--timeout` | | 30 s | per-request timeout |
| `--max-concurrency` | | 64 | requests processed at once |
| `--max-batch-size` <!-- md:since 0.2.0 --> | | 1 (off) | merge concurrent requests into one prediction call, up to N rows |
| `--max-batch-delay-ms` <!-- md:since 0.2.0 --> | | 5 | how long to wait to fill a batch; must be below `--timeout` |
| `--metrics-port PORT` <!-- md:since 0.3.0 --> | | none | with `--transport grpc` or `mqtt`, or a [graph](#inference-graph) with `std/source.grpc`: serve `GET /metrics` and `GET /monitor` over HTTP on this port (`0` = any free port); an error with `http` |
| `--on-drift URL` <!-- md:since 0.3.0 --> | | none | `POST` to this URL when an input column starts drifting ([Input drift](#input-drift)) |
| `--on-drift-token-secret NAME` <!-- md:since 0.3.0 --> | | none | send `Authorization: Bearer <token>` with it; the token is read from `MALLOPS_SECRET_NAME` |

`-f` / `--file` (default `mallops.yaml`) selects the pipeline file, which is always needed to find the store.
The store must be persistent: `memory` is refused. Logs go to stderr at `INFO` (`-v` for `DEBUG`).

<!-- md:since 0.3.0 --> With `build` or `inference` in the file, `serve` resolves only the `${env:…}` of `store.path`
and does not validate the file (use [`mallops validate`](cli.md#mallops-validate)), so the pipeline file also works on
a machine without the variables and data of the training. `serve:` in such a file is an error. A file without the
sections is read as before: every variable must be set, and `mallops serve` validates it.

**Package sources:**

- **No argument**: the package of the last [successful run](cli.md#mallops-run) of this pipeline (`serve.package`, or
  `inference.package` <!-- md:since 0.3.0 --> with the `inference` section).
  Fails with `no successful run: run mallops run first` if there is none.
- **`model:<name>@<version|stage>`** <!-- md:since 0.2.0 -->: a version number (`model:churn@2`) or a stage
  (`staging`, `production`, `archived`) from the [model registry](models.md). Needs no `serve:` section.
- **`PACKAGE_ID`**: that exact artifact.

## Inference graph

<!-- md:since 0.3.0 -->

A [package of the `inference` section](package.md#package-of-the-inference-section) holds the whole graph: each request
goes through its nodes, and the answer is what reaches the reply.

```bash
mallops run
mallops serve
curl -s http://127.0.0.1:8080/predict -H 'Content-Type: application/json' -d '[{"x1": 1.5, "x2": -0.5}, {"x1": 1.0}]'
# {"error":"row 1 refused by `features`: missing column 'x2'","node":"features","index":1}
```

The source of the package decides the protocol: `std/source.http` or `std/source.grpc`. For gRPC, change the source
and run the pipeline again:

```yaml
blocks:
  api: { use: std/source.grpc }
  reply: { use: std/sink.reply }
```

```bash
mallops run
mallops serve --metrics-port 9090
# serving <artifact-id> on grpc://127.0.0.1:8080
# metrics on http://127.0.0.1:9090/metrics
```

Call it as described in [gRPC](#grpc). Predictions, health, authentication, metrics and [hot swap](#reload-a-graph) work
as for other packages. What differs:

| | With a graph |
|---|---|
| `--transport` | an error: ``the package has its own source (`std/source.grpc`): remove --transport`` |
| `--metrics-port` | only with `std/source.grpc`; over HTTP, `/metrics` is on the main port |
| `serve:` in `mallops.yaml` | does not apply; use `--host` and `--port` |
| `400` | also has `node`, the node that refused, and `index`, the row from 0, if a single row is refused |
| `--timeout` | `504`; the node running finishes, the next ones do not start |
| `--max-batch-size` above 1 | only with exactly one model node, else the package fails to load |
| `GET /monitor` | `{"package":"<artifact-id>","nodes":{"<id>":{"window":…,"rows":…,"columns":{…}}}}` (`"nodes":{}` without monitors); `--on-drift` sends nothing with a graph yet |
| `--require-signature` | the package is refused: it [cannot be signed](package.md#signing) yet |

The graph can hold preprocessing, models, rules, monitors ([`std/monitor.profile`](profile.md)) and scripts
([`std/external`](external.md#inference-protocol)): a row that breaks a
[`std/validate.tabular` rule](validate.md#on-live-requests) or is refused by a script gets a `400`. Each monitor node
keeps its own windows and counters for the profile columns that reach it (logs carry `node`, never values; refused,
failed and timed-out requests are not counted, nor are `null` rows from a script).

### Script nodes

<!-- md:since 0.3.0 -->

Each `std/external` node in `inference` runs as one long-lived child process, started when the package loads and
handling one request at a time.

- **Permissions:** pass `--trust-unsafe-flavors` (a signature is not enough). If the script declares `env`, `secrets`
  or `${env:…}` in `command`, also pass `--trust-package-io` (or `--require-signature`). Every declared variable and
  secret must be set at startup, or the server refuses to start before launching any process.
- **Working directory:** each script runs in its own temporary folder (outside the verified package copy) containing
  executable `files/`, read-only `state/` (created empty if missing) and `config.json` (`phase: "inference"`,
  `run_id: null`, `input_columns`).
- **Missing columns and `target`:** if a request is missing a required column (`with.columns`, or the columns seen in
  `build`), the server returns `400` (`node` and `index`) before calling the script. The `target` column is stripped if
  present.
- **Not-ready rows (`null`):** a script may answer `null` for a row when it does not have enough history yet. Downstream
  nodes do not receive that row (and a multi-input node skips it if any input is `null`), `std/sink.reply` returns
  `null` in its position with status `200`, and `mallops_serve_not_ready_total{node}` counts it when the request
  succeeds.
- **Timeouts and restarts:** hitting `--timeout` returns `504` while the script finishes its current reply (which is
  discarded); a request that expires while queued never reaches the script. Only `request_timeout_secs`, a crash or an
  invalid reply kills the process; the next request starts a fresh one with empty memory.
- **Errors and logs:** `reject` returns `400` (`{"error", "node", "index"}`) to the client and is not logged. `error`
  returns `500` (`{"error": "<node>: <text>", "node": "<node>"}`) to the client and is not logged. A crash, invalid
  reply or `request_timeout_secs` timeout returns a generic `500` (`{"error": "prediction failed"}`) to the client; on a
  crash, the server logs the last 4 KiB of stderr with secret values masked as `***`.
- **Edge builds:** `mallops-edge serve` does not run `std/external` nodes and exits at startup with
  ``this build cannot run `std/external` ``.

### Permissions

A package can ask for things of the machine that serves it. By default it gets nothing:

| The package has | It starts only with |
|---|---|
| its own code: script nodes, or a model that runs code when loaded | `--trust-unsafe-flavors`; a signature is not enough |
| variables, secrets, connections or TLS files of this machine | `--trust-package-io`, or `--require-signature FILE` and a valid signature |
| both | both of the above |
| neither | no option |

The error lists everything that is missing, by name:

```text
error: config error: package <artifact-id> uses the environment of this machine, which is not allowed by default:
  env: BROKER_URL
  secrets: MQTT_PASSWORD
  connections: ${env:BROKER_URL} (mqtt), ${env:BROKER_URL} (out)
Sign it and use --require-signature, or pass --trust-package-io.
```

For code, it says `runs its own code` and `Pass --trust-unsafe-flavors: a signature is not enough.`

The check happens before the package is downloaded, before any secret is read and before any port is opened, and again
at every reload. Read the names before you allow them: they come from whoever built the package.

Graph packages [cannot be signed](package.md#signing) yet, so today only `--trust-package-io` allows the second row.
`mallops-edge serve` does not run `std/external` nodes and exits at startup if the graph contains one.

### Reload a graph

`SIGHUP` changes only what happens between the source and the reply. It is refused, and the old package stays in
service, when the new package needs a restart:

| Refused if the new package | Log says |
|---|---|
| is a graph and the old one is not, or the reverse | ``only one of the two is made from the section `inference` `` |
| has another source or sink: name, `use` or `with` | `its source or its sinks are different` |
| uses variables, secrets, connections or TLS files that the old one does not | `it also uses` and the names |
| does not have exactly one model, with `--max-batch-size` above 1 | `--max-batch-size above 1 needs exactly one` |

The warning starts with `package <artifact-id> cannot replace the one in service, restart the server to serve it`.
The [permissions](#permissions) are checked too.

## HTTP API

| Endpoint | Purpose | Auth |
|---|---|---|
| `POST /predict` | predictions | if `--auth-token-secret` is set |
| `GET /health` | liveness: `200` as soon as the process is up | never |
| `GET /ready` <!-- md:since 0.2.0 --> | readiness: `503` while the model loads, then `200` | never |
| `GET /metrics` <!-- md:since 0.3.0 --> | Prometheus metrics (see [Metrics](#metrics)) | if `--auth-token-secret` is set |
| `GET /monitor` <!-- md:since 0.3.0 --> | input drift (see [Input drift](#input-drift)) | if `--auth-token-secret` is set |

### `POST /predict`

Send one JSON object, or an array of objects for a batch (answers keep the same order):

```bash
curl -s http://127.0.0.1:8080/predict -H 'Content-Type: application/json' \
  -d '[{"age": 42, "tenure": 12}, {"age": 25, "tenure": 2}]'
# [{"prediction": 1, "probability": 0.87}, {"prediction": 0, "probability": 0.14}]
```

Send raw feature values: if the package contains a preprocessing transform, it is applied first.

| Status | When |
|---|---|
| `200` | success (`[]` for an empty array) |
| `400` | invalid JSON, wrong shape, or values refused by the transform, validation rules or a script (with a [graph](#inference-graph), also `node` and `index`) |
| `401` | missing or wrong bearer token |
| `413` | body larger than `--max-body-bytes` |
| `500` | model or script failure (`{"error":"prediction failed"}`, details only in the server log; a script `error` reply returns `{"error":"<node>: <text>","node":"<node>"}` and is not logged) |
| `503` | too many requests at once, or the model is still loading |
| `504` | `--timeout` exceeded |

Errors are always JSON `{"error": "..."}`.

### `GET /health` and `GET /ready`

```json
{"status": "ok", "package": "<artifact-id>", "flavor": "smartcore-logistic", "pid": 12345}
{"status": "ready", "package": "<artifact-id>", "flavor": "smartcore-logistic"}
```

The server listens **before** the model is loaded: during loading `/health` answers with `"package": null` and
`/ready` with `503 {"status":"loading"}` <!-- md:changed 0.2.0 -->. `pid` <!-- md:since 0.2.0 --> lets the deploy blocks
check they are talking to the process they started.

### Dynamic batching

<!-- md:since 0.2.0 -->

With `--max-batch-size N` (N > 1), concurrent requests are merged into one model call of up to N rows, sent when full
or after `--max-batch-delay-ms`. It raises throughput for models that are faster on batches. Each caller still gets
its own answer and its own errors; a request larger than N rows runs alone.

## gRPC

<!-- md:since 0.2.0 -->

`--transport grpc` serves the same predictions over gRPC, with the same options, authentication and hot swap. A
[graph](#inference-graph) does it with the source `std/source.grpc` <!-- md:since 0.3.0 --> instead of the flag.

- **Service**: `mallops.v1.Predictor/Predict`, defined in
  [`proto/mallops/v1/predictor.proto`](https://github.com/bighands2304/mallops/blob/dev/proto/mallops/v1/predictor.proto).
  Request and response have a single field `bytes json`, holding the same JSON as `POST /predict`.
- **Health**: the standard `grpc.health.v1.Health` service, `NOT_SERVING` while loading, then `SERVING`,
  under three names: `""`, `mallops.v1.Predictor`, and `mallops.pid.<pid>` <!-- md:since 0.3.0 -->
  (lets the [deploy blocks](deploy.md) recognize the server they started).
- **Errors**: `INVALID_ARGUMENT` (400), `UNAUTHENTICATED` (401), `OUT_OF_RANGE` (413), `UNAVAILABLE` (503),
  `DEADLINE_EXCEEDED` (504), `INTERNAL` (500).

There is no server reflection, so pass the `.proto` file. In `grpcurl`, `bytes` fields are base64:

```bash
PAYLOAD=$(printf '{"age": 42, "tenure": 12}' | base64)
grpcurl -plaintext -import-path proto -proto mallops/v1/predictor.proto \
  -d "{\"json\": \"${PAYLOAD}\"}" 127.0.0.1:8080 mallops.v1.Predictor/Predict

grpc_health_probe -addr=127.0.0.1:8080
```

gRPC clients usually refuse responses over 4 MiB: raise the client limit for large batches (`grpcurl -max-msg-sz`).

## MQTT

<!-- md:since 0.3.0 -->
<!-- md:feature serve-mqtt -->

`--transport mqtt` (or `serve.transport: mqtt`) subscribes to an MQTT 5 topic for inference requests, runs the same
predictions and hot swap as HTTP, and publishes answers back to the broker. No HTTP serving port is opened; configure
MQTT in `mallops.yaml`:

```yaml
serve:
  package: pkg.package
  transport: mqtt
  mqtt:
    connection:
      url: mqtts://broker.local:8883
      client_id: edge-01
      username: edge
      password_secret: MQTT_PASSWORD          # MALLOPS_SECRET_MQTT_PASSWORD="…"
    request_topic: sensors/+/readings
    response_topic: predictions/{topic.1}     # omit to use the request's MQTT 5 response topic
    error_topic: predictions/{topic.1}/error  # default: {response_topic}/error
    drift_topic: monitoring/drift             # optional
    qos: 1                                    # 0 or 1 (outbound only; requests are always QoS 1)
```

`${env:…}` is interpolated in `serve.mqtt` strings; secrets are referenced by name in `password_secret` and
`connection.tls.key_secret`.

### `serve.mqtt` options

| Field | Default | Meaning |
|---|---|---|
| `connection` | required | broker connection settings — same fields as [`std/ingest.mqtt`](ingest.md#connection) (`url`, `client_id`, `keep_alive_secs`, `session_expiry_secs`, `username`, `password_secret`, `tls`) |
| `request_topic` | required | MQTT topic filter subscribed for requests (supports `+`, `#`, and `$share/<group>/…`) |
| `response_topic` | none | response topic or template; when omitted, each request must carry an MQTT 5 response topic |
| `error_topic` | `{response_topic}/error` | topic or template for failed requests; required when `response_topic` is omitted |
| `drift_topic` | none | optional topic for online input drift events (no placeholders) |
| `qos` | `1` | outbound QoS for predictions and errors: `0` or `1` |

### Topics, payloads, and correlation

- **Topic templates:** `{topic.N}` expands to the 0-based level of the request topic (for `$share/<group>/…` filters,
  levels are counted on the underlying filter). Only levels guaranteed by `request_topic` are allowed; no other
  placeholder syntax is accepted. `response_topic`, `error_topic`, and `drift_topic` must not match `request_topic`.
- **Payloads and errors:** request and response bodies use the same JSON as `POST /predict`. Errors are published to
  `error_topic` as `{"error": "...", "status": <code>}` with status `400` (bad input), `413` (over `--max-body-bytes`),
  `500` (prediction failed or response larger than the broker's maximum packet size), or `504` (`--timeout` exceeded).
  A requester-chosen response topic that is missing, invalid (empty, wildcards, NUL, or over 65 535 bytes), rejected by
  the broker, or matches `request_topic` also routes to `error_topic`. If the rendered `error_topic` is itself invalid
  or the error still exceeds the broker's maximum packet size without properties, the server logs a warning without the
  topic, counts the error in metrics, acknowledges the request, and continues.
- **Topics rejected by the broker** (for example by its ACL): if a configured topic without placeholders is rejected,
  the server exits with an error and leaves the request unacknowledged. With `{topic.N}` the publisher chooses part of
  the topic, so the server reports status `400` on `error_topic` (or only logs a warning if that topic has placeholders
  and is rejected too), acknowledges the request, and continues: that prediction is lost.
- **Correlation:** if the request carries MQTT 5 `correlation_data`, it is copied to the response or error. Otherwise,
  user properties `request_topic` and `request_packet_id` are attached. `request_packet_id` is not a deduplication key;
  send `correlation_data` if you need to dedupe.
- **Drift events:** when `drift_topic` is set, each drift transition publishes
  `{"source":"mallops-serve","status":"firing"|"resolved","package":"<id>","column":"<col>","out":<float>,"consecutive":<int>}`
  (never request values). Publishing is best-effort and never delays predictions.

### Delivery, reconnection, and shutdown

- **At-least-once delivery:** the server subscribes at QoS 1 with a persistent session once the package is loaded, and
  acknowledges a request only after its response or error is published (`PUBACK` at QoS 1, or flush at QoS 0).
  Duplicates are possible after disconnects or restarts — dedupe with `correlation_data`.
- **Reconnection:** failing the initial connection exits with an error. Later drops reconnect with backoff up to 30 s
  and re-subscribe; five consecutive drops with work in flight and no progress in between (a broker `PUBACK` or a
  completed request) exit with an error.
- **Shutdown:** on `Ctrl-C` or `SIGTERM`, the server stops accepting new requests (leaving them unacknowledged on the
  broker), finishes running ones (up to 30 s), publishes and acknowledges them, and disconnects.

### MQTT limits

- **One `client_id` per server:** do not share `client_id` with another server or MQTT block.
- **MQTT 5 required:** the broker must support MQTT 5.
- **Packet size limits:** messages larger than the advertised limit (`--max-body-bytes` + 64 KiB) are dropped by the
  broker before delivery. Responses larger than the broker's maximum packet size produce a `500` on `error_topic` (or are
  logged without the topic, counted as errors, and acknowledged if the error itself cannot be delivered).
- **In-flight QoS 0 cap:** when `max(--max-concurrency, 128)` requests are already in flight, additional incoming QoS 0
  requests are dropped (QoS 1 requests remain bounded by `receive_maximum`).
- **No ordering guarantee:** responses may arrive in a different order than requests.

## Metrics

<!-- md:since 0.3.0 -->

`GET /metrics` returns the [Prometheus text format](https://prometheus.io/docs/instrumenting/exposition_formats/)
(0.0.4, `text/plain; version=0.0.4`). It needs the same `Authorization: Bearer` token as `/predict` when
`--auth-token-secret` is set (`401` with `WWW-Authenticate: Bearer` otherwise); `/health` and `/ready` stay open. A scrape
is not counted as a `/predict` request and takes no concurrency slot. Over gRPC or MQTT there is no HTTP serving port, so pass
`--metrics-port PORT`: a second listener (same host, same token, same shutdown) serves only `/metrics` and `/monitor`, and the
startup prints `metrics on http://<addr>/metrics`.

```yaml
scrape_configs:
  - job_name: mallops
    static_configs:
      - targets: ["127.0.0.1:8080"]   # with gRPC or MQTT: the --metrics-port address
    authorization:                    # only with --auth-token-secret
      type: Bearer
      credentials_file: /etc/prometheus/mallops-token
```

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `mallops_serve_requests_total` | counter | `route`, `status` | requests by route (`/predict` on HTTP, `Predict` on gRPC, `mqtt` on MQTT) and status (HTTP code, gRPC code name such as `Ok` / `InvalidArgument`, or MQTT status `200`/`400`/`413`/`500`/`504`) |
| `mallops_serve_request_duration_seconds` | histogram | | request duration; buckets 0.001 to 10 s |
| `mallops_serve_requests_in_flight` | gauge | | requests being served |
| `mallops_serve_batch_size` | histogram | | rows per predictor call; only with `--max-batch-size` above 1 |
| `mallops_serve_package_info` | gauge | `package`, `flavor` | always `1`, only for the package being served |
| `mallops_serve_swaps_total` | counter | `result` (`ok`, `error`) | package loads and hot swaps; a swap to the package already served is not counted |
| `mallops_serve_not_ready_total` <!-- md:since 0.3.0 --> | counter | `node` | rows answered `null` (not ready) by a script node in accepted requests |

Labels come from closed sets (plus the package id and flavor): never feature values, predictions, bodies or headers.
Requests rejected before they run (`401`, `503`) are counted too. Not counted: on gRPC, calls that tonic rejects before
the handler (`OUT_OF_RANGE` for an oversized message, the client's `grpc-timeout`), and any request whose client
disconnects before the response (the access logs skip them too). Keep this in mind when computing error rates. `mallops_serve_swaps_total` counts only swaps that reached the load: a
`SIGHUP` that fails earlier (the model, stage or `latest.json` cannot be resolved) only prints a warning on stderr.
`/metrics` answers `200` even when all concurrency slots are busy. At shutdown, a scrape still in progress on the
`--metrics-port` listener may be cut.

## Input drift

<!-- md:since 0.3.0 -->

The server can check that incoming data, preprocessed features, and predictions still look like the distributions seen
during training. Place [`std/monitor.profile`](profile.md) at any point of `inference` — once or multiple times — or
bundle one through [`std/package`](package.md):

```yaml
blocks:
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  watch_raw: { use: std/monitor.profile, with: { columns: [age, monthly_spend] } }
  features: { use: std/preprocess.tabular, with: { target: churned, steps: [ … ] } }
  watch_feat: { use: std/monitor.profile, with: { input: features } }
  model: { use: std/train.smartcore, with: { algorithm: logistic_regression, target: churned } }
  eval: { use: std/evaluate.classification, with: {} }
  watch_pred: { use: std/monitor.profile }
  http: { use: std/source.http }
  out: { use: std/sink.reply }
build:
  raw: {}
  watch_raw: { data: raw.dataset }
  features: { data: raw.dataset }
  watch_feat: { data: features.train }
  model: { train: features.train }
  eval: { model: model.model, test: features.test }
  watch_pred: { data: eval.predictions }
inference:
  http: {}
  watch_raw: { data: http.rows }
  features: { data: watch_raw.rows }
  watch_feat: { data: features.rows }
  model: { data: watch_feat.rows }
  watch_pred: { data: model.rows }
  out: { data: watch_pred.rows }
```

Each monitor counts the accepted rows that reach it in consecutive windows of `window` rows. In each window, a column
is out of range when more than `max_out` of the rows are outside the bounds of the profile. After `consecutive` such
windows in a row the column is **drifting**; the first window back in range ends it. Both changes are logged at `WARN`
(`input drift detected`, `input drift recovered`) with the package, the node (in an [inference graph](#inference-graph)),
the column, the share of the last window and the number of windows, never the values. One request logs at most one
change per column.

`GET /monitor` shows the current state by monitor node:

```json
{
  "package": "<artifact-id>",
  "nodes": {
    "watch_raw": {
      "window": 100,
      "rows": 37,
      "columns": {
        "age": { "out": 0.02, "missing": 0.0, "consecutive": 0, "drifting": false }
      }
    }
  }
}
```

`rows` counts the rows of the window being filled. `out` and `missing` are the shares of the last full window, `null`
before the first one. `nodes` is `{}` when the package has no monitors (for a `std/package` bundle with a profile, the
node is `"profile"`). It answers `503` while the package loads.

### Act on drift

<!-- md:since 0.3.0 -->

`--on-drift` reports drift to another system, for example to
[retrain the pipeline](../guides/pipeline-yaml.md#alerts):

```bash
mallops serve --on-drift http://127.0.0.1:7700/v1/triggers/alert --on-drift-token-secret API_TOKEN
```

The URL receives:

```json
{ "source": "mallops-serve", "status": "firing", "package": "<artifact-id>", "columns": ["age"] }
```

- It is sent when a column **starts** drifting, as set by `window`, `max_out` and `consecutive` of the
  [profile](profile.md#with): a few isolated values are not enough. One request sends at most one `POST`.
- Nothing is sent while the column stays drifting, or when it recovers.
- It never delays `/predict`: 5 s timeout, no retry, redirects not followed. A failure only logs a warning.
- A URL with a token must be `https`, or `http` on a loopback host. It cannot contain a user, a query or a fragment.
  An invalid one stops the startup.
- It works with `--transport grpc` and `--transport mqtt` too. On MQTT, you can also set `serve.mqtt.drift_topic` to
  publish both `firing` and `resolved` events to the broker. With an [inference graph](#inference-graph), `--on-drift`
  sends nothing yet.
- The [deploy blocks](deploy.md) do not set it: start `mallops serve` yourself to use it.

### Limits

- In an inference graph, each monitor counts only the profile columns that reach that node (after a source, those in
  `io_schema.input`, or all if empty; after a script with undeclared outputs, all profile columns); for a `std/package`
  bundle, only columns that are package inputs.
- A missing, `null` or non-number value counts in `missing`, not as out of range.
- Rejected requests (`400`) are not counted. In an inference graph, failed (`500`) and timed-out (`504`) requests are
  not counted either; in a `std/package` bundle, accepted rows are counted before the predictor runs. A package swap
  starts again from zero.
- Detection needs at least `window × consecutive` rows.
- A feature whose values all stay inside the bounds is not flagged, even if it varies less than before or is stuck on
  one value.
- Windows per key and checks on the quality of the predictions are not available yet.
- Older versions of mallops refuse packages that contain a profile.

## Updating the model without downtime

On Unix, `SIGHUP` reloads the package **without dropping requests**:

```bash
mallops run          # new package (only a fully successful run replaces the served one)
kill -HUP <pid>      # switch to it
```

With `model:<name>@<stage>`, `SIGHUP` looks the stage up again, so a promotion or a rollback is two commands:

```bash
mallops models promote churn 2 production
kill -HUP <pid>
```

- Requests in flight finish on the old model; new ones use the new model.
- If the new package fails to load or is refused (e.g. a pickle without `--trust-unsafe-flavors`), the server
  keeps serving the old one and logs a warning.
- Started with an explicit `PACKAGE_ID`, the server ignores `SIGHUP`.
- <!-- md:since 0.3.0 --> Some changes of an [inference graph](#reload-a-graph) need a restart.
- `SIGHUP` reloads, so closing the terminal does not stop the server: stop it with `Ctrl-C` or `SIGTERM`.
- On Windows there is no `SIGHUP`: restart the process.

On shutdown, requests in progress are completed (waiting at most 30 s) before exit.

## Security

- **Authentication**: with `--auth-token-secret NAME` every HTTP or gRPC prediction needs `Authorization: Bearer <token>`
  (gRPC: `authorization` metadata). Health endpoints stay open for probes. Over MQTT, clients are authenticated and
  authorized by the broker (ACLs decide who may publish to `request_topic` or subscribe to responses); `--auth-token-secret`
  requires `--metrics-port` and protects `/metrics` and `/monitor`.
- **MQTT response topics**: when `serve.mqtt.response_topic` is omitted, each requester chooses the topic the server
  publishes to. Prefer a fixed `response_topic` (or template) unless broker ACLs restrict where clients can route replies.
- **Bind address**: the default `127.0.0.1` is reachable only locally. If you bind `0.0.0.0`, enable authentication.
- **Signed packages** <!-- md:since 0.3.0 -->: `--require-signature FILE` refuses a package without a valid signature, also on reload (the
  server keeps the old one). See [Security](../security.md#signed-packages) for the limits.
- **TLS**: HTTP and gRPC have none; in production put them behind a reverse proxy (nginx, Caddy, Envoy) for TLS,
  connection limits and slow-client protection. MQTT supports TLS and mTLS via `mqtts://` and `connection.tls`
  (plaintext `mqtt://` to a non-loopback host logs a warning).
- **Graph packages** <!-- md:since 0.3.0 -->: what one asks of the machine needs your [permission](#permissions).
- **Pickle models** run code when loaded: they are refused unless you pass `--trust-unsafe-flavors`, also on reload.
  See [Security](../security.md#models-that-execute-code).
- **Logs** contain one line per request with route/method, status, latency and sizes: never topics, bodies or input values.

## Limitations

- A request that hits `--timeout` gets `504`, but its computation keeps running and keeps its slot in
  `--max-concurrency` until it ends. Keep requests bounded with `--max-body-bytes` and `--max-batch-size`.
- With batching on, one batch runs at a time, and waiting in the queue counts toward `--timeout`.
- Python models (`sklearn-pickle`) run in one worker process that answers one request at a time.

## Rust API

The server is `mallops_std::serve` (features `serve-http`, `serve-grpc`, and `serve-mqtt`):

```rust
use mallops_std::serve::{ServeOptions, Server};

let server = Server::load(store.as_ref(), &package_id, &predictors, ServeOptions::default()).await?;
let handle = server.handle();           // handle.swap(store, id, predictors) hot-swaps
let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
server.run(listener, shutdown_signal).await?;   // or run_grpc(...) / run_mqtt(&mqtt_cfg, &secrets, metrics, shutdown)
```

`Server::new(opts)` <!-- md:since 0.2.0 --> creates a server with no package, so you can start listening first and load
with `handle.swap(..)`. Full API: [docs.rs](https://docs.rs/mallops-std/latest/mallops_std/serve/).
