# `mallops serve`

<!-- md:feature serve-http -->
<!-- md:feature serve-grpc -->

Serves a `package` built by `mallops run` ([`std/package`](package.md)) over HTTP/JSON or gRPC <!-- md:since 0.2.0 -->.
It is a long-running process, not a pipeline block. To start it as the last step of a pipeline, use the
[`std/deploy.local` and `std/deploy.docker`](deploy.md) blocks.

```bash
mallops serve                          # package from the last successful run (needs `serve:` in mallops.yaml)
mallops serve model:churn@production   # package from the model registry
mallops serve <PACKAGE_ID>             # a specific package
```

## Options

Command-line flags override the `serve:` section of `mallops.yaml`, which overrides the defaults.

| Flag | `serve:` key | Default | Meaning |
|---|---|---|---|
| `--transport http\|grpc` <!-- md:since 0.2.0 --> | `transport` | `http` | protocol (one per process) |
| `--host` | `host` | `127.0.0.1` | bind address |
| `--port` | `port` | `8080` | bind port (`0` = any free port) |
| `--auth-token-secret NAME` | | none | require `Authorization: Bearer <token>`; the token is read from `MALLOPS_SECRET_NAME` |
| `--trust-unsafe-flavors` | | off | allow models that run code when loaded (pickle) |
| `--max-body-bytes` | | 10 MiB | largest request |
| `--timeout` | | 30 s | per-request timeout |
| `--max-concurrency` | | 64 | requests processed at once |
| `--max-batch-size` <!-- md:since 0.2.0 --> | | 1 (off) | merge concurrent requests into one prediction call, up to N rows |
| `--max-batch-delay-ms` <!-- md:since 0.2.0 --> | | 5 | how long to wait to fill a batch; must be below `--timeout` |

`-f` / `--file` (default `mallops.yaml`) selects the pipeline file, which is always needed to find the store.
The store must be persistent: `memory` is refused. Logs go to stderr at `INFO` (`-v` for `DEBUG`).

**Package sources:**

- **No argument**: the `serve.package` output of the last fully successful run of this pipeline.
  Fails with `no successful run: run mallops run first` if there is none.
- **`model:<name>@<version|stage>`** <!-- md:since 0.2.0 -->: a version number (`model:churn@2`) or a stage
  (`staging`, `production`, `archived`) from the [model registry](models.md). Needs no `serve:` section.
- **`PACKAGE_ID`**: that exact artifact.

## HTTP API

| Endpoint | Purpose | Auth |
|---|---|---|
| `POST /predict` | predictions | if `--auth-token-secret` is set |
| `GET /health` | liveness: `200` as soon as the process is up | never |
| `GET /ready` <!-- md:since 0.2.0 --> | readiness: `503` while the model loads, then `200` | never |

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
| `400` | invalid JSON, wrong shape, or values the transform rejects |
| `401` | missing or wrong bearer token |
| `413` | body larger than `--max-body-bytes` |
| `500` | the model failed (`{"error":"prediction failed"}`; details only in the server log) |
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

`--transport grpc` serves the same predictions over gRPC, with the same options, authentication and hot swap.

- **Service**: `mallops.v1.Predictor/Predict`, defined in
  [`proto/mallops/v1/predictor.proto`](https://github.com/bighands2304/mallops/blob/dev/proto/mallops/v1/predictor.proto).
  Request and response have a single field `bytes json`, holding the same JSON as `POST /predict`.
- **Health**: the standard `grpc.health.v1.Health` service, `NOT_SERVING` while loading, then `SERVING`,
  for both `""` and `mallops.v1.Predictor`.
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
- `SIGHUP` reloads, so closing the terminal does not stop the server: stop it with `Ctrl-C` or `SIGTERM`.
- On Windows there is no `SIGHUP`: restart the process.

On shutdown, requests in progress are completed (waiting at most 30 s) before exit.

## Security

- **Authentication**: with `--auth-token-secret NAME` every prediction needs `Authorization: Bearer <token>`
  (gRPC: `authorization` metadata). Health endpoints stay open for probes.
- **Bind address**: the default `127.0.0.1` is reachable only locally. If you bind `0.0.0.0`, enable authentication.
- **TLS**: `mallops serve` has none. In production put it behind a reverse proxy (nginx, Caddy, Envoy) for TLS,
  connection limits and slow-client protection.
- **Pickle models** run code when loaded: they are refused unless you pass `--trust-unsafe-flavors`, also on reload.
  See [Security](../security.md#models-that-execute-code).
- **Logs** contain one line per request with method, path, status, latency and sizes: never bodies or input values.

## Limitations

- A request that hits `--timeout` gets `504`, but its computation keeps running and keeps its slot in
  `--max-concurrency` until it ends. Keep requests bounded with `--max-body-bytes` and `--max-batch-size`.
- With batching on, one batch runs at a time, and waiting in the queue counts toward `--timeout`.
- Python models (`sklearn-pickle`) run in one worker process that answers one request at a time.

## Rust API

The server is `mallops_std::serve` (features `serve-http` and `serve-grpc`):

```rust
use mallops_std::serve::{ServeOptions, Server};

let server = Server::load(store.as_ref(), &package_id, &predictors, ServeOptions::default()).await?;
let handle = server.handle();           // handle.swap(store, id, predictors) hot-swaps
let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
server.run(listener, shutdown_signal).await?;   // or run_grpc(...)
```

`Server::new(opts)` <!-- md:since 0.2.0 --> creates a server with no package, so you can start listening first and load
with `handle.swap(..)`. Full API: [docs.rs](https://docs.rs/mallops-std/latest/mallops_std/serve/).
