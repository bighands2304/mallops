# `mallops serve`

<!-- md:feature serve-http -->
<!-- md:feature serve-grpc -->

HTTP/JSON and gRPC <!-- md:since 0.2.0 --> inference server (one transport per process) that serves
a self-contained `package` artifact produced by `mallops run` ([`std/package`](package.md)). Serving
runs as a native process (`mallops` binary) outside the batch DAG; the local-process and Docker
deploy blocks ([`std/deploy`](deploy.md), `FR-DEP-1`) arrive in v0.2, the other deploy targets in
v0.3+ and container packaging (`FR-PKG-2`) in v0.3. Flavors backed by [`ExternalPythonPredictor`](predictor.md#externalpythonpredictor)
(`sklearn-pickle`) spawn a local Python worker subprocess, not a container.

In `mallops-std`, the server lives in `mallops_std::serve` behind the optional `serve-http` (HTTP/1.1)
and `serve-grpc` <!-- md:since 0.2.0 --> (gRPC, implies `serve-http`) Cargo features (neither is in
`default`; both are enabled in `mallops-cli`).
See [SPEC FR-SRV-1 / FR-SRV-2](../SPEC.md#310-model-serving), [ARCHITECTURE §7](../ARCHITECTURE.md#7-serving),
and the [Predictor contract](predictor.md).

## CLI usage and configuration

```bash
mallops serve [PACKAGE_ID | model:<name>@<version|stage>] \
  [--transport <http|grpc>] \
  [--host <HOST>] \
  [--port <PORT>] \
  [--trust-unsafe-flavors] \
  [--max-body-bytes <N>] \
  [--timeout <SECS>] \
  [--max-concurrency <N>] \
  [--max-batch-size <N>] \
  [--max-batch-delay-ms <MS>] \
  [--auth-token-secret <NAME>]
```

Global flags (`-f` / `--file <PATH>`, default `mallops.yaml`; `-v` / `--verbose`) apply as usual.
Unlike other subcommands (which default to `WARN`), `mallops serve` initializes stderr logging at
`INFO` so per-request metadata logs are visible by default (`-v` raises the level to `DEBUG`).

### Precedence and defaults

Configuration is resolved with precedence:

**CLI flags > `serve:` in `mallops.yaml` > defaults**

The top-level `serve:` section of `mallops.yaml` supports `package`, `host`, `port`, and
`transport` (`http` or `grpc`, default `http`; one transport per process):

```yaml
serve:
  package: package.package
  transport: http # http | grpc
  host: 127.0.0.1
  port: 8080
```

| Setting | CLI flag | `mallops.yaml` | Default |
|---|---|---|---|
| Transport | `--transport <http\|grpc>` <!-- md:since 0.2.0 --> | `serve.transport` | `http` |
| Bind host | `--host <HOST>` | `serve.host` | `127.0.0.1` |
| Bind port | `--port <PORT>` | `serve.port` | `8080` (`0` = OS-assigned) |
| Max request body | `--max-body-bytes <N>` | — | `10485760` (10 MiB) |
| Request timeout | `--timeout <SECS>` | — | `30` s |
| Max concurrent requests | `--max-concurrency <N>` | — | `64` |
| Max dynamic batch size | `--max-batch-size <N>` <!-- md:since 0.2.0 --> | — | `1` (disabled) |
| Max dynamic batch delay | `--max-batch-delay-ms <MS>` <!-- md:since 0.2.0 --> | — | `5` ms (used only when `--max-batch-size > 1`; ignored otherwise) |
| Allow code-executing flavors | `--trust-unsafe-flavors` | — | `false` |
| Bearer auth secret name | `--auth-token-secret <NAME>` | — | none (unauthenticated) |

### Package resolution and store requirement

- **Without a positional argument:** requires a `serve:` section in `mallops.yaml` and a
  `runs/latest.json` record in the store whose `pipeline` matches `name` in `mallops.yaml`. The
  server resolves `serve.package` (`<block>.<port>`) from `latest.json`'s `outputs`. If no matching
  successful run exists, startup fails with:
  ```text
  error: no successful run: run `mallops run` first
  ```
- **With `model:<name>@<version|stage>`:** <!-- md:since 0.2.0 --> resolves the package from the
  [model registry](models.md) in the configured store, where `<selector>` is either a version number
  (e.g. `model:churn@2`) or a stage (`staging`, `production`, or `archived`, e.g.
  `model:churn@production`). Does not require a `serve:` section or `runs/latest.json` (`serve.host`,
  `serve.port`, and `serve.transport` still apply if present). Omitting `@<version|stage>` (e.g. `model:churn`) fails
  with `invalid model reference \`model:churn\`: expected model:<name>@<version|stage>`; a missing
  model or unresolved version/stage fails with `model \`<name>\` not found` or
  `model \`<name>\` has no version or stage \`<selector>\``.
- **With an explicit `PACKAGE_ID`:** loads that `ArtifactId` directly from the store configured in
  `mallops.yaml`. `mallops.yaml` is still required to locate and open the store.
- **Persistent store required:** `mallops serve` requires a persistent store (`store.kind: local`,
  or `object` on an `s3://`, `gs://` or `az://` URL). Configuring `store.kind: memory` (or `object` on `memory://`) fails with:
  ```text
  error: serve needs a persistent store
  ```

### Startup and shutdown

<!-- md:changed 0.2.0 -->

- The CLI binds the TCP listener and starts the server **before** loading the initial package,
  so probes are reachable while the model loads. During initial load:
  - **HTTP:** `GET /health` returns `200 OK` with `"package": null` and `"flavor": null`,
    `GET /ready` returns `503 Service Unavailable` (`{"status":"loading"}`), and `POST /predict`
    returns `503 Service Unavailable` (`{"error":"package not loaded"}`).
  - **gRPC:** `grpc.health.v1.Health` reports `NOT_SERVING` for both `""` and
    `"mallops.v1.Predictor"`, and `Predict` returns `UNAVAILABLE`.
- Only **after** the initial package and predictor finish loading does the CLI print:
  ```text
  serving <artifact-id> on http://<addr>   # or grpc://<addr> with --transport grpc
  ```
  If the initial load fails, the server shuts down and the CLI exits with an error.
- Graceful shutdown is triggered by `Ctrl-C` (`SIGINT`) on all platforms and `SIGTERM` on Unix.
  In-flight requests, and the computations of requests that already timed out, finish before the
  server drops the active `LoadedPredictor` (terminating any external Python worker) and removes its temporary package directory. If `SIGTERM` (or `SIGINT`)
  arrives while the initial package is still loading, the process waits for the initial load to
  finish before exiting.

## HTTP endpoints

### `GET /health`

Liveness probe. Always unauthenticated and exempt from the request timeout and concurrency limiter
so health checks do not fail with `503` when `/predict` is saturated.

**Response (`200 OK`):**

```json
{
  "status": "ok",
  "package": "<64-hex-artifact-id>",
  "flavor": "smartcore-logistic",
  "pid": 12345
}
```

<!-- md:since 0.2.0 --> `pid` is the process id of the server; the [deploy blocks](deploy.md) use it
to check that the process answering on a port is the one they started.

<!-- md:changed 0.2.0 --> While the initial package is loading (before the first load completes),
`GET /health` still returns `200 OK`, with `"package": null` and `"flavor": null`. After a
hot-swap, `package` (and `flavor`) immediately report the newly active package.

### `GET /ready`

<!-- md:since 0.2.0 -->

Readiness probe. Always unauthenticated and exempt from the request timeout, concurrency limiter,
and request guard so orchestrators can probe readiness even when `/predict` is saturated.

**Before the initial package finishes loading (`503 Service Unavailable`):**

```json
{
  "status": "loading"
}
```

**Once a package is loaded (`200 OK`):**

```json
{
  "status": "ready",
  "package": "<64-hex-artifact-id>",
  "flavor": "smartcore-logistic"
}
```

During a `SIGHUP` hot-swap, `GET /ready` remains `200 OK` (reporting the previous package until the
swap commits, then the new package) because the server stays ready to serve traffic throughout the
reload.

### `POST /predict`

Runs inference against the active package's optional fitted transform and `Predictor`.

#### Request and response shapes

- **Single input:** a JSON object `{...}` returns a single JSON prediction object `{...}`:
  ```bash
  curl -s -X POST http://127.0.0.1:8080/predict \
    -H 'Content-Type: application/json' \
    -d '{"age": 42, "tenure": 12}'
  ```
  ```json
  {"prediction": 1, "probability": 0.87}
  ```
- **Batch input:** a JSON array of objects `[{...}, ...]` returns a JSON array of predictions in
  the exact same order. An empty array `[]` returns `200 OK` with `[]`.
  ```bash
  curl -s -X POST http://127.0.0.1:8080/predict \
    -H 'Content-Type: application/json' \
    -d '[{"age": 42, "tenure": 12}, {"age": 25, "tenure": 2}]'
  ```
  ```json
  [{"prediction": 1, "probability": 0.87}, {"prediction": 0, "probability": 0.14}]
  ```

#### Preprocessing pipeline

- **Package with a bundled transform (`transform.json`):** input rows (including a single object,
  wrapped as a 1-element array) are passed through `FittedTransform::apply_json`, converted to JSON
  row objects containing the columns declared in `model.io_schema.input`, and evaluated via
  `LoadedPredictor::predict_batch`. Loading a package that bundles a transform fails with
  `Error::Config` if `mallops-std` was compiled without the `preprocess-tabular` feature.
- **Package without a transform:** rows are passed directly to the predictor.

#### Dynamic batching

<!-- md:since 0.2.0 -->

Dynamic batching is disabled by default (`--max-batch-size 1`). Passing `--max-batch-size <N>`
with `N > 1` coalesces concurrent `POST /predict` requests into a single
`LoadedPredictor::predict_batch` call:

- **Row-based sizing:** the batcher counts input rows (a single JSON object is `1` row; an array of
  `K` objects is `K` rows).
- **Flush triggers:** a pending batch is dispatched as soon as it reaches `--max-batch-size` rows
  or `--max-batch-delay-ms` (default `5` ms) has elapsed since the first queued request arrived.
- **Oversized and splitting rules:** if an arriving request does not fit in the remaining capacity
  of the current pending batch, the current batch is flushed immediately and the arriving request
  starts the next batch. A single request with more than `--max-batch-size` rows is dispatched on
  its own without splitting. Empty batches (`[]`) never enter the queue and return `200 OK` with
  `[]` immediately.
- **Per-request transform:** any bundled `FittedTransform::apply_json` runs per request **before**
  entering the batch queue, so invalid inputs still return `400 Bad Request` immediately without
  affecting other callers.
- **Hot-swap isolation:** only requests targeting the same loaded package state are coalesced;
  requests from before and after a `SIGHUP` hot-swap are never mixed in one `predict_batch` call.
- **Cancellation and error isolation:** queued requests whose caller already timed out (`504`) are
  discarded before dispatch. If a coalesced batch with more than one request fails in the
  predictor, each request in the batch is retried individually so a single bad input returns `500`
  only to its caller while valid requests still receive `200 OK`.
- **Configuration validation:** `--max-batch-size 0` is rejected (`Error::Config`). When
  `--max-batch-size > 1`, `--max-batch-delay-ms` must be strictly less than `--timeout`
  (`delay >= timeout` is rejected with `Error::Config`). When `--max-batch-size` is `1`,
  `--max-batch-delay-ms` is ignored.

#### Middleware order

Every `POST /predict` request passes through the following layers in order:

1. **Metadata logging** (`tracing::info!`)
2. **Request timeout** (`--timeout`, returns `504`)
3. **Bearer authentication** (when configured, returns `401` before reading the body)
4. **Concurrency permit** (`--max-concurrency`, returns `503` if saturated; held until the computation finishes, even after a `504`)
5. **Body size limit** (`--max-body-bytes`, returns `413`)
6. **JSON decode, transform, and prediction**

#### Status codes

All error responses — including `400` and `413` — are returned as JSON `{"error": "<message>"}`.

| Status | Meaning |
|---|---|
| `200 OK` | Prediction succeeded (JSON object for single input, JSON array for batch input, `[]` for empty batch). |
| `400 Bad Request` | Malformed JSON, payload is neither an object nor an array of objects, or fitted transform validation failed (`apply_json`). |
| `401 Unauthorized` | Missing `Authorization` header, scheme other than `Bearer` (case-insensitive), or invalid token. Includes `WWW-Authenticate: Bearer` and a generic error message. |
| `413 Payload Too Large` | Request body exceeds `--max-body-bytes` (default 10 MiB). |
| `500 Internal Server Error` | Predictor runtime error, or predictor returned non-JSON bytes (`PredictInput::Bytes`; the detail `"non-JSON prediction"` goes to the `warn` log only). The client always receives `{"error":"prediction failed"}`; the request body is never echoed. |
| `503 Service Unavailable` | Concurrency limit (`--max-concurrency`, default 64) reached, or initial package not yet loaded (`{"error":"package not loaded"}` <!-- md:since 0.2.0 -->). |
| `504 Gateway Timeout` | Request exceeded `--timeout` (default 30 s); the computation goes on (see [Known limitations](#known-limitations)). |

## gRPC endpoint

<!-- md:since 0.2.0 -->

Start the server with `--transport grpc` (or `serve.transport: grpc` in `mallops.yaml`) to expose
gRPC instead of HTTP. One process serves one transport at a time. In `mallops-std`, gRPC serving is
enabled by the `serve-grpc` Cargo feature (included in `mallops-cli`).

gRPC requests share the exact same inference pipeline as `POST /predict`: optional bundled
`FittedTransform`, `Predictor`, `--trust-unsafe-flavors` gate, dynamic batching (`--max-batch-size`,
`--max-batch-delay-ms`), concurrency cap (`--max-concurrency`), request timeout (`--timeout`),
bearer authentication (`--auth-token-secret`), and zero-downtime `SIGHUP` hot-swap on Unix.

### Protobuf contract

The service definition lives in
[`proto/mallops/v1/predictor.proto`](https://github.com/bighands2304/mallops/blob/dev/proto/mallops/v1/predictor.proto)
in the repository (also available at the matching release tag, e.g. `v0.2.0`; the `.proto` file is
not bundled in the published `mallops-std` crate): one `Predict` RPC whose `PredictRequest` and
`PredictResponse` carry a single `bytes json = 1` field.

`json` holds the exact same UTF-8 JSON body and response shape as `POST /predict`:

- a JSON object `{...}` returns a JSON prediction object `{...}`;
- a JSON array of objects `[{...}, ...]` returns a JSON array of predictions in the same order;
- an empty array `[]` returns `[]`.

### Health checking (`grpc.health.v1.Health`)

The gRPC server exposes the standard gRPC Health Checking Protocol (`grpc.health.v1.Health`, `Check`
and `Watch`) for both the empty service name `""` (used by Kubernetes gRPC probes and
`grpc_health_probe`) and `"mallops.v1.Predictor"`:

- Before the initial package finishes loading, both `""` and `"mallops.v1.Predictor"` report
  `NOT_SERVING`.
- Once the initial package is loaded, both transition to `SERVING` and remain `SERVING` throughout
  `SIGHUP` hot-swaps.
- Health RPCs are always unauthenticated and exempt from `--timeout`, `--max-concurrency`, and
  `--max-body-bytes`.

### Status codes

| gRPC code | Meaning |
|---|---|
| `OK` | Prediction succeeded. |
| `INVALID_ARGUMENT` | Malformed JSON, payload is neither an object nor an array of objects, or fitted transform validation failed (`apply_json`). |
| `UNAUTHENTICATED` | Missing `authorization` metadata, scheme other than `Bearer` (case-insensitive), or invalid token. |
| `OUT_OF_RANGE` | Encoded protobuf message exceeds `--max-body-bytes` (default 10 MiB; covers the JSON payload plus a few bytes of protobuf framing). |
| `UNAVAILABLE` | Concurrency limit (`--max-concurrency`, default 64) reached, or initial package not yet loaded. |
| `DEADLINE_EXCEEDED` | Request exceeded server `--timeout` (default 30 s) or the client's `grpc-timeout` deadline (enforced by `tonic` in addition to the server timeout); the computation goes on (see [Known limitations](#known-limitations)). |
| `INTERNAL` | Predictor runtime error or non-JSON prediction. Returns a generic error message; the request payload is never echoed. |

### Calling with `grpcurl`

Server reflection is not enabled, so pass the `.proto` file explicitly. Because TLS is terminated at
a reverse proxy, use `-plaintext` when talking directly to `mallops serve`. In `grpcurl`, `bytes`
fields are base64-encoded JSON strings:

```bash
# Single prediction ({"age": 42, "tenure": 12} base64-encoded)
# add -H "authorization: Bearer $TOKEN" if auth is on
PAYLOAD=$(printf '{"age": 42, "tenure": 12}' | base64)
grpcurl -plaintext \
  -import-path proto -proto mallops/v1/predictor.proto \
  -d "{\"json\": \"${PAYLOAD}\"}" \
  127.0.0.1:8080 mallops.v1.Predictor/Predict
```

Health checks (no reflection, so use
[`grpc_health_probe`](https://github.com/grpc-ecosystem/grpc-health-probe), which embeds the health
protocol):

```bash
grpc_health_probe -addr=127.0.0.1:8080                                # default service ""
grpc_health_probe -addr=127.0.0.1:8080 -service=mallops.v1.Predictor
```

!!! note "Client-side 4 MiB decode limit"
    `tonic` clients and `grpcurl` enforce a default **4 MiB** maximum receive message size. Large
    batch responses can fail on the client side even when the server succeeds; raise the client
    limit when needed (for example `grpcurl -max-msg-sz 16777216 ...`).

## Security and hardening

### Bearer authentication

Pass `--auth-token-secret <NAME>` to require a bearer token on inference calls:
`Authorization: Bearer <token>` on HTTP `POST /predict`, or `authorization: Bearer <token>`
metadata on gRPC `mallops.v1.Predictor/Predict`.

- The CLI reads the token from the `MALLOPS_SECRET_<NAME>` environment variable via
  `EnvSecretProvider`.
- A missing environment variable fails at startup with `Error::Secret`; an empty or
  whitespace-only token fails with `Error::Config`.
- The server hashes the token with BLAKE3 on load and retains only the `blake3::Hash` digest (not
  the raw `Secret`), comparing incoming tokens in constant time via `blake3::Hash` equality.
- Missing credentials, non-`Bearer` scheme, and wrong token all return `401 Unauthorized` (with
  `WWW-Authenticate: Bearer` on HTTP) or `UNAUTHENTICATED` (on gRPC) with the same generic error
  message.
- `GET /health`, `GET /ready`, and `grpc.health.v1.Health` remain unauthenticated for liveness and
  readiness probes.
- The server binds to `127.0.0.1` by default. **Whenever you bind to `0.0.0.0` or another
  non-loopback address, enable `--auth-token-secret`** and terminate TLS at a reverse proxy.

### Code-executing model flavors (`--trust-unsafe-flavors`)

Model formats that execute arbitrary code on deserialization (such as `sklearn-pickle`, where
`Predictor::executes_code()` is `true`) are refused with `Error::Config` unless
`--trust-unsafe-flavors` is explicitly passed. This trust gate is enforced both at startup and on
every hot-swap. See [SPEC §4.1 Trust model](../SPEC.md#41-trust-model) and
[`PredictorRegistry::get`](predictor.md#resolution-get).

### Request logging (metadata only)

Each inference request emits a single structured `tracing::info!` event containing metadata only:
`method`, `path`, `status`, `latency_ms`, `req_bytes`, and `resp_bytes` on HTTP `POST /predict`, or
path `/mallops.v1.Predictor/Predict`, gRPC `code`, latency, and byte counts on gRPC. `GET /health`,
`GET /ready`, `grpc.health.v1.Health`, and unknown routes are not logged.

- gRPC requests that `tonic` rejects before the handler (`OUT_OF_RANGE` for a message over
  `--max-body-bytes`, or a client `grpc-timeout` deadline) produce no request log. The size limit
  is checked while decoding, so it applies before authentication: an oversize request without a
  token gets `OUT_OF_RANGE`, not `UNAUTHENTICATED`.

- Request and response bodies are **never** logged.
- `4xx` responses log only metadata (error details from JSON parsing or `apply_json` are not logged
  because they may contain input values).
- `500` responses additionally log the internal predictor error at `warn` level (for external
  predictors, this may include the worker's stderr tail). Without a `transform` in the package, a
  predictor error may name a column sent by the client in that `warn` log (never the values).

## Retraining and hot-swap (`SIGHUP`)

Retraining with `mallops run` creates a new immutable `package` artifact (a new `ArtifactId`).
`runs/latest.json` is updated **only** when every node in the pipeline reaches `Succeeded` — if a
quality gate skips `std/package` or any node fails, `runs/latest.json` stays on the previous
accepted package.

On **Unix**, sending `SIGHUP` (`kill -HUP <pid>`) reloads the server without dropping traffic:

```bash
# 1. Retrain and produce a new package (updates runs/latest.json only if all nodes succeed)
mallops run

# 2. Hot-swap the running server to the latest package
kill -HUP <pid>
```

<!-- md:since 0.2.0 --> When started with a registry reference such as `mallops serve model:churn@production`,
`SIGHUP` re-resolves the selector against the [model registry](models.md). Promoting a new version
or rolling back to an older one takes effect with zero downtime and no restart:

```bash
# Rollout v2 (or rollback to v1) without restarting the server
mallops models promote churn 2 production
kill -HUP <pid>
```

### Continuity guarantees

- **Early signal installation:** the CLI installs the `SIGHUP` handler before
  `Server::new` and the initial load, so a signal arriving during startup never terminates the process.
- **Metadata-only reload:** on `SIGHUP`, the CLI re-reads `runs/latest.json` from the store using
  the same `pipeline` name and `serve.package` reference configured at startup — or re-resolves
  `model:<name>@<version|stage>` from the model registry — (`mallops.yaml` is not re-read) and
  calls `ServeHandle::swap`.
- **No-op on unchanged id:** if the resolved `ArtifactId` matches the active package, `swap`
  returns `Ok(false)` without reloading.
- **Build before swap:** the new state (`Package::load` into a fresh temporary directory, the
  `--trust-unsafe-flavors` gate, optional `FittedTransform`, and `Predictor::load`) is built
  completely before touching the active state.
- **Atomic swap & in-flight drain:** the active `Arc<State>` is swapped atomically without holding
  a lock across `.await`. Requests already in flight finish on the previous state; the old
  predictor and its temporary directory are dropped only when the last in-flight request completes.
- **Serialized swaps:** reloads are serialized through an async mutex so rapid `SIGHUP` signals do
  not load multiple packages concurrently.
- **Failure keeps the old package:** if `latest.json` is unreadable, its `pipeline` does not match,
  the registry selector no longer resolves (e.g. the stage was vacated), or loading the new package
  fails (including trust gate rejection), a warning is emitted (a `warning: SIGHUP reload failed: ...`
  line on stderr from the CLI for resolution problems, a `tracing` `warn` from `mallops-std` for
  load and trust failures) and the server continues serving the previous package without interruption.
- **Schema change warning:** if the new package has a different `io_schema`, the swap completes and
  logs a `tracing` `warn` (`mallops-std`).
- **Health and readiness update:** `GET /health` and `GET /ready` immediately report the new
  `package` id and `flavor` (`GET /ready` stays `200 OK` throughout the swap).

### Operational notes for `SIGHUP`

- **Explicit `PACKAGE_ID`:** when started as `mallops serve <PACKAGE_ID>`, the `SIGHUP` handler is
  still installed so the signal does not kill the server, but reloads are ignored with a
  `warning: ...` line on stderr.
- **Unix only:** `SIGHUP` and `SIGTERM` handling exist only on Unix (`#[cfg(unix)]`). On Windows,
  only `Ctrl-C` is handled; reload requires restarting the process.
- **Stopping the server:** because `SIGHUP` reloads instead of terminating on Unix, closing the
  controlling terminal (hangup) triggers a reload rather than exit. Always stop `mallops serve`
  with `SIGTERM` or `Ctrl-C` (`SIGINT`).
- **No `/reload` endpoint or polling in v0.1:** remote reload endpoints and store polling are
  deferred to v0.3.

## Known limitations

- **Timeout does not stop the computation:** a `504` (or `DEADLINE_EXCEEDED`) is sent on time,
  but the computation runs to the end and keeps its concurrency permit until then: while
  `--max-concurrency` timed-out computations are still running, new requests get `503`, and a
  shutdown waits for them for at most 30 s (then it logs a warning with the number still running
  and returns). Bound the work per request with `--max-body-bytes` (and
  `--max-batch-size` with dynamic batching).
- **Single in-flight prediction with dynamic batching:** when `--max-batch-size > 1`, the batcher
  dispatches `predict_batch` sequentially (at most one prediction task in flight at a time, with
  the queue bounded by `--max-concurrency`).
- **No multi-thread parallelism for in-process predictors with batching:** with
  `--max-batch-size > 1`, synchronous in-process predictors (`SmartcorePredictor`) lose the
  multi-thread parallelism of concurrent requests, because one batch runs at a time.
- **Queue wait counts toward `--timeout`:** with dynamic batching enabled, time spent waiting in
  the batch queue counts against each request's `--timeout` budget. Setting `--max-batch-delay-ms`
  greater than or equal to `--timeout` is rejected at startup (`Error::Config`).
- **Serialized external worker:** `ExternalPythonPredictor` serializes requests through an async
  mutex. The server `--timeout` does not kill the Python worker: after the `504` the call goes on
  until the worker replies (the worker is kept) or the predictor's own 30 s timeout expires (the
  worker is killed and restarts on the next request). Requests queued behind it wait for the
  worker, and time out the same way.
- **Reverse proxy required in production:** `mallops serve` speaks plain HTTP/1.1 (or plaintext
  HTTP/2 / h2c with `--transport grpc`) without TLS, connection caps, or header-read timeouts.
  Deploy behind a reverse proxy (e.g. Envoy, nginx, Caddy) for TLS termination, connection limits,
  and protection against slow clients. When binding to `0.0.0.0`, always configure
  `--auth-token-secret`.
- **No Docker/OCI in v0.1:** `mallops serve` runs as a native process. OCI image packaging
  (`FR-PKG-2`) is planned for v0.3 and Docker/Kubernetes deploy blocks (`FR-DEP-1`) for v0.2.

## Rust API (`mallops_std::serve`)

Enabled by the `serve-http` (HTTP/1.1) and `serve-grpc` <!-- md:since 0.2.0 --> (gRPC, implies
`serve-http`) Cargo features of `mallops-std`:

```rust
use mallops_std::serve::{ServeHandle, ServeOptions, Server};

let mut opts = ServeOptions::default();
opts.max_concurrency = 64;

let server = Server::load(store.as_ref(), &package_id, &predictors, opts).await?;
let handle: ServeHandle = server.handle();

let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
// HTTP/1.1:
server.run(listener, shutdown_signal).await?;
// or gRPC (requires the `serve-grpc` feature):
// server.run_grpc(listener, shutdown_signal).await?;
```

- **`ServeOptions`** (`#[non_exhaustive]`, `Default`): holds `host` (`"127.0.0.1"`), `port`
  (`8080`), `max_body_bytes` (10 MiB), `timeout` (30 s), `max_concurrency` (`64`),
  `max_batch_size` <!-- md:since 0.2.0 --> (`1`, disabled; `0` fails with `Error::Config`),
  `max_batch_delay` <!-- md:since 0.2.0 --> (`5 ms`; used only when `max_batch_size > 1`;
  `max_batch_delay >= timeout` fails with `Error::Config`), `trust_unsafe_flavors` (`false`), and
  `auth_token: Option<Secret>` (`None`; an empty token fails with `Error::Config`). `host` and
  `port` are configuration values for callers/CLI; binding the `TcpListener` and choosing HTTP vs
  gRPC (`run` vs `run_grpc`) is the caller's responsibility.
- **`Server::new(opts)`** <!-- md:since 0.2.0 -->: validates `opts` and constructs a `Server` with
  no package loaded yet. Bind a `TcpListener`, start `server.run(...)` or `server.run_grpc(...)`
  (probes report not-ready / `NOT_SERVING` until loaded), and perform the initial load via
  `handle.swap(...)`.
- **`Server::load(store, id, predictors, opts)`:** convenience constructor equivalent to
  `Server::new(opts)` followed by an initial `handle.swap(store, id, predictors)` — verifies and
  materializes the package into a server-owned temporary directory via `Package::load`, enforces
  `predictors.get(flavor, opts.trust_unsafe_flavors)`, and loads the optional `FittedTransform` and
  `LoadedPredictor`.
- **`Server::handle(&self) -> ServeHandle`:** returns a cheaply `Clone`able handle for hot-swaps.
- **`Server::run(self, listener, shutdown)`:** serves HTTP/1.1 on `listener` until `shutdown`
  resolves, drains in-flight requests, waits at most 30 s for the computations still running (timed-out ones
  included), and drops the active state (predictor + temporary directory).
- **`Server::run_grpc(self, listener, shutdown)`** <!-- md:since 0.2.0 --> (`serve-grpc` feature):
  serves gRPC (`mallops.v1.Predictor` and `grpc.health.v1.Health`) on `listener` until `shutdown`
  resolves, then shuts down like `Server::run`.
- **`ServeHandle::swap(&self, store, id, predictors) -> Result<bool, Error>`:** atomically replaces
  the active package. Returns `Ok(false)` when `id` is already active, `Ok(true)` on a successful
  swap, or `Err` (logging a `warn` and leaving the active package unchanged).
