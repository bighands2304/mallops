# Security and trust model

mallops enforces explicit trust boundaries rather than claiming universal sandboxing. This page
documents what mallops trusts, what it isolates, and how to harden deployments. See
[ADR-0007 D7](adr/0007-core-contracts-revision.md#d7-explicit-trust-model-and-corrected-nfr-4) and
[SPEC §4.1 Trust model](SPEC.md#41-trust-model).

## Trust model

### `mallops.yaml` is trusted code

Running `mallops run` is equivalent to executing a build script with your user's privileges:

- Native Rust blocks execute in-process.
- `std/external` runs arbitrary configured executables (`command:`) on the host.
- `std/evaluate.*` and `std/predict.batch` load models from the store with
  `trust_unsafe_flavors = true`, so code-executing flavors (such as `sklearn-pickle`) execute code
  during `mallops run`.
- `mallops run` spawns `git rev-parse HEAD` (best-effort, in the directory of `mallops.yaml`,
  stderr discarded) to record `RunStarted.git_commit` in lineage.

Only run `mallops.yaml` files and artifact stores you trust.

### Non-execution guarantee (`validate` and `graph`)

Inspection commands **never** execute blocks, spawn external processes (not even `git`), or create
the artifact store directory:

- `mallops validate` parses `mallops.yaml` (interpolating `${env:NAME}`), runs static DAG and block
  configuration validation (`Block::validate_config` / `Block::resolve_ports`), and checks store
  and lineage backend names.
- `mallops graph` parses and validates the DAG and prints Mermaid or DOT output.
- `mallops blocks list` prints registered block specifications only.
- `mallops store verify <id>` opens an existing local store (never creates one) and recomputes the
  canonical BLAKE3 `ArtifactId`; it never runs blocks or spawns subprocesses.

Note that `mallops validate` and `mallops graph` do expand `${env:NAME}` references in
`mallops.yaml` (and reject missing host variables), while `${secret:NAME}` references are only
syntax-checked and never resolved.

## Isolation boundaries

| Component | Status in v0.1 | Sandboxed? | Execution boundary |
|---|---|---|---|
| WASM component plugins ([ADR-0003](adr/0003-plugins-wasm-and-grpc.md)) | Planned (post-v0.1) | **Yes** (capability-restricted) | Not available in v0.1. |
| Native Rust blocks (`mallops-std`, custom `Block`) | Available | **No** | In-process, full host privileges. |
| External CLI blocks (`std/external`) | Available | **No** | Host subprocess running as your user. |
| External predictors (`ExternalPythonPredictor`) | Available | **No** | Host Python worker subprocess running as your user. |
| gRPC plugins ([ADR-0003](adr/0003-plugins-wasm-and-grpc.md)) | Planned (post-v0.1) | **No** | External host or remote process (not sandboxed by mallops). |

### Process hygiene is not a sandbox

`std/external` applies defensive guard rails against accidents:

- Direct `argv` launch (`Command::new(program).args(args)`), never through a shell, with `stdin`
  set to null.
- Cleared inherited environment (`env_clear`), passing only `PATH` (`SYSTEMROOT` on Windows),
  `MALLOPS_PIPELINE_DIR`, explicitly allowlisted `env:` variables, and declared `secrets:`.
- Private per-node workdir (`0700` on Unix) with read-only input copies.
- Strict `RelPath`, symlink, and canonical-path checks on `outputs.json` and every output path.
- Process-group `SIGKILL` on timeout, cancellation, or exit on Unix (direct child only on Windows).

Similarly, `ExternalPythonPredictor` clears the worker environment (keeping `PATH`, `SYSTEMROOT` on
Windows, `MALLOPS_MODEL_FILE`, and `MALLOPS_FEATURES`) and strips the payload directory from
`sys.path` before importing standard-library modules.

None of these prevent a malicious script or model from accessing the filesystem or network with
your user's privileges. If you need isolation for untrusted code or models, run inside a container,
VM, or dedicated unprivileged OS user. See the [`std/external` reference](reference/external.md)
and [Write an external block](guides/write-external-block.md).

## Model flavors and `--trust-unsafe-flavors`

Some model serialization formats execute arbitrary code when deserialized, including **`pickle`**,
**`joblib`**, **`sklearn-pickle`**, and **`torchscript`**. Loading an untrusted model in any of
these formats grants code execution.

Every [`Predictor`](reference/predictor.md) declares `executes_code(&self) -> bool`. When resolving
a predictor, `PredictorRegistry::get(flavor, trust_unsafe_flavors)` refuses any flavor with
`executes_code() == true` unless `trust_unsafe_flavors` is `true`, returning `Error::Config`:

```text
flavor `<flavor>` executes code from the artifact; pass --trust-unsafe-flavors to serve it
```

- **`mallops serve`** defaults `trust_unsafe_flavors` to `false`. Code-executing flavors (such as
  `sklearn-pickle`, served by `ExternalPythonPredictor`) are rejected both at startup
  (`Server::load`) and on every `SIGHUP` hot-swap (`ServeHandle::swap`) unless you explicitly pass
  `--trust-unsafe-flavors`.
- **`mallops run`** treats the pipeline and store as trusted: `std/evaluate.*` and
  `std/predict.batch` pass `trust_unsafe_flavors = true` so pipelines that train and evaluate a
  `sklearn-pickle` model run without extra flags.

Only pass `--trust-unsafe-flavors` for packages you built or obtained from a trusted provenance
chain.

### Recommended safe formats

Prefer data-only model formats that do not execute code on load:

- **`smartcore-*`** (available in v0.1 — all 13 flavors produced by `std/train.smartcore` and
  served by `SmartcorePredictor`): pure-data JSON (`executes_code() == false`). To protect serving
  availability against malformed artifacts, `SmartcorePredictor` pins `framework_version` (`0.7`),
  validates tree/forest node arrays before typed deserialization, and wraps native prediction in
  `std::panic::catch_unwind` ([ADR-0010](adr/0010-smartcore-model-format.md)).
- **`onnx`**, **`safetensors`**, **`skops`**: recommended non-executing formats for portable and
  Python-trained models. Cryptographic package signing (`FR-PKG-3`) is planned for v0.3.

!!! warning "Training data embedded in `smartcore-knn-*` and `smartcore-kmeans`"
    Per [ADR-0010 D3](adr/0010-smartcore-model-format.md#d3-trust-availability-and-data-sensitivity),
    `smartcore-knn-*` serializes all training rows into `model.json`, and `smartcore-kmeans`
    serializes per-row training cluster assignments. Do **not** package or distribute `kNN` or
    `k-means` models trained on sensitive data.

## Secret handling

mallops separates non-sensitive configuration from secrets:

- **`${env:NAME}`** is interpolated into `mallops.yaml` at load time and becomes part of the node's
  `config_hash` and cache key.
- **`${secret:NAME}`** is never expanded during YAML parsing; references stay symbolic and are
  resolved on demand via `ctx.secret("NAME") -> Result<Secret, Error>`.

In v0.1, the default `SecretProvider` is `EnvSecretProvider`, which reads `MALLOPS_SECRET_<NAME>`
from the host environment (`MemorySecretProvider` is provided for tests).

`Secret` is an opaque newtype with strict anti-leak guarantees:

- Both `Debug` and `Display` always render `"***"`.
- `Secret` deliberately does **not** implement `serde::Serialize` (enforced by a compile-fail
  doctest), so it cannot be serialized into `config.json`, cache entries, or lineage events.
- Callers must call `.expose()` explicitly to read the raw string.
- Secrets never enter `Context::config()`, `config.json`, `config_hash`, cache keys, `tracing`
  logs, workdir files, artifact payloads, or lineage sinks (verified by the `lineage_anti_leak_*`
  integration suite).

Block- and command-specific secret handling:

- **`std/external`:** rejects `${secret:...}` anywhere in `with:`. Declare secret names under
  `secrets:` instead; mallops injects them as child environment variables and redacts their values
  (longest-first, including values straddling the log cap) to `***` in captured `stdout`/`stderr`
  and failure error tails.
- **`mallops serve`:** `--auth-token-secret <NAME>` reads `MALLOPS_SECRET_<NAME>`, rejects empty or
  whitespace-only values, hashes the token with BLAKE3 on startup, discards the raw `Secret`, and
  checks incoming bearer tokens in constant time via `blake3::Hash` equality.

## Store and artifact integrity

- **`ArtifactId`:** 32-byte domain-separated BLAKE3 digest (`"mallops artifact v1"`) over the
  canonical JSON manifest and sorted payload files, strictly parsed as 64 lowercase hexadecimal
  characters ([ADR-0007 D1](adr/0007-core-contracts-revision.md#d1-canonical-artifactid-encoding-without-produced_by)).
- **`RelPath`:** validated non-empty UTF-8 POSIX relative path rejecting leading/trailing `/`,
  empty segments, `.` / `..`, `\`, `:`, NUL and ASCII control bytes, trailing `.` or space per
  segment, and Windows reserved device names.
- **`LocalStore` immutability:** stages writes atomically in `<root>/.tmp/`, rejects symlinks and
  special files, enforces root-boundary checks, stores committed artifacts read-only (`0444` files
  and `0555` directories on Unix), and always copies payloads on `fetch` so blocks cannot mutate
  stored artifacts in place.
- **Verification:** run `mallops store verify <artifact-id>` to check integrity manually.
  `Package::load` (used by `mallops serve` on startup and every `SIGHUP` hot-swap) always calls
  `store.verify` before loading a package ([`std/package` reference](reference/package.md)).

The `LocalStore` root-boundary check is a check-then-use guard against planted or accidental
symlinks; protecting against a concurrent local attacker with write access to the store directory
is outside the v0.1 threat model.

## Hardening `mallops serve`

### Built-in controls and defaults

| Control | CLI flag | Default | Behavior when exceeded / triggered |
|---|---|---|---|
| Loopback bind | `--host` / `--port` (`serve.host` / `serve.port`) | `127.0.0.1:8080` | Listens on loopback only unless overridden. |
| Request body cap | `--max-body-bytes <N>` | `10485760` (10 MiB) | Returns `413 Payload Too Large`. |
| Request timeout | `--timeout <SECS>` | `30` s | Returns `504 Gateway Timeout` on `POST /predict`. |
| Concurrency limit | `--max-concurrency <N>` | `64` (must be `>= 1`) | Returns `503 Service Unavailable` when saturated. |
| Bearer auth | `--auth-token-secret <NAME>` | none (disabled) | Requires `Authorization: Bearer <token>` on `POST /predict` before reading the body; returns `401 Unauthorized` with `WWW-Authenticate: Bearer`. |
| Unsafe flavor gate | `--trust-unsafe-flavors` | `false` | Refuses `executes_code() == true` flavors at startup and on `SIGHUP` hot-swap. |

Additional built-in hygiene (see the [`mallops serve` reference](reference/serve.md) for the full
middleware order and status codes):

- **`GET /health`** is intentionally unauthenticated and exempt from timeout and concurrency limits
  so liveness probes do not fail with `503` under load. It exposes only `status`, `package` id, and
  `flavor`.
- **Metadata-only request logging:** `POST /predict` logs `method`, `path`, `status`, `latency_ms`,
  `req_bytes`, and `resp_bytes` at `INFO`. Request and response bodies are never logged.
- **Generic `500` errors:** predictor failures return `{"error": "prediction failed"}` to clients;
  internal details go only to `WARN` logs.
- **Timeout caveat for synchronous predictors:** `tokio::time::timeout` cannot preempt in-process
  synchronous computation inside `SmartcorePredictor`; bound batch sizes with `--max-body-bytes`
  (and tune `--max-concurrency`).

### TLS and authentication via reverse proxy

`mallops serve` speaks plain HTTP/1.1 with **no TLS, no connection caps, no rate limiting, and no
header-read timeouts**. In production:

1. **Keep `mallops serve` on `127.0.0.1`** (or an isolated private network) and place a reverse
   proxy (nginx, Caddy, Envoy, or a cloud load balancer) in front of it.
2. **Terminate TLS at the reverse proxy** and enforce connection limits, request-header timeouts
   (to defend against slowloris / slow-client attacks), and rate limiting there.
3. **Authenticate traffic:** if you need OIDC, JWT, mTLS, or per-client credentials, terminate
   authentication at the reverse proxy. Whenever `mallops serve` binds to `0.0.0.0` or any
   non-loopback address, **always enable `--auth-token-secret <NAME>`** as defense in depth.

Minimal nginx reverse-proxy pattern (TLS + bearer token forwarding + slow-client timeouts):

```nginx
server {
    listen 443 ssl http2;
    server_name infer.example.com;

    ssl_certificate     /etc/ssl/certs/infer.pem;
    ssl_certificate_key /etc/ssl/private/infer.key;

    client_max_body_size 10m;
    client_header_timeout 10s;
    client_body_timeout 15s;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_read_timeout 35s;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

## Reporting a vulnerability

Do **not** open a public GitHub issue for security vulnerabilities. Use GitHub's
[private vulnerability reporting](https://github.com/bighands2304/mallops/security/advisories/new)
(see `SECURITY.md` in the repository root).
