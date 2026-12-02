# Security and trust model

mallops enforces explicit trust boundaries rather than claiming universal sandboxing. This page documents what mallops trusts, what it isolates, and how to harden deployments — see [ADR-0007 D7](adr/0007-core-contracts-revision.md#d7-explicit-trust-model-and-corrected-nfr-4) and [SPEC §4.1 Trust model](SPEC.md#41-trust-model).

!!! note "Summary"
    - **`mallops.yaml` and artifact stores are trusted code**: `mallops run` executes with your user's privileges.
    - **Inspection commands never execute**: `validate`, `graph`, `blocks list`, and `store verify` never run blocks, spawn external processes, or create the store.
    - **No sandbox in v0.1**: native blocks, `std/external`, and code-executing model flavors run unsandboxed; isolate untrusted workloads with a container, VM, or unprivileged OS user.
    - **Harden `mallops serve`**: it blocks code-executing flavors by default, speaks plain HTTP/1.1, and must sit behind a TLS-terminating reverse proxy in production.

## Trust and isolation boundaries

| Component | v0.1 status | Trust / isolation | Execution boundary |
|---|---|---|---|
| `mallops.yaml` (pipeline manifest) | Available | **Trusted** (not isolated) | Static parse for inspection commands; `mallops run` executes with your user's privileges. |
| Native Rust blocks (`mallops-std`, custom `Block`) | Available | **Not isolated** | In-process, full host privileges. |
| External CLI blocks (`std/external`) | Available | **Not isolated** | Host subprocess running as your user (`command:`). |
| Data-only model flavors (`smartcore-*`, `onnx`, `safetensors`, `skops`) | `smartcore-*` available | **No code execution** | `executes_code() == false`; pure-data deserialization. |
| Code-executing model flavors (`pickle`, `joblib`, `sklearn-pickle`, `torchscript`) | `sklearn-pickle` available | **Not isolated** | Host Python worker subprocess as your user; blocked in `serve` unless `--trust-unsafe-flavors`. |
| WASM component plugins ([ADR-0003](adr/0003-plugins-wasm-and-grpc.md)) | Planned (post-v0.1) | **Isolated** (sandboxed) | Capability-restricted sandbox; not available in v0.1. |
| gRPC plugins ([ADR-0003](adr/0003-plugins-wasm-and-grpc.md)) | Planned (post-v0.1) | **Not isolated** | External host or remote process (not sandboxed by mallops). |

## Trust model

### `mallops.yaml` is trusted code

Running `mallops run` is equivalent to executing a build script with your user's privileges:

- Native Rust blocks execute in-process.
- `std/external` runs arbitrary configured executables (`command:`) on the host.
- `std/evaluate.*` and `std/predict.batch` load models from the store with unsafe flavors enabled, so code-executing flavors (such as `sklearn-pickle`) execute code during `mallops run`.
- `mallops run` spawns `git rev-parse HEAD` (best-effort, in the directory of `mallops.yaml`) to record the commit in lineage.

Only run `mallops.yaml` files and artifact stores you trust.

### Non-execution guarantee (`validate` and `graph`)

Inspection commands **never** execute blocks, spawn external processes (not even `git`), or create the artifact store directory.

| Command | Behavior |
|---|---|
| `mallops validate`, `mallops graph` | Parse `mallops.yaml` (expanding `${env:NAME}`, leaving `${secret:NAME}` symbolic) and run static DAG and config validation only. |
| `mallops blocks list` | Print registered block specs only. |
| `mallops store verify <id>` | Open an existing local store and recompute the BLAKE3 `ArtifactId`. |

Store and artifact integrity invariants (`ArtifactId` domain hashing, `RelPath` validation, read-only `0444`/`0555` store layout, and mandatory `store.verify` on package load) are specified in [ADR-0007 D1/D3](adr/0007-core-contracts-revision.md#d1-canonical-artifactid-encoding-without-produced_by), [SPEC §6](SPEC.md#6-artifact-contract), and the [`std/package` reference](reference/package.md).

## Process hygiene is not a sandbox

`std/external` applies defensive guard rails against accidents:

- Direct `argv` launch (no shell, `stdin` null).
- Cleared environment passing only `PATH`, `SYSTEMROOT` on Windows, `MALLOPS_PIPELINE_DIR`, and explicitly allowlisted `env:`/`secrets:`.
- Private `0700` workdir with read-only inputs and strict `RelPath`/symlink checks.
- Process-group `SIGKILL` on timeout on Unix.

The Python predictor likewise clears its worker environment and strips the payload directory from `sys.path` before importing stdlib modules.

!!! tip "Isolating untrusted code or models"
    Process hygiene does not prevent a malicious script or model from accessing the filesystem or network with your user's privileges.
    To isolate untrusted workloads, run inside a container, VM, or dedicated unprivileged OS user.
    See the [`std/external` reference](reference/external.md).

## Model flavors and `--trust-unsafe-flavors`

Every [`Predictor`](reference/predictor.md) declares `executes_code() -> bool`:

| Command | Unsafe-flavor policy |
|---|---|
| `mallops serve` | Defaults `trust_unsafe_flavors` to `false`; refuses code-executing flavors at startup and on every `SIGHUP` hot-swap unless `--trust-unsafe-flavors` is passed. |
| `mallops run` | Treats the pipeline and store as trusted; `std/evaluate.*` and `std/predict.batch` allow code-executing flavors without extra flags. |

!!! warning "Code-executing model flavors"
    Some model formats execute arbitrary code when deserialized — including **`pickle`**, **`joblib`**, **`sklearn-pickle`**, and **`torchscript`**.
    Only pass `--trust-unsafe-flavors` for packages you built or obtained from a trusted provenance chain.

!!! tip "Prefer data-only model formats"
    - **`smartcore-*`** (available in v0.1 — all 13 flavors from `std/train.smartcore`): pure-data JSON with `executes_code() == false` (see [ADR-0010](adr/0010-smartcore-model-format.md) for format validation details).
    - **`onnx`**, **`safetensors`**, **`skops`**: recommended non-executing formats for portable and Python-trained models.
    - Cryptographic package signing (`FR-PKG-3`) is planned for v0.3.

!!! warning "Training data embedded in `smartcore-knn-*` and `smartcore-kmeans`"
    Per [ADR-0010 D3](adr/0010-smartcore-model-format.md#d3-trust-availability-and-data-sensitivity), `smartcore-knn-*` serializes all training rows into `model.json`, and `smartcore-kmeans` serializes per-row cluster assignments.
    Do **not** package or distribute `kNN` or `k-means` models trained on sensitive data.

## Secret handling

| Syntax | Resolution | Enters `config_hash` / cache keys? |
|---|---|---|
| `${env:NAME}` | Expanded at YAML load time from the host environment. | Yes |
| `${secret:NAME}` | Stays symbolic in YAML; resolved on demand via `ctx.secret("NAME")` (reading `MALLOPS_SECRET_<NAME>` in the CLI). | No |

Runtime protections for secrets:

- `Secret` renders `"***"` for `Debug`/`Display`, deliberately does not implement `serde::Serialize`, and requires explicit `.expose()`.
- Secrets never enter `config.json`, `config_hash`, cache keys, logs, workdir files, artifact payloads, or lineage sinks.
- `std/external` rejects `${secret:...}` in `with:`; declare names under `secrets:` instead so values are injected via child env and redacted to `***` in captured logs.
- `mallops serve --auth-token-secret <NAME>` hashes the token with BLAKE3 on startup, discards the raw `Secret`, and compares bearer tokens in constant time.

## Hardening `mallops serve`

Built-in protections in `mallops serve` (see the [`mallops serve` reference](reference/serve.md) for all flags, defaults, middleware order, status codes, and timeout caveats):

- Binds to `127.0.0.1:8080` by default.
- Enforces body-size, request-timeout, concurrency, bearer-auth, and unsafe-flavor gates.
- Leaves `GET /health` unauthenticated so liveness probes stay healthy under load.
- Never logs request/response bodies and never echoes internal `500` details to clients.

!!! warning "Do not expose `mallops serve` without a reverse proxy"
    `mallops serve` speaks plain HTTP/1.1 with **no TLS, no connection caps, no rate limiting, and no header-read timeouts**.
    Never expose it directly to untrusted networks.

!!! tip "Recommended production setup"
    1. **Keep `mallops serve` on `127.0.0.1`** (or an isolated private network) behind a reverse proxy (nginx, Caddy, Envoy, or a cloud load balancer).
    2. **Terminate TLS at the reverse proxy** and enforce connection limits, request-header timeouts (slow-client defense), and rate limiting there.
    3. **Authenticate traffic** (OIDC, JWT, mTLS) at the reverse proxy; whenever `mallops serve` binds to a non-loopback address, **always enable `--auth-token-secret <NAME>`** as defense in depth.

### Minimal nginx reverse-proxy pattern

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

See [`SECURITY.md`](https://github.com/bighands2304/mallops/blob/dev/SECURITY.md) for scope, private vulnerability reporting, and the 90-day coordinated disclosure process.
