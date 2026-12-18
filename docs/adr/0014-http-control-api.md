# 0014 — HTTP control API

- Status: Proposed · 2026-12-18
- Refines: [0001](0001-modular-workspace.md), [0007](0007-core-contracts-revision.md)

## Context

Everything mallops does is reachable only through the CLI. Graphical tools (a pipeline editor, a lineage or registry viewer, a dashboard) and remote automation need the same operations over the network, with machine-readable output and progress of long runs. [SPEC](../SPEC.md) keeps a GUI out of the project ("a dashboard may come as a separate project"): mallops must offer the contract such a project builds on, not the GUI itself.

Constraints:

- `mallops.yaml` is trusted executable configuration ([ADR-0007](0007-core-contracts-revision.md) D7): an endpoint that writes it or starts a run is remote code execution.
- `mallops serve` is the data plane (`/predict`), often exposed to clients; it must not gain control-plane powers.
- Part of the logic the API needs lives in `mallops-cli` today (runs from lineage in `runs.rs`, deployments in `deploy.rs`), part in the core (`models`, `PipelineConfig::validate`, `BlockSpec`).
- `axum` 0.8 is already in the CLI binary through `serve-http`.

## Decision

### D1 — `mallops api`, a subcommand of the CLI

A new subcommand `mallops api [--host H] [--port P] [--token-secret NAME] [--allow-write] [--static-dir DIR] [--cors-origin ORIGIN]...` starts the control API for the pipeline given by `-f`, like every other command. One API process serves one pipeline file. It lives in `mallops-cli` (module `api`), with `axum` as a direct dependency of the CLI at the version already in the lock file. No new crate ([ADR-0001](0001-modular-workspace.md)): a `mallops-api` library is extracted only when a second consumer needs to embed the router.

Defaults: host `127.0.0.1`, port `7700` (`0` = OS-assigned). It never shares a process or a port with `mallops serve`.

### D2 — One code path for CLI and API

Each command is split into a function that returns a serializable report and a text renderer. `--json` on the CLI and the API return **the same types**, so the CLI output, the API and their snapshot tests cannot drift. Commands without `--json` (`models list|show`, `blocks list`, `graph`, `validate`) gain it. Logic the API needs moves out of the printing code but stays in `mallops-cli` unless it belongs to the core contracts (no new core API for this ADR).

### D3 — Endpoints, version 1

All under `/v1`, JSON in and out.

| Method | Path | CLI equivalent | Write |
|---|---|---|---|
| `GET` | `/v1/health` | — | |
| `GET` | `/v1/schema` | JSON Schema of `mallops.yaml` | |
| `GET` | `/v1/blocks` | `blocks list` (id, version, ports, `config_schema`) | |
| `GET` | `/v1/pipeline` | the pipeline as written (`${env:…}` and `${secret:…}` literal) + validated DAG (nodes, ports, edges) | |
| `POST` | `/v1/pipeline/validate` | `validate` on a submitted config, nothing saved | |
| `PUT` | `/v1/pipeline` | replace `mallops.yaml` after validation (atomic rename, `If-Match` on the file hash) | yes |
| `GET` | `/v1/runs` · `/v1/runs/{id}` | `runs list` | |
| `GET` | `/v1/runs/compare?a=&b=` | `runs compare` | |
| `POST` | `/v1/runs` | `run` (`jobs`, `no_cache`) | yes |
| `GET` | `/v1/runs/{id}/events` | progress as Server-Sent Events | |
| `POST` | `/v1/runs/{id}/cancel` | Ctrl-C on `run` | yes |
| `GET` | `/v1/artifacts/{id}` | manifest and lineage parents (never the payload) | |
| `GET` | `/v1/models` · `/v1/models/{name}` | `models list|show` | |
| `POST` | `/v1/models/{name}/versions` | `models register` | yes |
| `POST` | `/v1/models/{name}/versions/{n}/stage` | `models promote` | yes |
| `GET` | `/v1/deployments` | deployment records | |
| `POST` | `/v1/deployments/{name}/stop` | `deploy stop` | yes |

`gc`, `store verify` and `init` stay CLI-only. Validation errors carry the existing `ValidationError` `path` (for example `blocks.train.with.model`), so a client can point at the faulty node and field.

Errors: `{"error": {"code": "<snake_case>", "message": "…", "details": […]}}` with `400` invalid input, `401` missing or wrong token, `403` write endpoint without `--allow-write`, `404`, `409` conflict (file changed, a run already active, registry key exists), `422` pipeline invalid, `500` internal.

### D4 — Runs as child processes

`POST /v1/runs` starts `mallops run -f <file>` as a child of the same binary (as the deploy launcher already does), never in-process: a crashing block does not take the API down, and cancel is a signal. One active run per API process (`409` otherwise). `GET /v1/runs/{id}/events` streams the run status, its log lines and, when the lineage sink is `json` or `sqlite`, the node events read from the same source as `runs list`. With other sinks or `lineage: off` only status and logs are streamed.

### D5 — Security

The API is a local developer and operator tool, not an internet service.

- **Token always required**, read endpoints included: from `MALLOPS_SECRET_<NAME>` with `--token-secret NAME`, otherwise a random token is generated at startup and printed once with the URL to open. A web page in the user's browser cannot call a loopback API it has no token for (no CSRF to a code-executing endpoint). `Authorization: Bearer` only; no cookies.
- **Writes are off unless `--allow-write`.** Read-only is the safe default for viewers and dashboards.
- **Host header check**: only the bound host, `localhost` and loopback addresses are accepted, against DNS rebinding. Binding a non-loopback host logs a warning; TLS is left to a reverse proxy, as for `mallops serve`.
- **CORS off** by default; `--cors-origin` allows exact origins only, never `*`.
- Request bodies limited to 1 MiB. Secrets are never resolved in responses: the pipeline is returned as written and `${secret:…}` stays literal ([ADR-0007](0007-core-contracts-revision.md) D7). Artifact payloads are not served in v1.

### D6 — Static files for a client

`--static-dir DIR` serves the files in `DIR` at `/` (with `index.html` fallback), so a browser client is served from the same origin as the API without CORS. mallops ships no client: the directory is supplied by the user.

### D7 — Contract and versioning

- `/v1` changes are additive only: new endpoints, new optional fields. Clients must ignore unknown fields. Removing or changing a field or a status code needs `/v2`, served alongside `/v1` for at least one minor release.
- Response types derive `schemars::JsonSchema` (already a feature of the core); `GET /v1/schema/api` returns their JSON Schemas. A hand-written reference page, `docs/reference/api.md`, lists the endpoints. OpenAPI generation is deferred (it needs a new dependency).
- Every endpoint has an `insta` snapshot test of its response, shared with the matching `--json` CLI test (D2).

## Considered options

- **New crate `mallops-api` now**: cleaner for embedding, but no second consumer yet and ADR-0001 creates crates only with real code. Rejected for now.
- **Clients run the CLI with `--json`**: no server, but local only, one process per request and no streaming. Kept only as a by-product of D2.
- **gRPC (`tonic`)**: already a dependency, but browsers need grpc-web and a proxy. The fleet control plane stays gRPC ([SPEC](../SPEC.md)); this API is for tools and browsers.
- **GraphQL**: new dependencies and a schema language for a small, fixed set of resources. Rejected.
- **Endpoints in `mallops serve`**: one process fewer, but it mixes the exposed data plane with code-executing operations. Rejected.

## Consequences

- Any client (a GUI, a notebook, a CI job) can drive mallops without parsing text output; the text output of the CLI is no longer a contract.
- CLI commands are refactored into report + renderer before the API; this is most of the work, and every command gets `--json`.
- [SPEC](../SPEC.md) gains an `FR-API-*` section and the trust model a paragraph on the API; [ARCHITECTURE](../ARCHITECTURE.md) shows the API next to `serve`. The SPEC line keeping a GUI out of the project stays as is.
- Delivery order: read endpoints first (D3 rows without "yes"), then writes, runs and events.
- Not covered: users, roles, SSO, multi-tenancy, several pipelines per process, TLS, artifact downloads, fleet management.
