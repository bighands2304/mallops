# Pipeline YAML (`mallops.yaml`)

A `mallops.yaml` file declares a finite batch DAG (`blocks:`), where artifacts and lineage are stored (`store:`, `lineage:`), optionally which packaged output [`mallops serve`](../reference/serve.md) exposes over HTTP or gRPC (`serve:`), and optionally which [model registry](../reference/models.md) entry `mallops run` registers that package under (`register:`).

In marshmallow terms, the YAML file is the skewer: it decides which blocks go on and how they connect (each block's `in:` sets the order, not its place in the file). 🍡

Every configuration struct uses strict parsing (`deny_unknown_fields`): unknown keys, duplicate node IDs in `blocks:`, and duplicate port names in `blocks.<node>.in:` are rejected with file, line, and column diagnostics. YAML alias bombs and excessive nesting depth are also rejected.

## Top-level structure

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `version` | `u32` | — | Yes | Schema version. Must be `1`. |
| `name` | `string` | — | Yes | Pipeline name. Recorded in `runs/latest.json` and matched by `mallops serve`. |
| `store` | [`StoreConfig`](#store) | `{ kind: local, path: ./.mallops }` | No | Artifact store backend and location. |
| `lineage` | [`LineageConfig`](#lineage) | `[{ sink: json }]` | No | `off`, or a list of lineage sinks. |
| `blocks` | `map<string, BlockConfig>` | — | Yes | Batch DAG nodes keyed by node ID, which must match `[A-Za-z0-9_-]+`. Duplicate keys are rejected. |
| `serve` | [`ServeConfig`](#serve) | omitted | No | Optional serving settings (HTTP or gRPC) read by `mallops serve` (outside the DAG). |
| `register` <!-- md:since 0.2.0 --> | [`RegisterConfig`](#register) | omitted | No | Optional post-run model registration read by `mallops run` (requires `serve:`). |

Minimal valid pipeline:

```yaml
version: 1
name: hello
blocks:
  hello:
    use: core/noop
```

---

## `store`

Controls where content-addressed artifacts, cache entries (`cache/<key>.json`), lineage (`runs/<run-id>/lineage.json`), and `runs/latest.json` are stored.

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `kind` | `string` | `"local"` | No | Store backend. The CLI supports `local`, `memory` and `object` ([remote stores](../reference/store.md)). |
| `path` | `string` | `"./.mallops"` | No | Store directory for `local` (resolved relative to the directory containing `mallops.yaml`), URL for `object` (`s3://bucket/prefix`, …); ignored by `memory`. Supports `${env:NAME}`. |

!!! warning "`mallops serve` needs a persistent store"
    `store.kind: memory` is useful for ephemeral runs and tests, but `mallops serve` refuses it (`error: serve needs a persistent store`). Use `kind: local` (or `object` on a cloud URL) when serving packages.

---

## `lineage`

Set `lineage: off` to disable lineage emission, or provide a list of sink entries. When omitted, mallops defaults to a single `json` sink (`[{ sink: json }]`) that writes `runs/<run-id>/lineage.json` inside the store's metadata namespace.

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `sink` | `string` | — | Yes | Sink name. The CLI supports `json`, `sqlite` <!-- md:since 0.2.0 -->, `openlineage` <!-- md:since 0.2.0 --> and `mlflow` <!-- md:since 0.2.0 -->; see [Lineage sinks](../reference/lineage.md). |
| `with` | `any` (JSON value) | `null` | No | Sink-specific configuration. String values support `${env:NAME}` interpolation and `${secret:NAME}` validation. |

```yaml
# Disable lineage
lineage: off

# Explicit default
lineage:
  - sink: json

# JSON file plus a SQLite database (path relative to mallops.yaml; default <store.path>/lineage.db)
lineage:
  - sink: json
  - sink: sqlite
    with:
      path: lineage.db

# JSON file plus an OpenLineage backend (Marquez); url is the full endpoint
lineage:
  - sink: json
  - sink: openlineage
    with:
      url: http://localhost:5000/api/v1/lineage
      namespace: mallops          # default
      api_key_secret: MARQUEZ_KEY # optional, Bearer; https or loopback http only
      timeout_secs: 5             # default

# JSON file plus an MLflow tracking server (a run per pipeline run, nested run per node)
# Block `with:` and recorded `${env:…}` values are sent as MLflow params: credentials only as ${secret:NAME}
lineage:
  - sink: json
  - sink: mlflow
    with:
      tracking_uri: http://localhost:5000
      experiment: churn           # default: pipeline name; absolute path on Databricks
      token_secret: MLFLOW_TOKEN  # optional, Bearer; https or loopback http only
      timeout_secs: 5             # default
```

---

## `blocks.<node>`

Each key under `blocks:` defines one node in the batch DAG; the node ID must match `[A-Za-z0-9_-]+`. Nodes run in topological order (ties broken by node ID), with ready nodes scheduled concurrently up to `--jobs`.

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `use` | `BlockRef` (`string`) | — | Yes | Block identifier in `namespace/stage[.variant]` form (e.g. `std/ingest.csv`, `std/package`, `core/noop`). |
| `in` | `map<string, string>` | `{}` | No | Input port wiring: maps each input port name to `<node>.<output>`. Duplicate port keys are rejected. |
| `with` | `any` (JSON value) | `null` | No | Block-specific configuration validated by the block before execution. String values support `${env:NAME}` and `${secret:NAME}`. |
| `cache` | `bool` | omitted (enabled) | No | Set `cache: false` to bypass the cache for this node. |
| `seed` | `u64` | omitted | No | Optional 64-bit unsigned integer seed included in the node's cache key, `pipeline_hash`, and `BlockStarted` lineage event. |

### `use` rules

- Format: `namespace/stage` or `namespace/stage.variant`, where each segment starts with `[a-z0-9]` and contains only `[a-z0-9_-]`.
- Prefixes `wasm:`, `grpc:`, and `plugin/` are reserved and rejected in v0.1.
- Blocks with `Stage::Serve` cannot be placed in `blocks:` (`mallops validate` rejects them).
- Run [`mallops blocks list`](../reference/cli.md#mallops-blocks-list) to inspect every registered block ID and its declared ports.

### `in` port references (`<node>.<output>`)

Each entry maps a block's input port name to an upstream node's output port:

```yaml
eval:
  use: std/evaluate.classification
  in:
    model: model.model
    test: features.test
```

- Both `<node>` and `<output>` must be non-empty, exist, and satisfy the input port's `kind`, `formats`, and `flavors` constraints.
- Every required input port must be connected. Optional input ports (marked with `?` in `mallops blocks list`, such as `std/package`'s `preprocess?` and `metrics?`) may be omitted.
- **Skip propagation:** if an upstream node is skipped (for instance, a quality gate with `on_fail: skip`), any downstream node with a **required** input wired to that node is automatically skipped as well.
- `in:` values are **not** interpolated with `${env:NAME}`.

### `cache` and `seed`

- **Cache key:** when caching is enabled (node `cache` is not `false`, `--no-cache` is not set, and the block's `cache_policy()` returns `Deterministic`), the runtime hashes the block ID, block version, canonical JSON of `with:`, `seed`, sorted `(port, input ArtifactId)` pairs, and any block-supplied `extra_hash` (such as `watch_files` in [`std/external`](../reference/external.md)).
- Setting `cache: false` skips both cache lookup and cache recording for that node. Setting `cache: true` does not override a block whose `cache_policy()` returns `Uncacheable`.
- `blocks.<node>.seed` is tracked by the runtime for cache keys and lineage; blocks that accept a training or splitting seed in `with:` (such as `split.seed` in `std/preprocess.tabular` or `with.seed` in [`std/train.smartcore`](../reference/train-smartcore.md)) read it from `with:`.

---

## Environment variables and secrets

`mallops.yaml` supports two reference syntaxes inside string values:

| Syntax | Allowed locations | Valid `NAME` | When resolved | Where values go |
|---|---|---|---|---|
| `${env:NAME}` | `store.path`, `lineage[*].with`, `blocks.<node>.with` | `[A-Za-z0-9_]+` | At YAML load time | Substituted into config strings and cache keys; variables used in block `with:` strings are recorded in `runs/<id>/config.json` (`env` map), shown by `mallops runs`, and sent to MLflow as parent `env.<NAME>` params (excluding `MALLOPS_SECRET_*` with a warning). |
| `${secret:NAME}` | `lineage[*].with`, `blocks.<node>.with` (in `store.path`, syntax-checked and kept literal) | `[A-Za-z0-9_]+` | On demand via `Context::secret(NAME)` | Never expanded at load time; kept literal in config, cache keys, and lineage. |

- **Scope:** applies only to string values (recursively in objects/arrays) inside `store.path`, `lineage[*].with`, and `blocks.<node>.with`. Object keys, primitives, `name`, `use`, `in`, `serve`, and `register` are untouched.
- **Missing env vars & no re-scanning:** an unset `${env:NAME}` fails loading immediately; expanded text is never re-parsed for nested `${env:...}` or `${secret:...}` tokens.
- **Other `${...}` syntax:** expressions without `env:` or `secret:` (such as `${HOME}` or `${USER:-root}`) stay literal.
- **Secret isolation:** `${secret:NAME}` is syntax-checked at load time (`[A-Za-z0-9_]+`, closing `}` required) and left symbolic. At runtime, the CLI's `EnvSecretProvider` reads `MALLOPS_SECRET_<NAME>` into an opaque `Secret` (prints `***`, cannot be serialized) — see [Security: Secret handling](../security.md#secret-handling).

!!! warning "Never pass secrets through `${env:NAME}`"
    `${env:NAME}` values used in block `with:` strings are recorded in `runs/<id>/config.json` (`env` map), shown by `mallops runs compare` and `mallops runs list --json`, and sent to MLflow as `env.<NAME>` params on the parent run (in addition to entering cache keys, `std/external` workdir `config.json`, or logs). Always use `${secret:NAME}` (backed by `MALLOPS_SECRET_<NAME>`) for credentials and tokens. Names prefixed with `MALLOPS_SECRET_` are excluded from the recorded `env` map with a `warning:` on stderr, but should still be referenced via `${secret:…}` instead.

---

## `serve`

Optional top-level section read by [`mallops serve`](../reference/serve.md#precedence-and-defaults) — it sits **outside `blocks:`** ([ADR-0007 D5](../adr/0007-core-contracts-revision.md#d5-serve-outside-the-batch-dag)), since online serving is not a finite batch step.

- Fields: `package` (required `<node>.<output>` referencing a `package` output port), `host` (default `"127.0.0.1"`), `port` (default `8080`; `0` = OS-assigned), and `transport` <!-- md:since 0.2.0 --> (`http` or `grpc`, default `http`; see [gRPC endpoint](../reference/serve.md#grpc-endpoint)). CLI flags override `serve:`.
- `mallops run` never starts a server; it updates `runs/latest.json` when every node succeeds with zero skips, and `mallops serve` resolves `serve.package` from there (or from a registry reference `model:<name>@<version|stage>` or an explicit `PACKAGE_ID`).
- Placing `serve:` under `blocks:` fails schema parsing, and `Stage::Serve` blocks inside `blocks:` are rejected by `mallops validate`.

---

## `register`

<!-- md:since 0.2.0 -->

Optional top-level section that registers the `serve.package` artifact in the [model registry](../reference/models.md) at the end of a successful `mallops run`.

```yaml
serve:
  package: package.package
register:
  model: churn
```

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `model` | `string` | — | Yes | Registry model name (validated by `mallops validate` with the [model name rule](../reference/models.md#names)). Does not support `${env:NAME}`. |

- **Requires `serve:` and a persistent store:** `mallops validate` rejects `register:` without `serve:` (`register: needs a \`serve:\` section (its package is the one registered)`), and `mallops run` rejects `store.kind: memory` (or `object` on `memory://`) before running any block (`error: register: needs a persistent store`).
- **Same success condition as `runs/latest.json`:** registration runs only when every node finishes `Succeeded` with `0` skipped nodes. If a quality gate skips packaging or any node fails, nothing is registered.
- **Idempotent:** if any existing version of `register.model` already holds the same `package` `ArtifactId`, no new version is added (`<model>: package already version <N>, not registered`).
- **No auto-promote:** registered versions have no stage; promote explicitly with `mallops models promote <model> <version> production`.
- **Failure:** if registration fails after the run succeeded, `mallops run` exits `1` with ``error: run succeeded but register of model `<model>` failed``.

---

## Annotated example: `examples/churn/mallops.yaml`

Below is the exact pipeline from `examples/churn/mallops.yaml` (the Python/scikit-learn churn classifier). Validate it with `mallops validate` from `examples/churn/`.

```yaml
version: 1
name: churn-python
store: { path: .mallops/python }
blocks:
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  holdout: { use: std/ingest.csv, with: { path: data/holdout.csv } }
  validate:
    use: std/validate.tabular
    in: { data: raw.dataset }
    with:
      schema:
        - { name: customer_id, type: string }
        - { name: tenure_months, type: int64 }
        - { name: monthly_charges, type: float64 }
        - { name: support_calls, type: int64 }
        - { name: contract, type: string }
        - { name: churned, type: int64 }
      allow_extra_columns: false
      min_rows: 100
      checks:
        customer_id: { unique: true }
        tenure_months: { min: 0, max: 120, max_null_fraction: 0.0 }
        monthly_charges: { min: 0.0, max_null_fraction: 0.0 }
        contract: { allowed: [month, year] }
        churned: { allowed: [0, 1] }
  features:
    use: std/preprocess.tabular
    in: { data: validate.data }
    with:
      target: churned
      steps:
        - select: { columns: [tenure_months, monthly_charges, support_calls, contract] }
        - split: { test: 0.25, seed: 42 }
        - scale: { method: standard }
        - encode: { method: one_hot }
  model:
    use: std/external
    in: { train: features.train }
    with:
      command: ["python3", "./train.py"]
      inputs: { train: features }
      outputs: { model: model }
      flavor: sklearn-pickle
      watch_files: [train.py]
  eval:
    use: std/evaluate.classification
    in: { model: model.model, test: features.test }
    with: { gate: { metric: f1, min: 0.65 } }
  package:
    use: std/package
    in: { model: model.model, preprocess: features.transform, metrics: eval.metrics }
  score:
    use: std/predict.batch
    in: { package: package.package, data: holdout.dataset }
    with: { keep_columns: [customer_id] }
serve: { package: package.package }
```

### Node-by-node walkthrough

| Section / Node | Block | What it does |
|---|---|---|
| Top-level | — | Schema `version: 1`, pipeline `churn-python`, local store at `.mallops/python` (relative to `examples/churn/`), default `[{ sink: json }]` lineage. |
| `raw` | [`std/ingest.csv`](../reference/ingest.md) | Reads `data/customers.csv` and emits a Parquet `dataset` artifact (`raw.dataset`). |
| `holdout` | [`std/ingest.csv`](../reference/ingest.md) | Reads `data/holdout.csv` (unlabelled rows) in parallel with `raw`. |
| `validate` | [`std/validate.tabular`](../reference/validate.md) | Enforces schema, `allow_extra_columns: false`, `min_rows: 100`, uniqueness, ranges, and allowed values; emits `data` and `report`. |
| `features` | [`std/preprocess.tabular`](../reference/preprocess.md) | Keeps `churned` as target, selects 4 features, splits 75%/25% (`seed: 42`), fits `standard` scaling + `one_hot` encoding on `train`; emits `train`, `test`, and `transform`. |
| `model` | [`std/external`](../reference/external.md) | Runs `python3 ./train.py` with `flavor: sklearn-pickle` and `watch_files: [train.py]` for cache invalidation. (`mallops.smartcore.yaml` swaps only this node for [`std/train.smartcore`](../reference/train-smartcore.md).) |
| `eval` | [`std/evaluate.classification`](../reference/evaluate.md) | Scores `model.model` on `features.test` with gate `f1 >= 0.65` (default `on_fail: skip`). On gate failure, `eval` is skipped while still emitting its failed-gate `metrics` artifact. |
| `package` | [`std/package`](../reference/package.md) | Bundles `model.model`, optional `features.transform`, and optional `eval.metrics` into `package.package`. If `eval.metrics` carries a failed gate, `std/package` skips itself (`metrics gate failed`), leaving `runs/latest.json` untouched. |
| `score` | [`std/predict.batch`](../reference/predict-batch.md) | Runs batch inference on `holdout.dataset` using `package.package` (including its transform) and keeps `customer_id`. If `package` is skipped, skip propagates to `score` because `package` is a required input. |
| `serve` | [`mallops serve`](../reference/serve.md) | Top-level section outside `blocks:`; serves `package.package` on `127.0.0.1:8080` by default. |

---

## Common `validate` errors

`mallops validate` runs in two phases:

1. **Parse & interpolate:** YAML parsing, `version` check, and `${env:NAME}` expansion — stops at the first error.
2. **Validate & check backends:** single-pass DAG, port, config, `serve.package`, and `register` validation (prints **every** error at once), followed by store/lineage backend checks.

| Phase | Problem | Literal diagnostic | Fix |
|---|---|---|---|
| Parse | `serve:` inside `blocks:` | ``error: config error: mallops.yaml:5:5: blocks.serve: unknown field `package`, expected one of `use`, `in`, `with`, `cache`, `seed` at line 5 column 5`` | Move `serve:` to the top level outside `blocks:`. |
| Parse | Duplicate node or port | ``error: config error: mallops.yaml:4:3: blocks: duplicate key `raw` at line 4 column 3`` | Use unique names in `blocks:` and `in:`. |
| Parse | Missing `${env:NAME}` | ``error: config error: mallops.yaml: block `raw`: missing environment variable `DATA_DIR` `` | Export `DATA_DIR` before running `validate`, `graph`, or `run`. |
| Parse | Reserved `use:` prefix | ``error: config error: mallops.yaml:4:6: blocks.a: block reference `wasm:x.wasm`: wasm:, grpc: and plugin/ blocks are not supported in v0.1 at line 4 column 6`` | Use a registered `std/*` or `core/*` block (or `std/external`). |
| Validate | Invalid node id | ``error: blocks.prep.v2: invalid node id `prep.v2`: use only letters, digits, `_` and `-` `` | Rename the key under `blocks:` to match `[A-Za-z0-9_-]+` (`.` is reserved for `<node>.<output>` references). |
| Validate | Missing required input | `error: blocks.pkg.in.model: required input is not connected` | Wire the required port under `in:`. |
| Validate | Port kind/format/flavor mismatch | ``error: blocks.pkg.in.model: kind mismatch: `raw.dataset` produces kind `dataset`, formats ["parquet"], flavors [], input `model` accepts kind `model`, formats [], flavors []`` | Connect an output matching the input's `kind`, `formats`, and `flavors`. |
| Validate | Dependency cycle | ``error: blocks.c: dependency cycle between nodes `c`, `d` `` | Break the cycle so `blocks:` is a DAG. |
| Backends | Unsupported store or lineage sink | ``error: unsupported store kind `s3` (supported: `local`, `memory`, `object`)`` | Use `local`/`memory`/`object` for `store.kind` and `json`, `sqlite`, `openlineage`, `mlflow` or `off` for `lineage` ([details](../reference/lineage.md)). |

## See also

- [`mallops` CLI reference](../reference/cli.md) — every subcommand, global flag, and exit code
- [Getting started](getting-started.md) — running both churn variants end to end
- [Security and trust model](../security.md) — secret isolation and model flavor safety
