# Pipeline YAML (`mallops.yaml`)

A `mallops.yaml` file declares a finite batch DAG (`blocks:`), where artifacts and lineage are stored (`store:`, `lineage:`), and optionally which packaged output [`mallops serve`](../reference/serve.md) exposes over HTTP (`serve:`).

Every configuration struct uses strict parsing (`deny_unknown_fields`): unknown keys, duplicate node IDs in `blocks:`, and duplicate port names in `blocks.<node>.in:` are rejected with file, line, and column diagnostics. YAML alias bombs and excessive nesting depth are also rejected.

## Top-level structure

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `version` | `u32` | — | Yes | Schema version. Must be `1`. |
| `name` | `string` | — | Yes | Pipeline name. Recorded in `runs/latest.json` and matched by `mallops serve`. |
| `store` | [`StoreConfig`](#store) | `{ kind: local, path: ./.mallops }` | No | Artifact store backend and location. |
| `lineage` | [`LineageConfig`](#lineage) | `[{ sink: json }]` | No | `off`, or a list of lineage sinks. |
| `blocks` | `map<string, BlockConfig>` | — | Yes | Batch DAG nodes keyed by node ID. Duplicate keys are rejected. |
| `serve` | [`ServeConfig`](#serve) | omitted | No | Optional HTTP serving settings read by `mallops serve` (outside the DAG). |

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
| `kind` | `string` | `"local"` | No | Store backend. The CLI supports `local` and `memory`. |
| `path` | `string` | `"./.mallops"` | No | Store directory for `local` (ignored by `memory`). Resolved relative to the directory containing `mallops.yaml`. Supports `${env:NAME}`. |

!!! warning "`mallops serve` needs a persistent store"
    `store.kind: memory` is useful for ephemeral runs and tests, but `mallops serve` refuses it (`error: serve needs a persistent store`). Use `kind: local` when serving packages.

---

## `lineage`

Set `lineage: off` to disable lineage emission, or provide a list of sink entries. When omitted, mallops defaults to a single `json` sink (`[{ sink: json }]`) that writes `runs/<run-id>/lineage.json` inside the store's metadata namespace.

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `sink` | `string` | — | Yes | Sink name. The CLI currently supports `json`. |
| `with` | `any` (JSON value) | `null` | No | Sink-specific configuration. String values support `${env:NAME}` interpolation and `${secret:NAME}` validation. |

```yaml
# Disable lineage
lineage: off

# Explicit default
lineage:
  - sink: json
```

---

## `blocks.<node>`

Each key under `blocks:` defines one node in the batch DAG. Nodes run in topological order (ties broken by node ID), with ready nodes scheduled concurrently up to `--jobs`.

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
| `${env:NAME}` | `store.path`, `lineage[*].with`, `blocks.<node>.with` | `[A-Za-z0-9_]+` | At YAML load time | Substituted into config strings, cache keys, and `config.json`. |
| `${secret:NAME}` | `lineage[*].with`, `blocks.<node>.with` | `[A-Za-z0-9_]+` | On demand via `Context::secret(NAME)` | Never expanded at load time; kept literal in config, cache keys, and lineage. |

- **Scope:** interpolation applies **only** to `store.path`, `lineage[*].with`, and `blocks.<node>.with` (recursively across string values in nested objects and arrays; object keys, booleans, numbers, `name`, `use`, `in`, and `serve` are untouched).
- **Missing env vars:** an unset `${env:NAME}` fails loading immediately and names the file, section/block, and variable.
- **No re-scanning:** text substituted from `${env:NAME}` is never re-parsed for nested `${env:...}` or `${secret:...}` tokens.
- **Other `${...}` syntax:** expressions without the `env:` or `secret:` prefix (such as `${HOME}` or `${USER:-root}`) stay literal.
- **Secret isolation:** `${secret:NAME}` is syntax-checked at load time (`[A-Za-z0-9_]+`, closing `}` required) and left symbolic so secret values never leak into `config_hash`, `config.json`, or lineage. At runtime, the default `EnvSecretProvider` resolves `NAME` from the `MALLOPS_SECRET_<NAME>` environment variable into an opaque `Secret` that prints as `***` and cannot be serialized.

!!! warning "Never pass secrets through `${env:NAME}`"
    `${env:NAME}` values are expanded into `with:` at load time and can end up in block working files (`config.json` for `std/external`) or logs. Always use `${secret:NAME}` (backed by `MALLOPS_SECRET_<NAME>`) for credentials and tokens.

---

## `serve`

Optional top-level section consumed by [`mallops serve`](../reference/serve.md).

| Field | Type | Default | Required | Description |
|---|---|---|:---:|---|
| `package` | `string` | — | Yes | Reference `<node>.<output>` to a `package`-kind output port in `blocks:`. |
| `host` | `string` | `"127.0.0.1"` | No | Bind address. Overridden by `mallops serve --host`. |
| `port` | `u16` | `8080` | No | Bind port (`0` = OS-assigned). Overridden by `mallops serve --port`. |

!!! warning "`serve:` sits outside `blocks:`"
    Online serving is a long-running HTTP server, not a finite batch step ([ADR-0007 D5](../adr/0007-core-contracts-revision.md#d5-serve-outside-the-batch-dag)). Placing `serve:` under `blocks:` fails schema parsing with `blocks.serve: unknown field 'package'`, and registering a `Stage::Serve` block in `blocks:` is rejected by `mallops validate`.

`mallops run` never starts a server; it executes the batch DAG and updates `runs/latest.json` when all nodes succeed with zero skips. `mallops serve` then resolves `serve.package` from `runs/latest.json` (or accepts an explicit `PACKAGE_ID` on the command line).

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

- **Top-level (`version`, `name`, `store`)**: declares schema version `1` and pipeline `churn-python`. `store.kind` defaults to `local` and `store.path` is overridden to `.mallops/python` (resolved relative to `examples/churn/`). `lineage` is omitted, so it defaults to `[{ sink: json }]`.
- **`raw` ([`std/ingest.csv`](../reference/ingest.md))**: reads `data/customers.csv` (relative to `mallops.yaml`) and emits a Parquet `dataset` artifact on output port `dataset`.
- **`holdout` ([`std/ingest.csv`](../reference/ingest.md))**: reads `data/holdout.csv` (unlabelled customers for batch scoring) in parallel with `raw` since neither depends on the other.
- **`validate` ([`std/validate.tabular`](../reference/validate.md))**: takes `raw.dataset` on input `data`, enforces exact column names/types (`allow_extra_columns: false`), at least 100 rows, uniqueness on `customer_id`, numeric bounds/null limits, and allowed values on `contract` and `churned`. Emits `data` (validated dataset) and `report` (metrics).
- **`features` ([`std/preprocess.tabular`](../reference/preprocess.md))**: takes `validate.data`, keeps `churned` as the target, drops `customer_id` via `select`, splits 75%/25% deterministically (`seed: 42`), fits a standard scaler and one-hot encoder on the training split, and emits `train` (`features`), `test` (`features`), and `transform` (`transform`).
- **`model` ([`std/external`](../reference/external.md))**: wires `features.train` into dynamic input `train`, runs `["python3", "./train.py"]`, and commits its output as `model` with flavor `sklearn-pickle`. `watch_files: [train.py]` hashes `train.py` into the cache key so code edits invalidate the cache. (The pure-Rust variant `examples/churn/mallops.smartcore.yaml` swaps only this node for [`std/train.smartcore`](../reference/train-smartcore.md).)
- **`eval` ([`std/evaluate.classification`](../reference/evaluate.md))**: evaluates `model.model` against `features.test` and enforces the quality gate `f1 >= 0.65` (default `on_fail: skip`). If the gate fails, `eval` is skipped, which propagates skip to `package` and `score` and leaves `runs/latest.json` untouched.
- **`package` ([`std/package`](../reference/package.md))**: bundles `model.model`, optional `features.transform`, and optional `eval.metrics` into a self-contained `package` artifact (`package.package`).
- **`score` ([`std/predict.batch`](../reference/predict-batch.md))**: loads `package.package` (including its fitted preprocessing transform) and runs batch inference on `holdout.dataset`, carrying `customer_id` into the output `predictions` dataset.
- **`serve` ([`mallops serve`](../reference/serve.md))**: top-level section outside `blocks:`. Points to `package.package` with default `host: 127.0.0.1` and `port: 8080`.

### Standard block references

| Block(s) | Reference |
|---|---|
| [`std/ingest.csv`, `std/ingest.parquet`](../reference/ingest.md) | Ingest blocks (CSV and Parquet ingestion) |
| [`std/preprocess.tabular`](../reference/preprocess.md) | Tabular preprocessing block |
| `std/validate.tabular` | [`std/validate.tabular`](../reference/validate.md) |
| `std/train.smartcore` | [`std/train.smartcore`](../reference/train-smartcore.md) |
| `std/external` | [`std/external`](../reference/external.md) |
| `std/evaluate.classification`, `std/evaluate.regression`, `std/evaluate.clustering` | [`std/evaluate`](../reference/evaluate.md) |
| `std/package` | [`std/package`](../reference/package.md) |
| `std/predict.batch` | [`std/predict.batch`](../reference/predict-batch.md) |

---

## Common `validate` errors

`mallops validate` runs in two phases: YAML parsing + `${env:NAME}` interpolation (fails on the first syntax/schema error with file, line, and column), followed by single-pass pipeline validation (prints **every** DAG, port, config, and `serve.package` error at once) and backend checks.

| Problem | Example diagnostic | Fix |
|---|---|---|
| `serve:` placed inside `blocks:` | ``error: config error: mallops.yaml:5:5: blocks.serve: unknown field `package`, expected one of `use`, `in`, `with`, `cache`, `seed` `` | Move `serve:` to the top level outside `blocks:`. |
| Unsupported `version` | `error: config error: mallops.yaml: unsupported version 2 (expected 1)` | Set `version: 1`. |
| Duplicate node or input port | ``error: config error: mallops.yaml:...: duplicate key `raw` `` | Give every node in `blocks:` and every port in `in:` a unique name. |
| Missing `${env:NAME}` variable | ``error: config error: mallops.yaml: block `raw`: missing environment variable `DATA_DIR` `` | Export `DATA_DIR` before running `validate`, `graph`, or `run`. |
| Malformed `${env:}` / `${secret:}` | ``error: config error: mallops.yaml: block `a`: invalid name `A-B` in `${secret:A-B}`: expected [A-Za-z0-9_]+`` | Use only ASCII letters, digits, and underscores, with a closing `}`. |
| Reserved `use:` prefix | `error: config error: ... wasm:, grpc: and plugin/ blocks are not supported in v0.1` | Use a registered `std/*` or `core/*` block (or `std/external`). |
| Unknown block ID | ``error: blocks.a.use: unknown block `std/nonexistent` `` | Check available IDs with `mallops blocks list`. |
| Bad port reference format | ``error: blocks.b.in.data: invalid reference `raw`: expected `<node>.<output>` `` | Reference both node and output port (`raw.dataset`). |
| Unknown upstream node or output port | ``error: blocks.b.in.model: unknown upstream node `missing` `` / ``unknown output port `foo` on node `raw` `` | Match an existing node key under `blocks:` and one of its declared outputs. |
| Missing required input | `error: blocks.pkg.in.model: required input is not connected` | Wire the required port under `in:`. |
| Port kind / format / flavor mismatch | ``error: blocks.pkg.in.model: kind mismatch: `raw.dataset` produces kind `dataset`, ... input `model` accepts kind `model`, ...`` | Connect an output port whose `kind`, `format`, and `flavor` match the input port. |
| Dependency cycle | ``error: blocks.c: dependency cycle between nodes `c`, `d` `` | Break the cycle so `blocks:` forms a DAG. |
| `serve.package` wrong kind | ``error: serve.package: `d.out` has kind `blob`, expected `package` `` | Point `serve.package` at a `std/package` output (e.g. `package.package`). |
| Unsupported store or lineage sink | ``error: unsupported store kind `s3` (supported: `local`, `memory`)`` | Use `local` or `memory` for `store.kind`, and `json` or `off` for `lineage`. |

!!! tip "All errors in one pass"
    Once YAML syntax and `${env:NAME}` expansion succeed, `mallops validate` collects every graph, config, and port error in one pass and prints one `error: <path>: <message>` line per issue before exiting with code `1`.

## See also

- [`mallops` CLI reference](../reference/cli.md) — every subcommand, global flag, and exit code
- [Getting started](getting-started.md) — running both churn variants end to end
- [Security and trust model](../security.md) — secret isolation and model flavor safety
