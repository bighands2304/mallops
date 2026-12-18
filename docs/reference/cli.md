# `mallops` CLI

Command-line interface for validating, inspecting, running, and serving pipelines defined in [`mallops.yaml`](../guides/pipeline-yaml.md).

```bash
mallops [OPTIONS] <COMMAND>
```

## Global flags

Global flags are accepted either before or after the subcommand.

| Flag | Default | Description |
|---|---|---|
| `-f`, `--file <FILE>` | `mallops.yaml` | Path to the pipeline YAML file. Ignored by `init` and `blocks list`. |
| `-v`, `--verbose` | `false` | Set stderr log level to `DEBUG`. Without `-v`, `serve` logs at `INFO` and all other subcommands log at `WARN`. |
| `-h`, `--help` | — | Print help for `mallops` or for a subcommand. |
| `-V`, `--version` | — | Print the `mallops` version (top-level only). |

!!! note "Relative paths"
    For commands that read a store or run blocks (`run`, `serve`, `models`, `runs`, `gc`, `store verify`), relative paths in `store.path`, `lineage[*].with.path` and block `with:` configs resolve against the directory containing `--file`, not the caller's working directory.

## Subcommands overview

| Command | Reads `--file` | Executes code | Writes store | Purpose |
|---|:---:|:---:|:---:|---|
| [`init`](#mallops-init) | No | No | No | Scaffold a minimal runnable `mallops.yaml`. |
| [`validate`](#mallops-validate) | Yes | No | No | Parse and validate YAML, ports, types, configs, and backends. |
| [`run`](#mallops-run) | Yes | Yes | Yes | Execute the batch DAG, commit artifacts, record `runs/<id>/config.json`, update `runs/latest.json`. |
| [`serve`](#mallops-serve) | Yes | Flavor-dependent | No | Serve a packaged model over HTTP or gRPC <!-- md:since 0.2.0 --> (see [`mallops serve`](serve.md)). |
| [`models`](#mallops-models) | Yes | No | Yes (registry only) | Model registry: register, list, show, promote (see [`mallops models`](models.md)). |
| [`runs`](#mallops-runs) | Yes | No | No | List and compare recorded pipeline runs (lineage, config, artifacts, metrics). |
| [`gc`](#mallops-gc) | Yes | No | With `--delete` | Remove unreferenced artifacts and stale cache entries (dry-run by default). |
| [`deploy`](#mallops-deploy) | Directory only | Yes (stops processes/containers) | No | Stop a deployment started by a `std/deploy.*` block (see [`std/deploy`](deploy.md)). |
| [`graph`](#mallops-graph) | Yes | No | No | Print the validated DAG as Mermaid or Graphviz DOT. |
| [`blocks list`](#mallops-blocks-list) | No | No | No | List every block registered in the CLI. |
| [`store verify`](#mallops-store-verify) | Yes | No | No | Recompute and verify the BLAKE3 digest of a stored artifact. |

Inspection commands (`validate`, `graph`, `blocks list`, `runs`, `store verify`, and `init`) never execute blocks or spawn subprocesses — see [Non-execution guarantee](../security.md#non-execution-guarantee-validate-and-graph).

---

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success. For `run`, includes runs where one or more nodes were skipped (as long as no node failed or was cancelled). |
| `1` | Runtime, configuration, validation, store, or server error. Validation prints every error on stderr as `error: <path>: <message>`. |
| `2` | Invalid CLI syntax or unknown flag (reported by the argument parser). |
| `130` | `run` only: second `Ctrl-C` while a cancelled run is still stopping. |

---

## `mallops init`

Scaffolds a minimal runnable `mallops.yaml` containing two chained `core/noop` nodes (`hello` → `world`).

```bash
mallops init [DIR]
```

| Argument | Default | Description |
|---|---|---|
| `DIR` | `.` | Target directory. Created recursively if it does not exist. |

`init` never overwrites an existing `mallops.yaml`; if the file already exists, it exits with code `1`.

```bash
mallops init demo
# created demo/mallops.yaml

mallops init demo
# error: demo/mallops.yaml already exists
```

Generated `demo/mallops.yaml`:

```yaml
version: 1
name: hello

blocks:
  hello:
    use: core/noop
  world:
    use: core/noop
    in:
      in: hello.out
```

---

## `mallops validate`

Parses `--file`, expands `${env:NAME}` references, validates the DAG and every block's `with:` configuration in a single pass, and checks that `store.kind` and `lineage` sinks are supported by the CLI.

```bash
mallops validate [-f <FILE>]
```

- After YAML parsing and `${env:NAME}` interpolation succeed (which stop at the first syntax, schema, version, or missing-env error), reports **all** graph, port, config, `serve.package`, and `register` (`serve:` presence and `register.model` name) errors in one pass.
- Rejects unsupported `store.kind` (supported: `local`, `memory`, `object`; `object` only in a build with the `store-remote` feature, the default) and unsupported `lineage` sinks (supported: `json`, `sqlite` <!-- md:changed 0.2.0 -->, `openlineage` <!-- md:changed 0.2.0 -->, `mlflow` <!-- md:changed 0.2.0 -->, or `lineage: off`). A `sqlite` sink on a `memory` or `object` store needs an explicit `path`; an `openlineage` sink needs `with.url`, and `api_key_secret` only over `https` or loopback `http`; an `mlflow` sink needs `with.tracking_uri`, and `token_secret` only over `https` or loopback `http`; see [Lineage sinks](lineage.md#openlineage) and [MLflow](lineage.md#mlflow). `run` resolves the secret and reports `lineage sink openlineage: <cause>` or `lineage sink mlflow: <cause>` at startup.
- Never executes blocks, spawns subprocesses, or creates the store directory.

```bash
mallops validate
# ok: churn-python (8 blocks)

mallops validate -f mallops.smartcore.yaml
# ok: churn-smartcore (8 blocks)
```

See [Common `validate` errors](../guides/pipeline-yaml.md#common-validate-errors) for diagnostic examples.

---

## `mallops run`

Validates `--file`, opens (or creates) the configured artifact store, and executes the batch DAG concurrently.

```bash
mallops run [-f <FILE>] [--jobs <JOBS>] [--no-cache]
```

| Option | Default | Description |
|---|---|---|
| `--jobs <JOBS>` | Available CPU parallelism (`1` if unavailable; `0` is treated as `1`) | Maximum number of blocks executing concurrently. |
| `--no-cache` | `false` | Bypass the content-addressed cache for the entire run: every node executes and no cache entry is read or written. |

### Behavior

- **Working directory:** changes into the directory of `--file` before opening the store and running blocks, so relative paths in `store.path`, `lineage[*].with.path` and block configs resolve against the pipeline file.
- **Lineage & git commit:** runs `git rev-parse HEAD` (best effort) in the pipeline directory and records it in the `RunStarted` lineage event.
- **Cancellation:** `Ctrl-C` (`SIGINT`) or, on Unix, `SIGTERM` or `SIGHUP` cancel the run cooperatively so blocks (such as [`std/external`](external.md)) can stop child processes cleanly; running nodes end `cancelled` and the exit code is `1`. A second `Ctrl-C` exits immediately with code `130`, for a block that ignores the cancel.
- **Output format:** prints one line per node in topological order (`<node> <status>[ (cached)] <ms>ms[: <detail>]`), followed by a run summary line with the ULID run ID and per-status counts.
- **`runs/<run-id>/config.json`:** <!-- md:since 0.2.0 --> written in store metadata for every completed run (including failed, cancelled, and skipped runs; omitted only if `Runtime::run` itself returns an error and produces no run ID). Records `{"v":1,"pipeline":"<name>","blocks":{…},"env":{…}}`, where `blocks` is serialized as written in the YAML (`${env:…}` and `${secret:…}` stay literal) and `env` records the resolved string values of `${env:NAME}` variables referenced in block `with:` strings (always present on new runs, even `{}`; variables used only in `store.path`, `lineage[*].with`, or unused in `with:` are omitted; `${secret:…}` is never recorded, and `MALLOPS_SECRET_*` names are excluded with a `warning:` on stderr). Write errors log a `warning:` on stderr and never fail the run.
- **`runs/latest.json`:** updated in store metadata only when every node succeeds and `0` nodes are skipped. If any node is skipped (for example, a failed quality gate with `on_fail: skip`), the CLI prints `latest.json not updated: <N> skipped` and exits `0`. If any node fails or is cancelled, `runs/latest.json` is not updated and the CLI exits `1`.
- **Automatic model registration (`register:`):** <!-- md:since 0.2.0 --> when the pipeline defines a top-level [`register: { model: <name> }`](../guides/pipeline-yaml.md#register) section, `mallops run` checks that the store is persistent before executing any block (`error: register: needs a persistent store` on `memory` or `memory://`). After a completely successful run (same condition as `runs/latest.json`), it registers the `serve.package` output under `<name>` with the run ID (printing `<name>: registered version <N>`). Registration is idempotent: if any existing version already holds that package ID, it prints `<name>: package already version <N>, not registered` and does not create a duplicate version. New versions are never auto-promoted (use [`mallops models promote`](models.md)). If registration fails after the run succeeded, the CLI exits `1` with ``error: run succeeded but register of model `<name>` failed``.

### Example

Running the pure-Rust churn pipeline (`examples/churn/mallops.smartcore.yaml`):

```bash
mallops run -f mallops.smartcore.yaml --jobs 2
```

```text
holdout succeeded 48ms
raw succeeded 47ms
validate succeeded 26ms
features succeeded 45ms
model succeeded 23ms
eval succeeded 16ms
package succeeded 28ms
score succeeded 17ms
run 01M8V9721GP8Z4RW0VAV8NRSY8: 8 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled
```

Re-running without changes hits the cache for every node (`0 executed, 8 cached`; see [Getting started](../guides/getting-started.md#run-and-observe-cache-hits)). Pass `--no-cache` to force re-execution without reading or writing cache entries.

---

## `mallops serve`

Serves a packaged model over HTTP (`GET /health`, `GET /ready` <!-- md:since 0.2.0 -->, `POST /predict`) or gRPC (`mallops.v1.Predictor/Predict`, `grpc.health.v1.Health`, via `--transport grpc` or `serve.transport: grpc` <!-- md:since 0.2.0 -->; one transport per process, default `http`) outside the batch DAG.

```bash
mallops serve [PACKAGE_ID | model:<name>@<version|stage>] [--transport <http|grpc>] [OPTIONS]
```

- **Package source:** without a positional argument, resolves `serve.package` from `runs/latest.json`; with `model:<name>@<version|stage>` <!-- md:since 0.2.0 --> (`stage` = `staging | production | archived`), resolves from the [model registry](models.md) without requiring `serve:` or `runs/latest.json` (`model:<name>` without `@` is an error); with an explicit `PACKAGE_ID`, loads that artifact directly.
- **Transport:** <!-- md:since 0.2.0 --> `--transport <http|grpc>` selects the protocol (`http` by default, overriding `serve.transport`).
- **Precedence:** CLI flags > `serve:` in `mallops.yaml` > defaults. Requires a persistent store (`store.kind: local`, or `object` on a cloud URL) and logs at `INFO` by default.
- **Signals:** `Ctrl-C` / `SIGTERM` shuts down gracefully; on Unix, `SIGHUP` reloads `runs/latest.json` or re-resolves `model:<name>@<version|stage>` (ignored when an explicit `PACKAGE_ID` was given).
- See the [`mallops serve` reference](serve.md) for all flags, defaults, HTTP and gRPC endpoints, dynamic batching, bearer auth, `SIGHUP` hot-swap behavior, and reverse-proxy guidance.

---

## `mallops deploy`

<!-- md:since 0.2.0 -->

```bash
mallops deploy stop <name>
```

Stops the deployment `<name>` started by [`std/deploy.local` / `std/deploy.docker`](deploy.md) and removes its record in `.mallops-deploy/` (next to `--file`). Prints a one-line outcome; an unknown name exits with `1`.

---

## `mallops graph`

Validates `--file` without executing blocks and prints the DAG in topological node order. Unlike `validate` and `run`, `graph` does **not** check `store.kind` or `lineage` sink support.

```bash
mallops graph [-f <FILE>] [--format <mermaid|dot>]
```

| Option | Default | Description |
|---|---|---|
| `--format <FORMAT>` | `mermaid` | Output format: `mermaid` (`flowchart TD`) or `dot` (Graphviz `digraph`). |

!!! note "`serve:` is not in the DAG"
    `mallops graph` validates `serve.package` if present, but `serve:` is never rendered as a DAG node.

### Example

```bash
mallops graph
```

Mermaid nodes use synthetic ids (`n0`, `n1`, …) in topological order; the label shows the real node id and block, so node names like `end` or `graph` never clash with Mermaid keywords.

```text
flowchart TD
  n0["holdout<br/>std/ingest.csv"]
  n1["raw<br/>std/ingest.csv"]
  n2["validate<br/>std/validate.tabular"]
  n3["features<br/>std/preprocess.tabular"]
  n4["model<br/>std/external"]
  n5["eval<br/>std/evaluate.classification"]
  n6["package<br/>std/package"]
  n7["score<br/>std/predict.batch"]
  n1 -->|data| n2
  n2 -->|data| n3
  n3 -->|train| n4
  n4 -->|model| n5
  n3 -->|test| n5
  n5 -->|metrics| n6
  n4 -->|model| n6
  n3 -->|preprocess| n6
  n0 -->|data| n7
  n6 -->|package| n7
```

Pass `--format dot` for Graphviz DOT output:

```bash
mallops graph -f mallops.smartcore.yaml --format dot
# digraph "churn-smartcore" {
#   "holdout" [label="holdout\nstd/ingest.csv"];
#   ...
```

---

## `mallops blocks list`

Prints every block registered in the CLI (`core/noop` plus all standard blocks), sorted by block ID.

```bash
mallops blocks list
```

Columns: `ID`, `VERSION`, `STAGE`, `INPUTS`, `OUTPUTS`. Optional ports are marked with `?` (for example `preprocess?:transform`); `-` indicates no statically declared ports.

```text
ID                           VERSION  STAGE       INPUTS                                              OUTPUTS
core/noop                    1.0.0    custom      in?:blob                                            out:blob
std/evaluate.classification  0.1.0    evaluate    model:model,test:features                           metrics:metrics
std/evaluate.clustering      0.1.0    evaluate    model:model,test:features                           metrics:metrics
std/evaluate.regression      0.1.0    evaluate    model:model,test:features                           metrics:metrics
std/explain.permutation      0.1.0    evaluate    model:model,test:features                           explanation:metrics
std/external                 0.1.0    custom      -                                                   -
std/ingest.csv               0.2.0    ingest      -                                                   dataset:dataset
std/ingest.parquet           0.2.0    ingest      -                                                   dataset:dataset
std/join                     0.1.0    preprocess  left:dataset,right:dataset                          data:dataset
std/package                  0.1.0    package     model:model,preprocess?:transform,metrics?:metrics  package:package
std/predict.batch            0.1.0    deploy      package:package,data:dataset                        predictions:dataset
std/predict.forecast         0.1.0    deploy      package:package,history:dataset                     forecast:dataset
std/preprocess.tabular       0.2.0    preprocess  data:dataset                                        train:features,test:features,transform:transform
std/train.smartcore          0.2.0    train       train:features                                      model:model
std/validate.tabular         0.2.0    preprocess  data:dataset                                        data:dataset,report:metrics
```

!!! note "Dynamic ports on `std/external`"
    [`std/external`](external.md) shows `-` for `INPUTS` and `OUTPUTS` because its ports are resolved from each node's `with.inputs` and `with.outputs` at validation time.

---

## `mallops models`

<!-- md:since 0.2.0 -->

Model registry on the artifact store: `register`, `list`, `show`, `promote` (needs a persistent store, never runs blocks). Pipelines can also register automatically after a successful `mallops run` via top-level `register: { model: <name> }`, and `mallops serve` accepts `model:<name>@<version|stage>`.
Usage, output, stages and errors: [`mallops models`](models.md).

---

## `mallops runs`

<!-- md:since 0.2.0 -->

Inspects and compares recorded pipeline runs without executing blocks. Reads lineage events from the `sqlite` or `json` sink configured in `--file` (preferring `sqlite` when both are present, without resolving secrets) and opens the configured store without creating it. Only the `json` and `sqlite` sinks are looked at (remote sinks are neither validated nor built, so an unset `${env:…}` in an `openlineage` or `mlflow` sink never breaks `runs`; unset variables elsewhere stay literal). A `memory` store (or `object` on `memory://`) exits `1` with `runs needs a persistent store`; a pipeline with neither a `json` nor a `sqlite` lineage sink exits `1` with ``mallops runs needs a `json` or `sqlite` lineage sink``.

```bash
mallops runs [-f <FILE>] list [--json]
mallops runs [-f <FILE>] compare <A> <B> [--json]
```

| Subcommand | Options | Description |
|---|---|---|
| `list` | `--json` | List recorded runs sorted by `started_at` descending (most recent first). |
| `compare <A> <B>` | `--json` | Compare configuration, recorded `${env:…}` values, produced artifacts, and metrics between run `<A>` and run `<B>`. |

- **Metrics:** top-level finite numbers read from `metrics.json` of every `kind: metrics` artifact produced by a run, named `<node>.<metric>`.
- **Truncated runs:** runs missing a `run_started` event are skipped with a `warning:` on stderr.
- **Secrets and `${env:…}`:** `runs/<run-id>/config.json` keeps `blocks` as written (`${env:…}` and `${secret:…}` stay literal) and stores the resolved values of `${env:NAME}` references used in block `with:` strings in its top-level `env` map (excluding `MALLOPS_SECRET_*` names with a warning). Secret values (`${secret:…}`) are never saved or printed — do not put secrets in `${env:…}`. When comparing runs whose `config.json` both exist but at least one predates the `env` field, `compare` falls back to flagging nodes whose `config_hash` differs without printing values. See [Lineage sinks — Reading runs](lineage.md#reading-runs-mallops-runs).

### `mallops runs list`

Text output prints a table with columns `RUN`, `STARTED`, `STATUS`, `PIPELINE`, and `METRICS` (`STATUS` comes from `run_finished`, or `running` if absent; `PIPELINE` comes from `runs/<id>/config.json`, or `-` if absent; `METRICS` are sorted `k=v` pairs, or `-` when the run has none, for example a failed run):

```bash
mallops runs list -f mallops.smartcore.yaml
```

```text
RUN                         STARTED                   STATUS     PIPELINE         METRICS
01M9QDC2K8V0Q3JXT1F6Y4ZB7N  2026-12-14T10:15:02.113Z  succeeded  churn-smartcore  eval.accuracy=0.91 eval.f1=0.88
01M9QDA6H7A2MW78K7D17GR03W  2026-12-14T10:12:29.475Z  succeeded  churn-smartcore  eval.accuracy=0.85 eval.f1=0.82
```

With `--json`, prints an array of objects (`"pipeline"` is `null` when the run has no `config.json`; `"env"` is the recorded `env` map, or `null` when `config.json` is missing or predates `env`):

```bash
mallops runs list -f mallops.smartcore.yaml --json
```

```json
[
  {
    "run": "01M9QDC2K8V0Q3JXT1F6Y4ZB7N",
    "started_at": "2026-12-14T10:15:02.113Z",
    "status": "succeeded",
    "pipeline": "churn-smartcore",
    "env": {},
    "metrics": {
      "eval.accuracy": 0.91,
      "eval.f1": 0.88
    }
  }
]
```

### `mallops runs compare`

Compares `<A>` (baseline) to `<B>` across four sections, always printed in this order as `config:`, `env:`, `artifacts:` and `metrics:` headers with two-space-indented lines and no blank lines between them:

- **`config`**: differing paths as `<node>.<path>: <a> -> <b>` (for example `model.with.max_depth` or `model.seed`; added or removed keys show `<absent>`; empty mappings are not compared). Only when both runs have a `config.json` and at least one is older and lacks `env`, nodes with identical raw config but different lineage `config_hash` follow as `<node>: config differs (values from ${env:…} are not recorded)`. When both runs record `env`, this fallback is not emitted (so an unexplained `config_hash` difference, such as a `block_version` change, is not flagged here).
- **`env`**: differing `${env:NAME}` variables from `config.json`'s `env` map, as `<NAME>: <a> -> <b>` with unquoted values (`<absent>` when missing on one side). Computed only when both runs have `env` in `config.json`; otherwise the section is empty (the `env:` header is still printed).
- **`artifacts`**: nodes (alphabetical) whose produced artifact ID sets differ, as `<node>: <ids a> -> <ids b>`; several IDs of a node are separated by `, ` and a node with no output in one run shows `<absent>`.
- **`metrics`**: **every** metric of either run (not only the changed ones), as `<node>.<metric>: <a> -> <b> (<delta>)` with `delta = b - a` and an explicit sign: `(+0.06)`, `(-0.06)`, `(+0)` for an unchanged metric. A metric present in only one run shows `<absent>` and no delta.

If either run ID is unknown, exits `1` with `run not found: <id>`. If a run has no `config.json`, the `config` and `env` sections are empty and stderr prints `note: run <id> has no config.json`.

```bash
mallops runs compare 01M9QDA6H7A2MW78K7D17GR03W 01M9QDC2K8V0Q3JXT1F6Y4ZB7N
```

```text
config:
  model.with.max_depth: 4 -> 8
env:
  DATA_SPLIT: 0.2 -> 0.3
artifacts:
  eval: 3ed95526… -> b6f4b86f…
  model: 67dd2110… -> 9c04e1a7…
metrics:
  eval.accuracy: 0.85 -> 0.91 (+0.06)
  eval.f1: 0.82 -> 0.88 (+0.06)
```

With `--json` (absent values in `config`, `env`, or `metrics` are serialized as `null`; `env` is `[]` when no variables differ or when either run lacks `env`; `env_changed` is `[]` when both runs record `env` and populated only in the legacy fallback; `artifacts` lists are empty when absent; an unchanged metric has `"delta": 0.0`):

```bash
mallops runs compare 01M9QDA6H7A2MW78K7D17GR03W 01M9QDC2K8V0Q3JXT1F6Y4ZB7N --json
```

```json
{
  "a": "01M9QDA6H7A2MW78K7D17GR03W",
  "b": "01M9QDC2K8V0Q3JXT1F6Y4ZB7N",
  "config": [
    { "key": "model.with.max_depth", "a": 4, "b": 8 }
  ],
  "env": [
    { "name": "DATA_SPLIT", "a": "0.2", "b": "0.3" }
  ],
  "env_changed": [],
  "artifacts": [
    { "node": "eval", "a": ["3ed95526…"], "b": ["b6f4b86f…"] },
    { "node": "model", "a": ["67dd2110…"], "b": ["9c04e1a7…"] }
  ],
  "metrics": [
    { "name": "eval.accuracy", "a": 0.85, "b": 0.91, "delta": 0.06 },
    { "name": "eval.f1", "a": 0.82, "b": 0.88, "delta": 0.06 }
  ]
}
```

---

## `mallops gc`

<!-- md:since 0.2.0 -->

Removes artifacts from the store that are no longer reachable from any root, without executing blocks. Runs in dry-run mode by default (prints what would be deleted without modifying the store); pass `--delete` to delete. Requires a persistent store (exits `1` on `memory` or `object` on `memory://`) and a `json` or `sqlite` lineage sink.

```bash
mallops gc [-f <FILE>] [--keep-last <N>] [--older-than <DUR>] [--grace <DUR>] [--dry-run | --delete]
```

| Option | Default | Description |
|---|---|---|
| `--keep-last <N>` | none | Keep the `N` most recent runs (by `started_at`). |
| `--older-than <DUR>` | none | Prune runs older than `<DUR>` (`<n>s\|m\|h\|d`, e.g. `30m`, `24h`, `7d`). |
| `--grace <DUR>` | `1h` | Never delete artifacts whose store write time is newer than `<DUR>` (`<n>s\|m\|h\|d`). Pass `--grace 0s` explicitly to disable. |
| `--dry-run` | `true` (default) | Report what would be deleted without modifying the store (`.tmp/` entries of `local` stores are not counted). Conflicts with `--delete`. |
| `--delete` | `false` | Delete unreferenced artifacts, stale cache entries, and (on `local` stores) old `.tmp/` entries. Conflicts with `--dry-run`. |

- **Retained runs:** without `--keep-last` or `--older-than`, all recorded runs are kept. With `--keep-last N`, the `N` most recent runs by `started_at` are kept. With `--older-than DUR`, runs newer than `DUR` are kept. With both, a run is pruned only if it is outside the last `N` **and** older than `DUR`. Runs without a `run_finished` event are always kept.
- **Roots:** an artifact is kept if referenced by:
  - `artifact_produced` events of any retained run (including cache hits), read from the union of `runs/*/lineage.json` in the store (always read) and the configured `sqlite` database (if any), deduplicated by run ID;
  - `runs/latest.json`;
  - `package` of every model registry version (all stages);
  - `package` of every `.mallops-deploy/*.json` record next to `--file`.
  Manifest `parents` are not followed (packages are self-contained). Cache entries (`cache/*.json`) are not roots; with `--delete`, cache entries pointing to missing artifacts are removed.
- **Fail-closed:** malformed lineage files or events, runs missing `run_started`, or unreadable `runs/latest.json`, registry, or deploy records emit a `warning:` in dry-run mode, and fail with exit `1` under `--delete` (nothing is deleted).
- **Grace period and `.tmp/`:** artifacts newer than `--grace` (default `1h`) are skipped. On `local` stores, `--delete` also removes `.tmp/` leftovers older than `--grace`.
- **Concurrency:** do not run `mallops gc` while a pipeline run is active on the same store. See [Artifact stores — Garbage collection](store.md#garbage-collection) for details and limits.

### Example

```bash
# Preview what would be deleted when keeping only the last 5 runs
mallops gc --keep-last 5

# Delete artifacts outside the last 5 runs and older than 7 days
mallops gc --keep-last 5 --older-than 7d --delete

# Delete immediately without waiting for the 1h grace window
mallops gc --keep-last 1 --grace 0s --delete
```

---

## `mallops store verify`

Recomputes the canonical BLAKE3 `ArtifactId` from the stored manifest and payload files of an artifact and verifies that it matches `<ID>`.

```bash
mallops store verify [-f <FILE>] <ID>
```

| Argument | Description |
|---|---|
| `<ID>` | 64-character lowercase hexadecimal BLAKE3 `ArtifactId`. |

- Opens the store configured in `--file` without creating it (fails if a local store directory does not exist).
- Detects payload tampering, missing or extra files, unexpected symlinks or special files, and manifest corruption.
- Exits `0` with `ok: <ID>` when intact; exits `1` if the ID is malformed, the store or artifact is missing, or the integrity check fails.

```bash
mallops store verify -f mallops.smartcore.yaml 7ed1b5d700ffcc64649ee1e1fe38137ea31328b8a1ebf28b8230ae56df1b46eb
# ok: 7ed1b5d700ffcc64649ee1e1fe38137ea31328b8a1ebf28b8230ae56df1b46eb

mallops store verify -f mallops.smartcore.yaml 0000000000000000000000000000000000000000000000000000000000000000
# error: artifact store error: artifact not found: 0000000000000000000000000000000000000000000000000000000000000000
```

## See also

- [Pipeline YAML guide](../guides/pipeline-yaml.md) — every field in `mallops.yaml`
- [`mallops models` reference](models.md) — model registry, stages, rollback
- [`mallops serve` reference](serve.md) — HTTP and gRPC serving endpoints, auth, and `SIGHUP` hot-swaps
- [Getting started](../guides/getting-started.md) — end-to-end churn walkthrough
- [Security and trust model](../security.md) — trust boundaries and `--trust-unsafe-flavors`
