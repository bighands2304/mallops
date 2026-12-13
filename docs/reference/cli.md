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
    For commands that read a store or run blocks (`run`, `serve`, `store verify`), relative paths in `store.path`, `lineage[*].with.path` and block `with:` configs resolve against the directory containing `--file`, not the caller's working directory.

## Subcommands overview

| Command | Reads `--file` | Executes code | Writes store | Purpose |
|---|:---:|:---:|:---:|---|
| [`init`](#mallops-init) | No | No | No | Scaffold a minimal runnable `mallops.yaml`. |
| [`validate`](#mallops-validate) | Yes | No | No | Parse and validate YAML, ports, types, configs, and backends. |
| [`run`](#mallops-run) | Yes | Yes | Yes | Execute the batch DAG, commit artifacts, update `runs/latest.json`. |
| [`serve`](#mallops-serve) | Yes | Flavor-dependent | No | Serve a packaged model over HTTP (see [`mallops serve`](serve.md)). |
| [`models`](#mallops-models) | Yes | No | Yes (registry only) | Model registry: register, list, show, promote (see [`mallops models`](models.md)). |
| [`graph`](#mallops-graph) | Yes | No | No | Print the validated DAG as Mermaid or Graphviz DOT. |
| [`blocks list`](#mallops-blocks-list) | No | No | No | List every block registered in the CLI. |
| [`store verify`](#mallops-store-verify) | Yes | No | No | Recompute and verify the BLAKE3 digest of a stored artifact. |

Inspection commands (`validate`, `graph`, `blocks list`, `store verify`, and `init`) never execute blocks or spawn subprocesses — see [Non-execution guarantee](../security.md#non-execution-guarantee-validate-and-graph).

---

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success. For `run`, includes runs where one or more nodes were skipped (as long as no node failed or was cancelled). |
| `1` | Runtime, configuration, validation, store, or server error. Validation prints every error on stderr as `error: <path>: <message>`. |
| `2` | Invalid CLI syntax or unknown flag (reported by the argument parser). |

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

- After YAML parsing and `${env:NAME}` interpolation succeed (which stop at the first syntax, schema, version, or missing-env error), reports **all** graph, port, config, and `serve.package` errors in one pass.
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
- **Cancellation:** `Ctrl-C` (`SIGINT`) cancels the run cooperatively so blocks (such as [`std/external`](external.md)) can stop child processes cleanly.
- **Output format:** prints one line per node in topological order (`<node> <status>[ (cached)] <ms>ms[: <detail>]`), followed by a run summary line with the ULID run ID and per-status counts.
- **`runs/latest.json`:** updated in store metadata only when every node succeeds and `0` nodes are skipped. If any node is skipped (for example, a failed quality gate with `on_fail: skip`), the CLI prints `latest.json not updated: <N> skipped` and exits `0`. If any node fails or is cancelled, `runs/latest.json` is not updated and the CLI exits `1`.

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

Serves a packaged model over HTTP (`GET /health`, `POST /predict`) outside the batch DAG.

```bash
mallops serve [PACKAGE_ID] [OPTIONS]
```

- **Precedence:** CLI flags > `serve:` in `mallops.yaml` > defaults. Requires a persistent store (`store.kind: local`, or `object` on a cloud URL) and logs at `INFO` by default.
- **Signals:** `Ctrl-C` / `SIGTERM` shuts down gracefully; on Unix, `SIGHUP` reloads `runs/latest.json` (ignored when an explicit `PACKAGE_ID` was given).
- See the [`mallops serve` reference](serve.md) for all flags, defaults, endpoints, bearer auth, `SIGHUP` hot-swap behavior, and reverse-proxy guidance.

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

```text
flowchart TD
  holdout["holdout<br/>std/ingest.csv"]
  raw["raw<br/>std/ingest.csv"]
  validate["validate<br/>std/validate.tabular"]
  features["features<br/>std/preprocess.tabular"]
  model["model<br/>std/external"]
  eval["eval<br/>std/evaluate.classification"]
  package["package<br/>std/package"]
  score["score<br/>std/predict.batch"]
  raw -->|data| validate
  validate -->|data| features
  features -->|train| model
  model -->|model| eval
  features -->|test| eval
  eval -->|metrics| package
  model -->|model| package
  features -->|preprocess| package
  holdout -->|data| score
  package -->|package| score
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
std/external                 0.1.0    custom      -                                                   -
std/ingest.csv               0.2.0    ingest      -                                                   dataset:dataset
std/ingest.parquet           0.2.0    ingest      -                                                   dataset:dataset
std/join                     0.1.0    preprocess  left:dataset,right:dataset                          data:dataset
std/package                  0.1.0    package     model:model,preprocess?:transform,metrics?:metrics  package:package
std/predict.batch            0.1.0    deploy      package:package,data:dataset                        predictions:dataset
std/predict.forecast         0.1.0    deploy      package:package,history:dataset                     forecast:dataset
std/preprocess.tabular       0.2.0    preprocess  data:dataset                                        train:features,test:features,transform:transform
std/train.smartcore          0.2.0    train       train:features                                      model:model
std/validate.tabular         0.1.0    preprocess  data:dataset                                        data:dataset,report:metrics
```

!!! note "Dynamic ports on `std/external`"
    [`std/external`](external.md) shows `-` for `INPUTS` and `OUTPUTS` because its ports are resolved from each node's `with.inputs` and `with.outputs` at validation time.

---

## `mallops models`

<!-- md:since 0.2.0 -->

Model registry on the artifact store: `register`, `list`, `show`, `promote`. Never runs blocks. Full reference, formats and stage semantics: [`mallops models`](models.md).

```bash
mallops models [-f <FILE>] register <NAME> [--package <ID>] [--run <RUN>]
mallops models [-f <FILE>] list
mallops models [-f <FILE>] show <NAME>
mallops models [-f <FILE>] promote <NAME> <VERSION> <STAGE>
```

- Opens the store configured in `--file` without creating it; `memory` stores are rejected (`the model registry needs a persistent store`).
- `register` takes a `package` artifact already in the store (default: the `serve.package` output of the latest run) and prints `<NAME>: registered version <N> (package <ID>)`; `promote` prints `<NAME>: version <VERSION> -> <STAGE>`; `list` prints one name per line; `show` prints `production: <N> (package <ID>)` (or `production: none`) on its second line.
- Exits `0` on success, `1` on any error.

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
- [`mallops serve` reference](serve.md) — HTTP serving endpoints, auth, and `SIGHUP` hot-swaps
- [Getting started](../guides/getting-started.md) — end-to-end churn walkthrough
- [Security and trust model](../security.md) — trust boundaries and `--trust-unsafe-flavors`
