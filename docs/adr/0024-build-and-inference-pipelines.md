# 0024 — Build and inference pipelines

- Status: Accepted · 2026-12-29 (amended the same day, before any code: the forms of 0.2 are removed, see D19; amended again for [#302](https://github.com/bighands2304/mallops/issues/302): the file keeps `version: 1`); amended for #284: the ports of a shared script are in `step.json`, which exists only after `build`, so `mallops run` checks them (D18); amended for #288, before its release: `std/external.rows` is replaced by `std/external` itself, which learns from the whole dataset in `build` and keeps what it learned in the package (D2–D4, D9, D10, D17, D18); amended for #289: a request without a column that a script needs is refused with 400, as D4 already said, not 500 (D9); amended for #291, before any code: own code is always `std/external`, there are no `std/source.external` and `std/sink.external` (D3, D4, D7, D8, D10–D14, D18)
- Refines: [0004](0004-agnostic-artifacts-and-flavors.md) (package contents), [0007](0007-core-contracts-revision.md) (D5, D7), [0011](0011-model-registry.md) (`register`), [0015](0015-retrain-triggers.md) (`new_data`), [0009](0009-mqtt-blocks-and-serve-transport.md) and [0018](0018-mqtt-serving-transport.md) (MQTT settings and delivery), [0014](0014-http-control-api.md) (additive fields), [0016](0016-drift-trigger-by-push.md) (drift at a node), [0019](0019-shared-serve-command-in-mallops-edge.md) (start order, flags), [0020](0020-package-signing.md) (what a signature allows), [0021](0021-deployment-metrics-in-the-api.md) (drift by node)

## Context

A package holds one model and at most one transform. Validation rules, a second model, the code that joins two models, the input topic and the output topic all stay outside of it, so what runs in production is not what was built and checked ([#281](https://github.com/bighands2304/mallops/issues/281)).

This ADR lets one `mallops.yaml` describe two graphs over the same blocks: **`build`**, the DAG that makes the model, and **`inference`**, what happens to each request. `mallops run` runs the first and packs the second; `mallops serve` runs the package. It is the contract for the issues #282 to #295.

The two sections **replace** the connections inside `blocks` (`in:`), the block `std/package` and the section `serve:`. Before 1.0 the format may change: files and packages of 0.2 are not read (D19).

Words used below: a **node** is a block placed in a section; a **shared** node is in both sections; an **inference-only** node is only in `inference`; a **step** is what a shared node carries from build to inference.

## Example

```yaml
version: 1
name: churn
blocks:                         # definitions: no `in:`
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  mqtt:
    use: std/source.mqtt
    with:
      connection: { url: "${env:BROKER_URL}", client_id: churn-in, username: churn, password_secret: MQTT_PASSWORD }
      topic: customers/+
      error_topic: churn/errors
  validate:
    use: std/validate.tabular
    with:
      min_rows: 100
      checks:
        tenure_months: { min: 0, max: 120, max_null_fraction: 0.0 }
        monthly_charges: { min: 0.0, max_null_fraction: 0.0 }
        support_calls: { min: 0, max_null_fraction: 0.0 }
        contract: { allowed: [month, year], max_null_fraction: 0.0 }
        churned: { allowed: [0, 1] }
  features:
    use: std/preprocess.tabular
    with:
      target: churned
      steps:
        - select: { columns: [tenure_months, monthly_charges, support_calls, contract] }
        - split: { test: 0.25, seed: 42 }
        - scale: { method: standard }
        - encode: { method: one_hot }
  model_a: { use: std/train.smartcore, with: { algorithm: logistic_regression } }
  model_b: { use: std/train.smartcore, with: { algorithm: decision_tree_classifier } }
  eval_a: { use: std/evaluate.classification, with: { gate: { metric: f1, min: 0.65 } } }
  eval_b: { use: std/evaluate.classification, with: { gate: { metric: f1, min: 0.65 } } }
  media:
    use: std/external
    with:
      inputs: { a: dataset, b: dataset }
      outputs: { data: dataset }
      command: [python3, ./media.py]
      files: [media.py]
  watch: { use: std/monitor.profile }
  out:
    use: std/sink.mqtt
    with:
      connection: { url: "${env:BROKER_URL}", client_id: churn-out, username: churn, password_secret: MQTT_PASSWORD }
      topic: "churn/predictions/{topic.1}"
build:                          # block: { port: <block>.<output> }
  raw: {}
  validate: { data: raw.dataset }
  features: { data: validate.data }
  model_a: { train: features.train }
  model_b: { train: features.train }
  eval_a: { model: model_a.model, test: features.test }
  eval_b: { model: model_b.model, test: features.test }
  media: { a: eval_a.predictions, b: eval_b.predictions }
  watch: { data: media.data }
inference:
  mqtt: {}
  validate: { data: mqtt.rows }
  features: { data: validate.rows }
  model_a: { data: features.rows }
  model_b: { data: features.rows }
  media: { a: model_a.rows, b: model_b.rows }
  watch: { data: media.rows }
  out: { data: watch.rows }
register: { model: churn }      # the package is `inference.package`
```

```console
$ mallops validate
warning: blocks.mqtt.with.connection.url: BROKER_URL is not set, checked when the server starts
warning: blocks.out.with.connection.url: BROKER_URL is not set, checked when the server starts
ok: churn (10 blocks)
$ mallops run
$ BROKER_URL=mqtt://broker.local MALLOPS_SECRET_MQTT_PASSWORD=… \
    mallops serve --trust-unsafe-flavors --trust-package-io
```

`10 blocks` are the 9 nodes of `build` and the automatic node of D1.

## Decision

### D1 — Two sections, one automatic node

- `version` stays `1`. The file is recognised by its content, not by a new number: mallops is still 0.x, and `2` stays free for a change after 1.0. A file of 0.2 gets one clear error (D19).
- `blocks` holds the definitions, `build` and `inference` only the connections. Each is a map `<block>: { <port>: <block>.<output> }`; `{}` for a block without inputs. `blocks.<id>.in` and `serve` no longer exist.
- The connections name the **input** port, which is not its kind: `test: features.test` connects the port `test`, of kind `features`. The outputs are those of the block (`mallops blocks list`) and are never written in the file.
- With `inference`, the core adds **one node** to the build DAG: id `inference`, block `std/inference`, one output `package`. The runtime, cache and lineage treat it as any other node.
- It is added by `validate()`, which knows the ports from the registry, not by the parser: `mallops-edge` parses the file without a registry.
- `build` may use the package: `score: { package: inference.package, data: raw.dataset }`.
- `std/inference` is registered but internal: absent from `mallops blocks list` and `GET /v1/blocks`, refused in `blocks.<id>.use`.
- `PipelineConfig::package_ref()` is the only answer to "which package is this pipeline's": `inference.package` if the section exists, else none, and `mallops serve` needs a package id or a `model:` reference. `serve`, `register`, `deploy`, the API and `mallops-edge` use it.
- `PipelineBuilder`: the inputs given to `block()` form `build`; `inference(id)` connects a node there, and `inference_block(id, use)` defines an inference-only one. `serve()` is removed.
- `build` without `inference` is a pipeline that makes no package, such as a data pipeline. `inference` without `build` is allowed: a graph of inference-only nodes.

The automatic node:

| Part | Content |
|---|---|
| input `step.<id>` (required) | the step of each shared node (D2) |
| input `metrics.<id>.<output>` (required) | the metrics that decide the gate (D5) |
| `with` | `{"nodes":{"<id>":{"use","in","with"?}}}`; `with` only for inference-only nodes, `${env:…}` and `${secret:…}` literal |
| cache | `with`, the input ids and a hash of the `files` of inference-only nodes: a changed script is a new package |

Ids cannot contain a dot, so these port names cannot collide.

### D2 — What a shared node carries, and who may work on rows

A shared node carries its **only** output of `kind: model` or `kind: transform`.

| Block | Output used | Flavor |
|---|---|---|
| `std/preprocess.tabular` | `transform` | none (as today) |
| `std/train.*`, `std/external` with a model output, and any block with one model output | its model | the model's |
| `std/validate.tabular` | `step` (new) | `mallops-rules` |
| `std/monitor.profile` | `step` (new) | `mallops-profile` |
| `std/external` with `files` and no model output | `step` (new) | `mallops-rows` (runs code) |

- None or more than one such output: the block cannot be in `inference`.
- Only `std/source.*`, `std/sink.*` and `std/external` may be inference-only.
- A transform with an unknown flavor, or without flavor and not loadable by `std/preprocess.tabular`, fails when the package is **created**. A model may have any flavor: custom predictors are known only to the server.

Contents of the steps (`kind: transform`):

| Flavor | Format | Payload |
|---|---|---|
| `mallops-rules` | `json` | `rules.json`: `{"v":1,"config":<with>,"columns":[{"name","type"}]}`, the types seen in `build` |
| `mallops-profile` | `json` | `profile.json`, the document of the `profile` output of 0.2 |
| `mallops-rows` | `dir` | `step.json`: `{"v":1,"config":<with>,"input_columns":{"<port>":[{"name","type"}]},"output_columns":[{"name","type"}]}` (never the `target`; `output_columns` is `null` if not known), the scripts under `files/` and what they learned under `state/` (D9) |

### D3 — Ports

In `build`, ports are those of the block. In `inference` they are always these, whatever the block calls them in `build`:

| Node | Inputs | Output |
|---|---|---|
| `std/source.*` | none | `rows` |
| `std/sink.*` | `data` | none |
| `std/external` | the names in `inputs` that are connected, at least one | `rows` |
| any other | `data` | `rows` |

New blocks and outputs, as declared in their `BlockSpec`:

| Block | Stage | Inputs | Outputs |
|---|---|---|---|
| `std/source.http`, `.grpc`, `.mqtt` | `serve` | none | `rows` (`dataset`, format `rows`) |
| `std/sink.reply`, `.mqtt` | `serve` | `data` (`dataset`, format `rows`) | none |
| `std/external` 0.2.0 | | as today: those in `inputs` | those in `outputs`; adds `step` (`transform`, `dir`) with `files` and no model output |
| `std/validate.tabular` 0.3.0 | | as today | adds `step` (`transform`, `json`) |
| `std/monitor.profile` 0.2.0 | | `data`, required (`dataset`, or `features` with `with.input: features`; `parquet`) | `step` (`transform`, `json`) in place of `profile` |
| `std/evaluate.*` 0.2.0 | | as today | adds `predictions` (`dataset`, `parquet`) |
| `std/predict.forecast` 0.2.0 | | `model`, `preprocess` (`transform`) and `history`, all required, in place of `package` and `history` | as today |

- Format `rows` exists only to describe the ports: no artifact has it, and blocks of stage `serve` stay refused in `build`.
- `predictions` has the rows of `test`, in the same order, with the columns `prediction` (type of the target for classification, `float64` for regression, `int64` for clustering) and, for binary models that give it, `probability` (`float64`). With a failed gate and `on_fail: skip` it is stored like `metrics`, and the nodes that need it are skipped.
- `predictions` never has `probabilities` or `scores`: a script after a multiclass model receives them in `inference` but not in `build`, so it must not rely on them.
- `std/monitor.profile` gains `with.input: dataset | features` (default `dataset`), the kind that `data` accepts, set by `resolve_ports`. With `features` the target is left out. In `inference` it has no effect.
- An output `dataset` or `features` of `std/external` is Parquet unless it says otherwise: `{ kind: dataset, format: csv }`. Today its format is not declared, so it cannot be connected to the other blocks, which accept only Parquet. mallops checks the format when the program ends.

### D4 — Rows

- Between inference nodes travel **rows**: JSON objects. A request is a list of rows; every node answers **one row per row, in the same order**, so branches rejoin by position. The one exception is the answer "not ready" of a script, which keeps the position (below).
- Types are written as in `/predict`: dates `YYYY-MM-DD`, timestamps RFC 3339, `NaN` and infinities as `null`.
- Nodes run one after the other, in topological order.

| Node | Row in → row out |
|---|---|
| source | the body → its rows. An object is one row, an array is many, an empty array is answered `[]` (or acknowledged) without running the graph |
| `mallops-rules`, `mallops-profile` | unchanged |
| preprocessing | the transformed columns, without the target. Extra keys are ignored, as today. It sees the rows of the request as one table: `lag`, `window` and `diff` work if the request also has the past rows, target included, as today |
| model | only what the predictor answers: `prediction`, and for some models `probability`, `probabilities` or `scores`. The node picks the model's input columns; the others are ignored |
| `std/external` | the row answered by the script, or `null`: not ready (D9) |

**Refused rows.** A node that refuses one row refuses the **whole request**. The error carries the node, the index and a message, never the value:

```json
{"error": "row 3 refused by `validate`: checks.tenure_months.max: check failed", "node": "validate", "index": 3}
```

In `build` and in batch the block fails with the same text. A row is never dropped silently.

**Rows that are not ready.** A script that needs past rows may answer `null` in place of a row. The next nodes do not receive that row, and a node with several inputs does not receive it if one of them is not ready.

| Where it arrives | Result |
|---|---|
| `std/sink.reply` | `null` in its position, with status 200 |
| another sink | nothing is written; the source is acknowledged |
| `std/predict.batch` | the row stays, with null in the columns of the output |
| metrics | `mallops_serve_not_ready_total{node}` |

**Columns.** `mallops validate` checks ports, names and cycles. `mallops run` checks the columns before it creates the package:

| Node | Columns it needs | Columns it gives |
|---|---|---|
| source | | unknown: any column may arrive |
| rules, profile | none | those received |
| preprocessing | `io_schema.input` without the target | `io_schema.output` without the target |
| model | `io_schema.input` | `prediction`. The manifest does not say if there are `probability`, `probabilities` or `scores`: needing one is accepted here and checked on the request |
| `std/external`, shared | `with.columns`, else those that its connected inputs have in `build`, without the target | those of its Parquet outputs in `build`, without the target, if they are all equal; else unknown |
| `std/external`, inference-only | `with.columns`, else not checked | unknown |

After a source, and after a node whose output is unknown, a missing column is found on the request (400). In `build`, `with.columns` is checked against the real datasets, if they are Parquet.

**Rules on live rows.** The rows become a table with the types of `rules.json`; a value of another type is refused (400) with node and index. The function of `std/validate.tabular` then checks the whole table, and only if something fails runs again row by row to find the first index.

| Check | On live rows |
|---|---|
| `min`, `max`, `allowed`, `schema` types, `allow_extra_columns`, `max_null_fraction: 0` | applied |
| `unique`, `min_rows`, `max_null_fraction` above 0 | only in `build`; listed once in the log at start |
| a missing column | refused only if a node downstream declares it as needed (so not the target). If those needs are not known (a script without `columns`, or only sinks), the log lists at start the columns whose absence is not checked |
| a column not needed downstream, but present | its rules are applied |

`on_fail` counts only in `build`.

### D5 — Quality gate

- The automatic node requires every output of `kind: metrics` of the nodes of stage `evaluate` or `custom` that depend, directly or not, on a **model used in `inference`** and do not depend on `inference.package`. If `inference` has no model, on any shared node.
- Outputs named `explanation` do not count: it is the name used by `std/explain.*`, and the core needs no block ids to exclude them. A metric with any other name counts, so a gate is never lost by accident.
- A failed gate (`metadata.gate.passed: false`) or a skipped evaluation gives no package.
- The gate judges each model, not their combination. To judge the combination, evaluate `media.data` with a block of your own.
- **Publishing.** With `inference`, `runs/latest.json` and `register` are updated if and only if the node `inference` produced the package and no node failed. Other skipped nodes are ignored, so a model that is only compared does not stop the pipeline when its gate fails. Side effect: neither does any other skip, such as `std/monitor.drift` with `on_alert: skip` or a skipped node that uses the package. Without `inference` any skipped node still leaves `latest.json` as it was.
- **`gate.baseline`** reads the metrics inside the package in production: the entry with the same `<node>.<output>`, else the only entry, else an error that lists the entries. If that package was made by 0.2 the block fails, and says to run once without `baseline`: a gate is never passed by accident. A block does not know its node today: `Context` gains `node_id()`, an `Option` that the runtime sets with a new `with_node_id()` (`Context::new` does not change), and with `baseline` the node id enters the cache key.

In the example: `eval_a.metrics` and `eval_b.metrics`.

### D6 — Package

An artifact `kind: package`, `format: dir`, `flavor: mallops-graph`:

```text
package.json
nodes/000/…      payload of a step or model; `files/` of an inference-only script
metrics/000/…
```

Directories are numbered in order of id, counting only the nodes that have files: names that differ only by case, or reserved on Windows, are not a problem. `package.json` of the example (ids and manifests shortened):

```json
{
  "schema_version": 2,
  "flavor": "mallops-graph",
  "io_schema": {
    "input": [
      {"name": "contract", "type": "string"},
      {"name": "monthly_charges", "type": "float64"},
      {"name": "support_calls", "type": "int64"},
      {"name": "tenure_months", "type": "int64"}
    ],
    "output": [{"name": "prediction", "type": "float64"}]
  },
  "nodes": {
    "features": {"use": "std/preprocess.tabular", "in": {"data": "validate.rows"},
                 "artifact": {"id": "07e6…", "manifest": {"kind": "transform", "…": "…"}, "path": "nodes/000"}},
    "media":    {"use": "std/external", "in": {"a": "model_a.rows", "b": "model_b.rows"},
                 "artifact": {"id": "5c1d…", "manifest": {"kind": "transform", "flavor": "mallops-rows", "…": "…"}, "path": "nodes/001"}},
    "model_a":  {"use": "std/train.smartcore", "in": {"data": "features.rows"},
                 "artifact": {"id": "39a3…", "manifest": {"kind": "model", "flavor": "smartcore-logistic", "…": "…"}, "path": "nodes/002"}},
    "model_b":  {"use": "std/train.smartcore", "in": {"data": "features.rows"},
                 "artifact": {"id": "c4a7…", "manifest": {"kind": "model", "flavor": "smartcore-decision-tree-classifier", "…": "…"}, "path": "nodes/003"}},
    "mqtt":     {"use": "std/source.mqtt", "in": {},
                 "with": {"connection": {"url": "${env:BROKER_URL}", "client_id": "churn-in", "username": "churn", "password_secret": "MQTT_PASSWORD"},
                          "topic": "customers/+", "error_topic": "churn/errors"}},
    "out":      {"use": "std/sink.mqtt", "in": {"data": "watch.rows"},
                 "with": {"connection": {"url": "${env:BROKER_URL}", "client_id": "churn-out", "username": "churn", "password_secret": "MQTT_PASSWORD"},
                          "topic": "churn/predictions/{topic.1}"}},
    "validate": {"use": "std/validate.tabular", "in": {"data": "mqtt.rows"},
                 "artifact": {"id": "e210…", "manifest": {"kind": "transform", "flavor": "mallops-rules", "…": "…"}, "path": "nodes/004"}},
    "watch":    {"use": "std/monitor.profile", "in": {"data": "media.rows"},
                 "artifact": {"id": "91bf…", "manifest": {"kind": "transform", "flavor": "mallops-profile", "…": "…"}, "path": "nodes/005"}}
  },
  "metrics": {
    "eval_a.metrics": {"id": "f6be…", "manifest": {"kind": "metrics", "…": "…"}, "path": "metrics/000"},
    "eval_b.metrics": {"id": "b5c7…", "manifest": {"kind": "metrics", "…": "…"}, "path": "metrics/001"}
  }
}
```

| Field | Rule |
|---|---|
| all | unknown fields refused; keys sorted; no timestamp, run id or machine path |
| `io_schema.input` | the columns needed by the nodes, for those that come from the source; `[]` if unknown |
| `io_schema.output` | the columns that reach the sinks; `[]` if unknown, different between sinks, or without sinks |
| `nodes.<id>` | `artifact` for shared nodes; `with` for inference-only ones, plus `"path"` if they have `files` |

The **manifest** of the package has the summary that deploy, signing and the API need without downloading it:

```json
{"metadata": {"inference": {
  "source": "std/source.mqtt",
  "sinks": ["std/sink.mqtt"],
  "flavors": ["mallops-profile", "mallops-rows", "mallops-rules", "smartcore-logistic", "smartcore-decision-tree-classifier"],
  "code": ["media"],
  "env": ["BROKER_URL"],
  "secrets": ["MQTT_PASSWORD"],
  "connections": [{"node": "mqtt", "url": "${env:BROKER_URL}"}, {"node": "out", "url": "${env:BROKER_URL}"}],
  "tls_files": []
}}}
```

`tls_files` has the literal strings of `tls.ca` and `tls.cert`. `Package::load` does not trust the package:

- it computes the summary again from `package.json` **and every `step.json`**, where the `env` and `secrets` of shared scripts are, and refuses the package if they differ;
- it validates every node as `mallops validate` does: configuration, topics, reserved names, paths of `files`.

The loader reads `schema_version` first, then the rest: `2` is the only one accepted. For a package of 0.2: `package <id> was made by mallops 0.2: run the pipeline again`. A mallops 0.2 refuses the new packages with an error about an unknown field.

### D7 — One executor, for `serve` and batch

Two phases. **Process**: the rows go through all nodes up to the sinks' inputs. A request past `--timeout` stops there: no other node, no sink, no count. **Confirm**: the sinks are called, and only when all accept are the drift windows updated and the source acknowledged. `sink.reply` is called last.

A `std/external` that writes somewhere is a node like the others: it writes in its turn, in the first phase, before the sinks. If another node refuses the rows later, what it wrote stays.

`std/predict.batch`:

- `data` replaces the source, and **no sink and no source is started**. Scripts run, also those that write somewhere. Every node receives the whole dataset, as `lag` and `window` need; only scripts get it in chunks, in order and to one process (D9).
- The output is the row that would reach the sink, with all its fields, plus `keep_columns`; a name in both is an error. If the sinks read different nodes, or there are none, `with.output: <node>` is required.
- Column types: the declared ones where known, else `bool`, `int64`, `float64` or `string`; nested values become JSON text. They are decided on all the rows before writing.
- Code runs without a flag: a pipeline is trusted code ([ADR-0007](0007-core-contracts-revision.md) D7).

`std/explain.package` accepts a package only if, without rules and monitors, it is source → [preprocessing] → one model → sinks. Otherwise: `package <id>: std/explain.package needs one model and no other step, found: media, model_a, model_b`.

`std/predict.forecast` no longer takes a package but the model and the transform. It extends the history by itself, step after step, so source and sinks would have no use and a forecast needs only `build`:

```yaml
build:
  raw: {}
  features: { data: raw.dataset }
  model: { train: features.train }
  forecast: { model: model.model, preprocess: features.transform, history: raw.dataset }
```

Nothing connects it to a gate: with `on_fail: skip` the forecast is made anyway, with `on_fail: fail` the run fails. The same model can also be in `inference`, to be served or registered.

### D8 — Sources and sinks

One source per graph, and one or more sinks; with a source other than http and grpc, a graph can also end with a `std/external` and have no sink. They are inside the package: a different topic is a different package.

| Block | `with` |
|---|---|
| `std/source.http`, `std/source.grpc` | none. Address from `--host` and `--port`; same routes, authentication and body as today |
| `std/source.mqtt` | `connection`, `topic`, `error_topic` (all required), `qos` (0 or 1, default 1), `drift_topic` |
| `std/sink.reply` | none |
| `std/sink.mqtt` | `connection`, `topic` (required), `qos` (0 or 1, default 1), `retain` (default `false`) |

- **Own code is always `std/external`** (D9), and it behaves in the same way whatever is connected to it: to write in a database or send a message, a script does it while it answers the rows, and another node can read them. What to do when that fails is up to the script: try again, refuse the row, or fail (D12).
- A source made with own code is [#292](https://github.com/bighands2304/mallops/issues/292), which also decides how it is written in the file. It is a `std/external`, not another block. Its protocol (D10) and its column in D12 are the starting point.
- `connection` has the fields that `serve.mqtt` had ([ADR-0018](0018-mqtt-serving-transport.md)), with the same checks and MQTT 5. Relative TLS paths start from the working directory of the server, as today.
- `sink.mqtt` publishes **one message per row**, a JSON object. `topic` accepts `{column}`, as `std/storage.mqtt`, and `{topic.N}` when the source is `source.mqtt`; for a repeated name `{topic.N}` wins. A value of `{column}` with a `/` is refused (400). `correlation_data`, `request_topic` and `request_packet_id` are copied from the request as in ADR-0018.
- Message to `error_topic`: `{"error":"…","status":400,"node":"validate","index":0}`; `node` and `index` only if known.
- A resolved `error_topic`, `drift_topic` or sink `topic` that can match the source `topic` on the same broker is refused, as in ADR-0018: in the configuration if it can be known there, else on the request (400). Two connections of a package to the same broker need different `client_id`s, or it would disconnect them in turn. Same broker means same host, port (default included) and TLS.
- `${env:NAME}` of an inference-only node stays literal in the package and is resolved when the server starts. Until then the checks on that value are skipped, those on the other fields are not; `serve` repeats them all. That of a shared or build-only node is resolved by `mallops run`, as today, and **its value ends in the package**.

### D9 — Own code: `std/external`

A usual preprocessing needs the row, what was learned in training (the codes of the categories) and the rows before (a rolling mean). The same `std/external`, with the same `command`, covers all three: it is started in two ways, and `config.json` says which in the new field `phase`.

| | `build` | `inference` |
|---|---|---|
| The process | starts, works, ends: the contract v1 of today | starts with the server and stays on (D10) |
| It receives | every input whole, as files, target included | the rows of a request |
| It gives | its `outputs`, as files: it may learn, sort, drop rows, split | one answer for each row, in the same order |
| `state/` | empty, to be written | as `build` left it, read-only |

New fields of `with`. The others keep their meaning in both phases, except where the table says so:

| `with` | Default | Meaning |
|---|---|---|
| `files` | `[]` | files next to `mallops.yaml` that go in the package: regular files, relative paths, no links. `./a.py` and `a.py` are the same; `..` is refused. `mallops run` checks that they exist. Required in `inference` |
| `columns` | see D4 | columns the script needs in a request: a list, or `{<input>: [names]}` with several connected inputs |
| `target` | none | column that exists only in `build`: a request does not need it, and if it has it the script does not receive it |
| `request_timeout_secs` | 30 | in `inference`, for each request and for the start. `timeout_secs` counts only in `build` |

- With `files` the program runs in a **copy** of them, already in `build`, and every argument that starts with `./` must be one of them: a file that is used but not listed is an error in `mallops run`. They make the block cacheable: the cache sees their bytes. `watch_files` stays for blocks without `files`; both together are an error.
- **`state/`** is the folder for what the program learned. It goes in the package; mallops never reads it. It must not contain secrets.
- A block with one model output carries the model (D2): in `inference` the model runs, not the script.
- Without `files` the block works as in 0.2, but for the format of its outputs (D3).
- In `inference` the only output is `rows`, whatever is in `outputs`. An inference-only node has no `state/`, and its `outputs` is `{}`.
- **Inputs.** In `inference` a shared node connects only the inputs that come with a request. A table used only in `build`, such as the list of the machines, stays out: what the script needs of it is in `state/`. An input connected in `build` and not in `inference` is a warning. The kind in `inputs` counts only in `build`: between inference nodes there are always rows.
- With one connected input the script receives the row itself, with several `{"<input>": row}`. It answers the **whole new row**. A row without a column that the script needs (`with.columns`, or those recorded in `build` without `target`) is refused before the script is called (400, D4); any other column is passed on.
- `input_columns` of `step.json` is also in `config.json`, because JSON does not have all the types.
- **Memory.** The process may keep recent rows. They are lost when it ends: restart, crash, timeout, new package. The script is then not ready until enough rows have arrived: with hourly readings and a window of a day, for a day. Preloading the last rows is not decided here ([#85](https://github.com/bighands2304/mallops/issues/85) has it for the built-in steps). Two servers have two memories.
- **Order.** A process gets one request at a time. A row can arrive late or twice: delivery is at least once (D11), and a client repeats a request that got 504 though the script completed it (D7). A script with memory must **not count such a row twice, but must answer it again**: with `null` the prediction would be lost. Keeping the rows by time, and computing each answer from the rows up to its own time, does this. Answers given before a late row arrived stay as they were.
- The interpreter and its libraries come from the machine.
- **Learning.** What goes in `state/` must come from the training part only: a script that learns before it splits makes the metrics look better than they are. mallops cannot see it.
- **The two phases can give different results**, and mallops does not compare them by itself. The guide shows one function used by both, and a check in `build` that sends raw test rows through `inference.package` with `std/predict.batch` and compares the result.

### D10 — Protocol of the processes

One UTF-8 JSON object per line, stdin and stdout, logs on stderr: the protocol of the Python predictor ([reference](../reference/predictor.md)), with the additions below. Every process first writes `{"v":1,"type":"ready"}`. Unknown fields are ignored, also in `ready` (the predictor of today refuses them there), another `v` or an unknown `type` is an error.

**Step** (`std/external`), one request at a time, always `predict_batch`:

```json
{"id":1,"type":"predict_batch","inputs":[{"a":{"prediction":1,"probability":0.9},"b":{"prediction":0,"probability":0.4}}]}
{"id":1,"ok":true,"outputs":[{"prediction":0.65}]}
{"id":1,"ok":true,"outputs":[null]}
{"id":1,"ok":false,"reject":{"index":0,"message":"`a` has no probability"}}
{"id":1,"ok":false,"error":"division by zero"}
```

The first line is from mallops, the others are the four possible answers; `null` is "not ready" (D4). With one input, each element of `inputs` is the row itself. `reject` refuses the data (400); `error` is a failure of the script (500). `ok: false` with both, with neither, or with an `index` out of range is an invalid answer.

**Own source** (#292): the process sends when it wants, mallops answers in any order.

```json
{"type":"message","id":"42","rows":[{"tenure_months":15,"monthly_charges":87.84,"support_calls":2,"contract":"year"}]}
{"type":"ack","id":"42"}
{"type":"reject","id":"42","status":400,"node":"validate","index":0,"message":"checks.tenure_months.max: check failed"}
```

- `id` is a non-empty string, unique among the messages not answered yet. If `id` is valid but `rows` is not an array of objects: `reject` 400.
- A missing or repeated `id`, a line that is not JSON or is longer than 64 MiB is a protocol error: the process is killed and started again. A message above 64 MiB can therefore stop the server (D12): the process must not send it.
- The process must restart from its last answered message. A `reject` is final: storing the message elsewhere is up to the process.
- Answers for a process that ended are discarded, never sent to the next one.
- When the window (`--max-concurrency`) is full mallops stops reading, so the process must read stdin also while it writes.
- **End of the data**: the process closes stdout. mallops completes what it has, writes the answers, closes stdin and waits 5 s for the exit. Exit code 0 ends the server with 0; anything else is a crash.

The text of `reject` and `error` comes from the script: the guide must say not to put values in it. mallops sends it to the client or source but does not log it.

**Life of a process**

| | Step | Own source |
|---|---|---|
| Start | when the package is loaded | after steps and sinks are ready |
| `ready` missing after 30 s (steps: `request_timeout_secs`) | load fails | load fails |
| Environment | cleared: `PATH`, `SYSTEMROOT` on Windows, `env`, `secrets` | same |
| After a crash, timeout or invalid line | killed; the next request starts it again | started again |
| Stop | killed when idle | new messages are read and discarded, so that it does not block; answers for what is in progress; stdin closed; killed after 5 s |

Only the direct child is killed, as today.

### D11 — Delivery

**At least once**: a message can be delivered twice, never lost without an error. The source is acknowledged only when all sinks accepted. With several sinks or rows, those already written are not undone.

A script that fails is not a sink that is down: the error is reported (D12), the message is acknowledged and the next one goes on. mallops cannot tell a database that will come back from a bug, which would stop the server at every restart. A script that must not lose a row tries again by itself, within `request_timeout_secs` and `--timeout`.

### D12 — Failures

| What happens | http, grpc | `source.mqtt` | own source |
|---|---|---|---|
| Body not valid, or row refused by a node | 400 | `error_topic` 400, then ack | `reject` 400 |
| Message larger than `--max-body-bytes` | 413 | `error_topic` 413, then ack | `reject` 413 |
| Too many requests | 503 | the broker waits (`receive_maximum`) | mallops stops reading |
| Step crashes, answers badly or exceeds `request_timeout_secs`; model error | 500, not retried | `error_topic` 500, then ack | `reject` 500 |
| Processing exceeds `--timeout` | 504. The script completes its answer, which is discarded (D7) | `error_topic` 504, then ack | `reject` 504 |
| Sink refuses **that row** (message too large for the broker, resolved topic with placeholders invalid or refused by the broker) | 400 | `error_topic` 400, then ack | `reject` 400 |
| Sink down or in error | wait at most the time left of `--timeout`, then 502; the server stays up | wait `--sink-timeout`, then exit 1 without ack | same |
| Broker refuses a topic without placeholders (sink or `error_topic`) | exit 1: the setting is wrong for every request | same, without ack | same |
| `error_topic` cannot be written | | broker down: as a sink that is down. Message or resolved topic refused: logged and acknowledged (ADR-0018) | |
| Source, or broker of `sink.mqtt`, down at start | exit 1 | exit 1 | exit 1 |
| Source down later | | reconnects as in ADR-0018 | starts again after 1 s, doubled up to 30 s; exit 1 after 5 exits in a row without an `ack` written to the process that ended |
| `SIGTERM`, `Ctrl-C` | no new requests; what is in progress has 30 s | same; the rest is not acknowledged | same |

- While it waits, `sink.mqtt` reconnects as MQTT does today.
- Every refusal increases `mallops_serve_rejected_total{node,status}` and logs node, index and status, without values; `node` is the source for what is refused before the graph. One bad message therefore cannot stop the server at every restart; the only exception is a line above 64 MiB (D10).
- gRPC codes: 400 `INVALID_ARGUMENT`, 502 and 503 `UNAVAILABLE`, 504 `DEADLINE_EXCEEDED`, 500 `INTERNAL`.
- A `null` that a model does not accept is a 500, as today. Use `max_null_fraction: 0` to make it a 400.

### D13 — Limits and defaults

| Limit | Default | Change it with |
|---|---|---|
| Address (http, grpc) | `127.0.0.1:8080` | `--host`, `--port` |
| Body or message | 10 MiB | `--max-body-bytes` |
| Processing of a request | 30 s | `--timeout` |
| Requests in progress | 64 | `--max-concurrency` |
| Wait for a sink | 60 s | `--sink-timeout` (new) |
| Start and request of a script | 30 s | `with.request_timeout_secs`; fixed for an own source |
| Line of the protocol | 64 MiB | fixed |
| stderr kept for the error of a crashed script | last 4 KiB | fixed |
| Chunk in batch | 1000 rows | fixed |
| End of the requests in progress at stop | 30 s | fixed |
| Drift window | as today | `with` of `std/monitor.profile` |

### D14 — Trust

Everything is refused by default, **before** resolving a variable, starting a process or opening a connection, and again at every `SIGHUP`. The check runs on the manifest before the download, and on the summary computed again by `Package::load`.

| The package has | Starts only with |
|---|---|
| code: `mallops-rows` nodes, other `std/external` nodes, model flavors that run code | `--trust-unsafe-flavors`, also when signed ([ADR-0020](0020-package-signing.md) D7) |
| `env`, `secrets`, `tls_files` or `connections` in its summary (D6) | `--require-signature FILE` with a valid signature, or `--trust-package-io` (new) |
| both | both |
| neither (http or grpc, no code) | no option, as today |

```text
error: package 4f2a… uses the environment of this machine, which is not allowed by default:
  env: BROKER_URL
  secrets: MQTT_PASSWORD
  connections: ${env:BROKER_URL} (mqtt), ${env:BROKER_URL} (out)
Sign it and use --require-signature, or pass --trust-package-io.
```

- `${env:MALLOPS_SECRET_*}` is refused in an inference-only node: secrets are named with `secrets`, `password_secret` or `key_secret`.
- `mallops sign` loads and checks the package before it signs, and prints source, sinks, flavors, code, `env`, secrets, connections and TLS files above the line `key:`.
- The control API still refuses (`422 pipeline_invalid`) a write that adds a new `${env:NAME}`. Since those of inference-only nodes are not resolved, it compares the names found in the two texts, in all the fields where `${env:…}` is allowed.

### D15 — Monitoring

`std/monitor.profile` can be at any point of `inference`, more than once. It counts the columns of the profile that reach that node. If these are not known (after a source), those that are also in `io_schema.input` of the package, so not the target; if that is `[]`, all.

| Where | Content |
|---|---|
| `GET /monitor` | `{"package":"…","nodes":{"watch":{"window":100,"rows":12,"columns":{…}}}}` |
| webhook, `drift_topic` | the body of 0.2 with `"node":"watch"`; one `POST` for each node that starts drifting |
| logs | those of 0.2 with `node` |

A graph without profiles answers with `"nodes":{}`. Requests that were refused or not delivered are not counted.

### D16 — Command line, deploy, edge

`mallops serve` and `mallops-edge serve`:

| Option | Meaning |
|---|---|
| `--transport` | removed: the source is in the package |
| `--host`, `--port` | http and grpc; `--port` is an error with the others, `--host` then applies to `--metrics-port` |
| `--metrics-port` | every source but http |
| `--max-batch-size` above 1 | only with exactly one model node, else error |
| `--auth-token-secret` | http and grpc; with the others needs `--metrics-port`, as MQTT today |
| `--sink-timeout SECS` | new |
| `--trust-package-io` | new (D14) |

- These options are the only settings of the server: nothing about it is in the file.
- `serve` resolves only `store.path` and does not validate `build`: `mallops.yaml` can be copied to a device that has neither the variables nor the blocks of the training.
- **Start**: package id → signature → manifest → permissions (D14) → options against the source → listener, with `/ready` at 503 → `Package::load` → variables and secrets → scripts and sinks → source.
- `SIGHUP` swaps only the graph between source and sinks, which stay open: a second MQTT connection with the same `client_id` would close the first. It is refused, with the old package in service and a log line that says to restart, if source or sinks differ (id, `use`, literal `with`, hash of their `files`), if the new package breaks an option in use (`--max-batch-size` above 1 with more than one model), if the new package asks for `env`, secrets, TLS files or connections that the one in service does not.
- `mallops graph` draws `inference` as a node of `build` and as its own graph. JSON adds `"inference":{"nodes":[…],"edges":[…]}`.
- `mallops api --triggers` never watches the node `inference` as a data source.

`std/deploy.local` and `std/deploy.docker`, in `build` with `package: inference.package`:

- They run `Package::load`, then use its summary: the transport to check from `source` (`with.transport` is removed), and `env` and `secrets` to pass to the server by name.
- New field `trust_package_io`, next to `trust_unsafe_flavors`; it is also in the deployment record, and a change restarts the server. A missing permission, an unset variable or secret, TLS files with docker, and any source but http and grpc are errors **before** the old server is stopped.

`mallops-edge` runs what is pure Rust: http and MQTT sources, `sink.reply`, `sink.mqtt`, rules, preprocessing, `smartcore-*` and `onnx` models, monitors. For the rest it exits at start: ``this build cannot run `std/external` (node `media`)``.

### D17 — `serve` stays a command

ADR-0007 D5 is refined, not reversed: `inference` is packed by the DAG and run by `mallops serve`. mallops does not become a streaming engine: no windows, no state between requests, no joins between messages. A script may keep its own rows in memory (D9); mallops does not know them.

### D18 — Validation

All errors are reported together, each with its path. **C** = core, during `validate()`, which knows sources and sinks as blocks of stage `serve` without inputs or without outputs; **I** = `std/inference`, whose paths the core rewrites from `blocks.inference.with.nodes.<id>…` to `inference.<id>…`; **R** = `mallops run`, before the package is created.

| Path | Error | By |
|---|---|---|
| `version` | not `1` | C |
| `blocks.<id>.in` | the connections go in `build.<id>` (D19) | C |
| `serve` | the section does not exist: source and sinks go in `inference` (D19) | C |
| `build` | no `build` and no `inference`: nothing to run | C |
| `blocks.<id>.use` | `std/inference` cannot be used directly | C |
| `blocks.inference`, `build.inference` | the id is reserved when the section `inference` exists | C |
| `blocks.<id>.cache`, `.seed` | no effect on an inference-only node | C |
| `blocks.<id>.with…` | error of the block's own configuration, also for inference-only nodes (on a copy with `${env:…}` resolved; checks on a value not set are left to `serve`) | C |
| `blocks.<id>.with…` | `${env:MALLOPS_SECRET_*}` in an inference-only node | C |
| `build.<id>`, `inference.<id>` | not defined in `blocks` | C |
| `build.<id>` | sources and sinks belong in `inference` | C |
| `build.<id>.<port>` | unknown port, missing required port, wrong kind or format, unknown node or output, cycle: the errors that `blocks.<id>.in.<port>` had | C |
| `inference.<id>` | must also be in `build` | I |
| `inference.<id>` | shared node with no output, or more than one, of kind `model` or `transform` | C |
| `inference.<id>.<port>` | the reference is not `<node>.rows`, the node is not in `inference`, or is a sink; cycle | C |
| `inference.<id>.<port>` | unknown or missing port (D3), except of a `std/external` that is also in `build` | I |
| `inference.<id>.<port>` | unknown port, or no port, of a `std/external` that is also in `build`, read from its `step.json` | R |
| `inference` | no source, or more than one | C |
| `inference` | no sink, and no `std/external` at the end of the graph | I |
| `blocks.<id>.with.files` | required for an inference-only `std/external`. A shared one without `files` and without a model has nothing to carry: it is the error above | I |
| `inference` | http and grpc need exactly one `std/sink.reply`; the others allow none | I |
| `blocks.<id>.with.topic`, `.connection.client_id` | loop between topics; same `client_id` on the same broker | I |
| `blocks.<id>.with.topic` | `{topic.N}` without `std/source.mqtt`, or for a level its `topic` may not have | I |
| `inference` | this build does not have `std/inference` | C |
| `register` | needs `inference` | C |
| `inference.<id>.<port>` | ``column `x` is needed by `model_a` but `features` does not give it`` | R |

**Warnings** do not change the exit code: a block defined and never used (`blocks.<id>`); an input of a shared `std/external` connected only in `build` (`inference.<id>.<port>`); an unset `${env:…}` of an inference-only node. They need a new channel: `ValidatedPipeline::warnings()`, lines `warning: <path>: <message>` on stderr, and `"warnings":[{"path","message"}]` in `mallops validate --json` and the API.

### D19 — What changes from 0.2

**No compatibility**: 0.3 does not read the pipeline files and packages of 0.2, and has no conversion command. There is one error for each, and a migration page in the docs. A file of 0.2 is recognised by `in:`, `std/package` or `serve:`; this error comes with [#300](https://github.com/bighands2304/mallops/issues/300), until then 0.3 still reads it.

```text
mallops.yaml: `blocks.<id>.in`, `std/package` and `serve:` are the format of mallops 0.2: see <docs>/guides/migrate-0.3
```

| 0.2 | 0.3 |
|---|---|
| `blocks.<id>.in` | the same map, under `build.<id>` |
| `std/package` | removed: the section `inference` |
| `serve.package` | removed: always `inference.package` |
| `serve.transport`, `serve.mqtt` | `std/source.*` and `std/sink.*` in `inference` |
| `serve.host`, `serve.port` | `--host`, `--port` |
| `std/predict.forecast` with `package` | with `model` and `preprocess` |
| `profile` of `std/monitor.profile` in `std/package` | the block itself in `inference` |

| What is already on disk | In 0.3 |
|---|---|
| Packages, also in the model registry | listed, but `serve`, `deploy`, `sign` and `predict.batch` refuse them: run the pipeline again |
| Other artifacts, lineage, runs | still read. `runs compare` between a run of 0.2 and one of 0.3 shows the connections as changed |
| Deployment records | still read, so that a server started by 0.2 can be listed and stopped |
| Cache | entries of the blocks that changed are not used: their version changes, since the cache does not check that an entry has all the outputs. Each needs a test that starts from an old entry |

- `runs/<id>/config.json` holds `blocks`, `build` and `inference`. `env` has only the variables read by `mallops run`.
- API `/v1`: `build`, `inference` and `warnings` are new, everything about `serve` is removed, and in the deployment metrics `drift` becomes a map `<node>` → `{window, rows, columns}`, `{}` without monitors and `null` while loading. A client of 0.2, the web UI included, must be updated.
- Core API: breaking, as a 0.x release allows (`BlockConfig`, `PipelineConfig`, `ServeConfig`, `PipelineBuilder::serve`).

## The example against the rules

| Node | `build` | `inference` | Carries |
|---|---|---|---|
| `raw` | no inputs → `dataset` | | |
| `mqtt` | | source, `with` complete, no `sink.reply` in the graph | its `with` |
| `validate` | `data` ← dataset | `data` ← `mqtt.rows`. `min_rows` only in `build`; `churned` missing is accepted, nobody downstream needs it | `step` |
| `features` | `data` ← dataset | `data` ← `validate.rows`; needs the 4 selected columns | `transform` |
| `model_a`, `model_b` | `train` ← features | `data` ← `features.rows`; the 5 columns that `features` gives. Both algorithms give `probability` | `model` |
| `eval_a`, `eval_b` | `model`, `test` → `metrics`, `predictions` | | gate: each depends on a model used in `inference` |
| `media` | `a`, `b` ← predictions of the same `test`, so the script can join them by position → `data` | `a`, `b` ← rows of the two models | `step` |
| `watch` | `data` ← dataset with `prediction` | `data` ← `media.rows` with `prediction` | `step` |
| `out` | | sink; `client_id` differs from `mqtt`; `churn/predictions/…` and `churn/errors` do not match `customers/+` | its `with` |
| `inference` | 6 steps and 2 metrics, all required → `package` | | |

## Considered options

| Point | Refused | Why |
|---|---|---|
| Compatibility | reading the files and packages of 0.2 | two forms in the server, API, UI, tests and docs until 1.0 |
| | a command that converts the files | the change is small and done once; a page is enough |
| | `version: 2` | mallops is 0.x and the content is enough to tell the two forms apart. Cost: a mallops 0.2 answers a new file with an unknown field error |
| Sections | a list of steps inside `std/package` | a second language for graphs, and no branches |
| | a public `std/inference` written by hand | the same connections written twice, and possibly different |
| | `inference` handled by the runtime as a second graph | changes runtime, cache and lineage; one node does not |
| | expanding the section in the parser | needs the registry, which `mallops-edge` does not have there |
| Steps | a public Rust trait for steps and sources | freezes an API before it is proven. Own code uses a process |
| | copying the `with` of shared nodes in the graph | two truths: the artifact already has what was fitted |
| Rows | Arrow between nodes | a format in the core contract, and a conversion for each request |
| | joining branches by a key | needs a key in every row; the position is enough with one row per row |
| | dropping bad rows | the client would not know which answers are missing |
| | a second rules engine for live rows | the two would drift apart |
| Gate | optional metrics | a skipped evaluation would give an unchecked package |
| | every evaluation that shares a node with `inference` | a model that is only compared would block the package |
| Package | extending the package of 0.2 with optional fields | an older mallops refuses unknown fields anyway |
| | leaving host and port in a `serve:` section | they belong to the machine, not to the pipeline |
| | source and sinks outside the package | what is signed and tested would not be what runs |
| Processes | gRPC, or a container for each node | a server to write and run; see [#122](https://github.com/bighands2304/mallops/issues/122) |
| | one process for each request | the start of an interpreter for every row |
| | a second block, `std/external.rows`, with rows in chunks also in `build` | the two phases could not differ, but nothing can be learned from the whole dataset nor kept in the package |
| | a field `mode` for the role of the program | the section already tells it |
| | `std/source.external` and `std/sink.external` | more blocks for the same thing, own code |
| | a `std/external` that nobody reads works as a sink | a node added after it, such as a notification, would change how it behaves |
| | memory kept by mallops | it needs keys, order and size: it is [#85](https://github.com/bighands2304/mallops/issues/85), for the built-in steps |
| | using the script of the machine | not the one that was built; the package would not be complete |
| | retrying a failed step | hides errors and doubles side effects |
| Delivery | exactly once | needs transactions with every destination |
| | a single limit of 10 MiB for external sources | a large message would restart the source instead of being refused with its `id` |
| | acknowledging on arrival | a crash loses the message |
| | a configurable retry engine | one wait and an exit are enough: a supervisor restarts the server |
| | stopping at a row the sink refuses | the same message would stop every restart |
| Trust | a signature that also allows code | ADR-0020 D7: it says who made the package, not that it is safe |
| | one flag for everything | a package that only needs a broker would also get to run code |
| Monitoring | only on the input | the output of a combination is what changes when a model gets old |
| Batch | starting source and sinks | a pipeline run would publish to production |
| Deploy | guessing how to check an MQTT server | no health endpoint to ask; refused until there is one |
| Streaming | polling blocks inside the DAG | a run would never end (ADR-0007 D5) |

## Consequences

- Who uses 0.2 must rewrite the pipeline file and make the packages again.
- The simplest HTTP server needs two more blocks, `std/source.http` and `std/sink.reply`.
- One file describes how a model is made and how it is used, and the package holds all of it but the interpreter.
- The gate, signature and registry apply to the whole graph.
- A package can contain code and connections: `serve` needs explicit permissions that it did not need before, and only for those packages.
- A branch adds its time to the request, since nodes run one after the other.
- A changed source, sink or permission needs a restart, not a `SIGHUP`.
- Duplicates are possible with MQTT and external sources: consumers must accept them.

**Not in 0.3**: several sources; rows multiplied or dropped; memory between requests ([#85](https://github.com/bighands2304/mallops/issues/85)); WASM and gRPC blocks ([#122](https://github.com/bighands2304/mallops/issues/122), [#123](https://github.com/bighands2304/mallops/issues/123)); third-party Rust nodes; installing Python libraries; deploy blocks for sources other than http and grpc.

**To update with the implementation**: SPEC §3.7, §3.9, §3.10, §3.11, §3.13, §3.15, §4.1, §5 and §5.1; ARCHITECTURE §3, §4, §5, §7, §7.1, §7.2 and §8; the guides `pipeline-yaml`, `getting-started` and `python-sdk`; the page `package` becomes the one of `inference`, and a new page explains the migration; the references `serve`, `deploy`, `external`, `predictor`, `predict-batch`, `predict-forecast`, `explain`, `validate`, `profile`, `evaluate`, `edge`, `api`, `cli` and `lineage`, and new pages for sources and sinks; the feature lists and the edge dependency check in CI.
