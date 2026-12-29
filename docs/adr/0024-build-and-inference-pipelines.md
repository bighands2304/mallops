# 0024 — Build and inference pipelines

- Status: Proposed · 2026-12-29
- Refines: [0004](0004-agnostic-artifacts-and-flavors.md) (package contents), [0007](0007-core-contracts-revision.md) (D5, D7), [0009](0009-mqtt-blocks-and-serve-transport.md) and [0018](0018-mqtt-serving-transport.md) (MQTT settings and delivery), [0014](0014-http-control-api.md) (additive fields), [0016](0016-drift-trigger-by-push.md) (drift at a node), [0019](0019-shared-serve-command-in-mallops-edge.md) (flags), [0020](0020-package-signing.md) (what a signature allows), [0021](0021-deployment-metrics-in-the-api.md) (drift by node)

## Context

A package holds one model and at most one transform. Validation rules, a second model, the code that joins two models, the input topic and the output topic all stay outside of it, so what runs in production is not what was built and checked ([#281](https://github.com/bighands2304/mallops/issues/281)).

This ADR lets one `mallops.yaml` describe two graphs over the same blocks: **`build`**, the DAG of today, and **`inference`**, what happens to each request. `mallops run` runs the first and packs the second; `mallops serve` runs the package. It is the contract for the issues #282 to #295.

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
  model_b: { use: std/train.smartcore, with: { algorithm: random_forest_classifier, seed: 42 } }
  eval_a: { use: std/evaluate.classification, with: { gate: { metric: f1, min: 0.65 } } }
  eval_b: { use: std/evaluate.classification, with: { gate: { metric: f1, min: 0.65 } } }
  media:
    use: std/external.rows
    with:
      inputs: [a, b]
      command: [python3, ./media.py]
      files: [media.py]
      schema: [{ name: prediction, type: float64 }]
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
warning: blocks.media.with.columns: not set, so the columns `media` reads from `model_a` and `model_b` are not checked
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

- `blocks` holds the definitions, `build` and `inference` only the connections. Each is a map `<block>: { <port>: <block>.<output> }`.
- With `inference`, the core adds **one node** to the build DAG: id `inference`, block `std/inference`, one output `package`. The runtime, cache and lineage treat it as any other node.
- It is added by `validate()`, which knows the ports from the registry, not by the parser: `mallops-edge` parses the file without a registry.
- `build` may use the package: `score: { package: inference.package, data: raw.dataset }`.
- `std/inference` is registered but internal: absent from `mallops blocks list` and `GET /v1/blocks`, refused in `blocks.<id>.use`.
- `PipelineConfig::package_ref()` is the only answer to "which package is this pipeline's": `inference.package` if the section exists, else `serve.package`. `serve`, `register`, `deploy`, the API and `mallops-edge` use it.
- `build` without `inference` is the DAG of today in another notation (`serve:` allowed). `inference` without `build` is allowed: a graph of inference-only nodes.

The automatic node:

| Part | Content |
|---|---|
| input `step.<id>` (required) | the step of each shared node (D2) |
| input `metrics.<id>.<output>` (required) | the metrics that decide the gate (D5) |
| `with` | `{"v":1,"nodes":{"<id>":{"use","in","with"?}}}`; `with` only for inference-only nodes, `${env:…}` and `${secret:…}` literal |
| cache | `with`, the input ids and a hash of the `files` of inference-only nodes: a changed script is a new package |

Ids cannot contain a dot, so these port names cannot collide.

### D2 — What a shared node carries, and who may work on rows

A shared node carries its **only** output of `kind: model` or `kind: transform`.

| Block | Output used | Flavor |
|---|---|---|
| `std/preprocess.tabular` | `transform` | none (as today) |
| `std/train.*`, `std/external` and any block with one model output | its model | the model's |
| `std/validate.tabular` | `step` (new) | `mallops-rules` |
| `std/monitor.profile` | `step` (new) | `mallops-profile` |
| `std/external.rows` | `step` (new) | `mallops-rows` (runs code) |

- None or more than one such output: the block cannot be in `inference`.
- Only `std/source.*`, `std/sink.*` and `std/external.rows` may be inference-only.
- `std/package` refuses a transform that has a flavor: a `step` is not a preprocessing transform.
- An unknown flavor, or a transform without flavor that `std/preprocess.tabular` cannot load, fails when the package is **created**.

Contents of the steps (`kind: transform`):

| Flavor | Format | Payload |
|---|---|---|
| `mallops-rules` | `json` | `rules.json`: `{"v":1,"config":<with>,"columns":[{"name","type"}]}`, the types seen in `build` |
| `mallops-profile` | `json` | `profile.json`, the same document as the `profile` output |
| `mallops-rows` | `dir` | `step.json`: `{"v":1,"config":<with>,"input_columns":{"<port>":[…]},"output_columns":[…]}`, and the scripts under `files/` |

### D3 — Ports

In `build`, ports are those of the block. In `inference` they are always these, whatever the block calls them in `build`:

| Node | Inputs | Output |
|---|---|---|
| `std/source.*` | none | `rows` |
| `std/sink.*` | `data` | none |
| `std/external.rows` with `inputs` | one per name in `inputs` | `rows` |
| any other | `data` | `rows` |

New blocks and outputs, as declared in their `BlockSpec`:

| Block | Stage | Inputs | Outputs |
|---|---|---|---|
| `std/source.http`, `.grpc`, `.mqtt`, `.external` | `serve` | none | `rows` (`dataset`, format `rows`) |
| `std/sink.reply`, `.mqtt`, `.external` | `serve` | `data` (`dataset`, format `rows`) | none |
| `std/external.rows` | `custom` | `data`, or the names in `inputs` (`dataset`, `parquet`) | `data` (`dataset`, `parquet`), `step` (`transform`, `dir`) |
| `std/validate.tabular` 0.3.0 | | as today | adds `step` (`transform`, `json`) |
| `std/monitor.profile` 0.2.0 | | `data` **or** `features` (`features`, `parquet`; the target is left out) | adds `step` (`transform`, `json`) |
| `std/evaluate.*` 0.2.0 | | as today | adds `predictions` (`dataset`, `parquet`) |
| `std/predict.batch` 0.2.0 | | as today | as today |

- Format `rows` exists only to describe the ports: no artifact has it, and blocks of stage `serve` stay refused in `build`.
- `predictions` has the rows of `test`, in the same order, with the columns `prediction` (type of the target for classification, `float64` for regression, `int64` for clustering) and, for binary models that give it, `probability` (`float64`). With a failed gate and `on_fail: skip` it is stored like `metrics`, and the nodes that need it are skipped.
- In `build` the inputs of `std/external.rows` are datasets: `features.train` and `features.test` do not fit.

### D4 — Rows

- Between inference nodes travel **rows**: JSON objects. A request is a list of rows; every node answers **one row per row, in the same order**, so branches rejoin by position.
- Types are written as in `/predict`: dates `YYYY-MM-DD`, timestamps RFC 3339, `NaN` and infinities as `null`.
- Nodes run one after the other, in topological order.

| Node | Row in → row out |
|---|---|
| source | the body → its rows. An object is one row, an array is many, an empty array is answered `[]` (or acknowledged) without running the graph |
| `mallops-rules`, `mallops-profile` | unchanged |
| preprocessing | the transformed columns, without the target. Extra keys are ignored, as today |
| model | only `prediction`, `probability` or `probabilities`. The node picks the model's input columns; the others are ignored |
| `std/external.rows` | the row answered by the script (D9) |

**Refused rows.** A node that refuses one row refuses the **whole request**. The error carries the node, the index and a message, never the value:

```json
{"error": "row 3 refused by `validate`: checks.tenure_months.max: 1 violating row(s)", "node": "validate", "index": 3}
```

In `build` and in batch the block fails with the same text. A row is never dropped silently.

**Columns.** `mallops validate` checks ports, names and cycles. `mallops run` checks the columns before it creates the package:

| Node | Columns it needs | Columns it gives |
|---|---|---|
| source | | unknown: any column may arrive |
| rules, profile | none | those received |
| preprocessing | `io_schema.input` without the target | `io_schema.output` without the target |
| model | `io_schema.input` | `prediction`, and `probability` if binary |
| `external.rows`, shared, one input | `with.columns` | those seen in `build`, without the ones that did not arrive |
| `external.rows`, inference-only, one input | `with.columns` | those received plus `schema` |
| `external.rows`, several inputs | `with.columns` | exactly `schema` |

After a source, and after a node whose output is unknown, a missing column is found on the request (400).

**Rules on live rows.** The function that evaluates `std/validate.tabular` today runs on a small table made from the rows:

| Check | On live rows |
|---|---|
| `min`, `max`, `allowed`, `schema` types, `allow_extra_columns`, `max_null_fraction: 0` | applied |
| `unique`, `min_rows`, `max_null_fraction` above 0 | only in `build`; listed once in the log at start |
| a missing column | refused only if a node downstream declares it as needed (so not the target) |

`on_fail` counts only in `build`.

### D5 — Quality gate

- The automatic node requires every `kind: metrics` output of the nodes of stage `evaluate` or `custom` that depend on a node used in `inference` and do not depend on `inference.package`.
- A failed gate (`metadata.gate.passed: false`) or a skipped evaluation gives no package, as with `std/package`.
- The gate judges each model, not their combination. To judge the combination, evaluate `media.data` with a block of your own.

In the example: `eval_a.metrics` and `eval_b.metrics`. See also [Points to confirm](#points-to-confirm).

### D6 — Package v2

An artifact `kind: package`, `format: dir`, `flavor: mallops-graph`:

```text
package.json
nodes/000/…      payload of a step or model; `files/` of an inference-only script
metrics/000/…
```

Numbers are positions in the sorted ids: names that differ only by case, or reserved on Windows, are not a problem. `package.json` of the example (ids and manifests shortened):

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
    "media":    {"use": "std/external.rows", "in": {"a": "model_a.rows", "b": "model_b.rows"},
                 "artifact": {"id": "5c1d…", "manifest": {"kind": "transform", "flavor": "mallops-rows", "…": "…"}, "path": "nodes/001"}},
    "model_a":  {"use": "std/train.smartcore", "in": {"data": "features.rows"},
                 "artifact": {"id": "39a3…", "manifest": {"kind": "model", "flavor": "smartcore-logistic", "…": "…"}, "path": "nodes/002"}},
    "model_b":  {"use": "std/train.smartcore", "in": {"data": "features.rows"},
                 "artifact": {"id": "c4a7…", "manifest": {"kind": "model", "flavor": "smartcore-random-forest-classifier", "…": "…"}, "path": "nodes/003"}},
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
| `io_schema.output` | the columns that reach the sinks; `[]` if unknown or different between sinks |
| `nodes.<id>` | `artifact` for shared nodes; `with` for inference-only ones, plus `"path"` if they have `files` |
| `path` | only directories with files are numbered |

The **manifest** of the package has the summary that deploy, signing and the API need without downloading it:

```json
{"metadata": {"inference": {
  "source": "std/source.mqtt",
  "sinks": ["std/sink.mqtt"],
  "flavors": ["mallops-profile", "mallops-rows", "mallops-rules", "smartcore-logistic", "smartcore-random-forest-classifier"],
  "code": ["media"],
  "env": ["BROKER_URL"],
  "secrets": ["MQTT_PASSWORD"],
  "connections": [{"node": "mqtt", "url": "${env:BROKER_URL}"}, {"node": "out", "url": "${env:BROKER_URL}"}],
  "tls_files": []
}}}
```

The loader computes the same summary from `package.json` and refuses the package if they differ.

- **v1 stays.** `std/package` still writes v1, with the same id. The loader reads `schema_version` first, then the rest.
- **v1 runs as a graph**: source and `sink.reply` of the chosen transport, then [profile] → [preprocessing] → model. Its answers and error bodies do not change.
- **An older mallops** refuses a v2 with an error about an unknown field, not about the version. This cannot be changed any more.

### D7 — One executor, for `serve` and batch

Two phases. **Process**: the rows go through all nodes up to the sinks' inputs. **Confirm**: the sinks are called, and only when all accept are the drift windows updated and the source acknowledged. `sink.reply` is called last.

`std/predict.batch` on a v2:

- `data` replaces the source, and **no sink and no source is started**. Rows are processed in chunks of 1000.
- The output is the row that would reach the sink, with all its fields, plus `keep_columns`. If the sinks read different nodes, `with.output: <node>` is required.
- Column types: the declared ones where known, else `bool`, `int64`, `float64` or `string`; nested values become JSON text.
- Code runs without a flag: a pipeline is trusted code ([ADR-0007](0007-core-contracts-revision.md) D7).

`std/predict.forecast` and `std/explain.package` accept a v2 only if, without rules and monitors, it is source → [preprocessing] → one model → sinks. Otherwise: `package <id>: std/explain.package needs one model and no other step, found: media, model_a, model_b`.

### D8 — Sources and sinks

One source per graph, one or more sinks. They are inside the package: a different topic is a different package.

| Block | `with` |
|---|---|
| `std/source.http`, `std/source.grpc` | none. Address from `--host` and `--port`; same routes, authentication and body as today |
| `std/source.mqtt` | `connection`, `topic`, `error_topic` (all required), `qos` (0 or 1, default 1), `drift_topic` |
| `std/source.external` | `command`, `files` (required), `env`, `secrets` |
| `std/sink.reply` | none |
| `std/sink.mqtt` | `connection`, `topic` (required), `qos` (0 or 1, default 1), `retain` (default `false`) |
| `std/sink.external` | `command`, `files` (required), `env`, `secrets`, `timeout_secs` (default 30) |

- `connection` is the one of `serve.mqtt` ([ADR-0018](0018-mqtt-serving-transport.md)), with the same checks and MQTT 5.
- `sink.mqtt` publishes **one message per row**, a JSON object. `topic` accepts `{column}`, as `std/storage.mqtt`, and `{topic.N}` when the source is `source.mqtt`; for a repeated name `{topic.N}` wins. `correlation_data`, `request_topic` and `request_packet_id` are copied from the request as in ADR-0018.
- Message to `error_topic`: `{"error":"…","status":400,"node":"validate","index":0}`; `node` and `index` only if known.
- A resolved `error_topic`, `drift_topic` or sink `topic` that can match the source `topic` is refused, as in ADR-0018. Two connections of a package to the same `url` need different `client_id`s, or the broker would disconnect them in turn.
- `${env:NAME}` of an inference-only node stays literal in the package and is resolved when the server starts. That of a shared or build-only node is resolved by `mallops run`, as today, and **its value ends in the package**.

### D9 — Own code: `std/external.rows`

| `with` | Default | Meaning |
|---|---|---|
| `command` | required | list of arguments, never a shell |
| `files` | required | files next to `mallops.yaml` that go in the package: regular files, relative paths, no links |
| `inputs` | none: one input `data` | names `[a-z][a-z0-9_]*`, two or more |
| `columns` | none, with a warning | columns the script reads: a list, or `{<input>: [names]}` with `inputs` |
| `schema` | `[]`; required with `inputs` | `[{name, type}]` of the columns the script adds or changes |
| `target` | none | column that exists only in `build`: the script never receives it |
| `env`, `secrets` | `[]` | names, with the rules of `std/external` |
| `timeout_secs` | 30 | for each request to the script, and for its start |

- The script runs in a **copy** of `files`, which is also its working directory, already in `build`. Every argument that starts with `./` must be in `files`. The interpreter and its libraries come from the machine.
- The script answers the **whole new row**. A key it did not receive and that is not in `schema` is an error.
- **One input**: `target` and, with `columns`, every column not listed are kept aside and put back after the answer. An answer that contains one of them is an error.
- **Several inputs**: the script receives `{"<input>": row}` and only `schema` comes out. In `build` the inputs must have the same number of rows, else the block fails.
- `build`, batch and `serve` behave in the same way. `build` and batch send chunks of 1000 rows.

### D10 — Protocol of the processes

One UTF-8 JSON object per line, stdin and stdout, logs on stderr: the protocol of the Python predictor ([reference](../reference/predictor.md)), with the additions below. Every process first writes `{"v":1,"type":"ready"}`. Unknown fields must be ignored, unknown `type`s are an error.

**Step** (`std/external.rows`), one request at a time:

```json
{"id":1,"type":"predict_batch","inputs":[{"a":{"prediction":1,"probability":0.9},"b":{"prediction":0,"probability":0.4}}]}
{"id":1,"ok":true,"outputs":[{"prediction":0.65}]}
{"id":1,"ok":false,"reject":{"index":0,"message":"`a` has no probability"}}
{"id":1,"ok":false,"error":"division by zero"}
```

The first line is from mallops, the others are the three possible answers. With one input, each element of `inputs` is the row itself. `reject` refuses the data (400); `error` is a failure of the script (500).

**Source** (`std/source.external`): the process sends when it wants, mallops answers in any order.

```json
{"type":"message","id":"42","rows":[{"tenure_months":15,"monthly_charges":87.84,"support_calls":2,"contract":"year"}]}
{"type":"ack","id":"42"}
{"type":"reject","id":"42","status":400,"node":"validate","index":0,"message":"checks.tenure_months.max: 1 violating row(s)"}
```

- `id` is a non-empty string, unique among the messages not answered yet. `rows` is an array.
- The process must restart from its last answered message. A `reject` is final: storing the message elsewhere is up to the process.
- When the window (`--max-concurrency`) is full mallops stops reading, so the process must read stdin also while it writes.
- Exit code 0 means the data is finished: the server completes what it has and exits with 0.

**Sink** (`std/sink.external`), one request at a time:

```json
{"id":7,"type":"write","rows":[{"prediction":0.65}]}
{"id":7,"ok":true}
{"id":7,"ok":false,"reject":{"index":0,"message":"unknown customer"}}
{"id":7,"ok":false,"error":"connection refused"}
```

The text of `reject` and `error` comes from the script: the guide must say not to put values in it. mallops sends it to the client or source but does not log it.

**Life of a process**

| | Step | Source | Sink |
|---|---|---|---|
| Start | when the package is loaded | after steps and sinks are ready | when the package is loaded |
| `ready` missing after 30 s (steps and sinks: `timeout_secs`) | load fails | load fails | load fails |
| Environment | cleared: `PATH`, `SYSTEMROOT` on Windows, `env`, `secrets` | same | same |
| After a crash, timeout or invalid line | killed; the next request starts it again | started again | started again for the same write |
| Stop | killed when idle | no more reading; answers for what is in progress; stdin closed; killed after 5 s | stdin closed; killed after 5 s |

Only the direct child is killed, as today.

### D11 — Delivery

**At least once**: a message can be delivered twice, never lost without an error. The source is acknowledged only when all sinks accepted. With several sinks or rows, those already written are not undone.

### D12 — Failures

| What happens | http, grpc | `source.mqtt` | `source.external` |
|---|---|---|---|
| Body not valid, or row refused by a node | 400 | `error_topic` 400, then ack | `reject` 400 |
| Message larger than `--max-body-bytes` | 413 | `error_topic` 413, then ack | `reject` 413 |
| Too many requests | 503 | the broker waits (`receive_maximum`) | mallops stops reading |
| Step crashes, answers badly or exceeds `timeout_secs`; model error | 500, not retried | `error_topic` 500, then ack | `reject` 500 |
| Processing exceeds `--timeout` | 504; the script is not killed | `error_topic` 504, then ack | `reject` 504 |
| Sink refuses **that row** (`reject`, message too large for the broker, resolved topic with placeholders invalid or refused by the broker) | 400 | `error_topic` 400, then ack | `reject` 400 |
| Sink down or in error | wait at most the time left of `--timeout`, then 502; the server stays up | wait `--sink-timeout`, then exit 1 without ack | same |
| Broker refuses a topic without placeholders (sink or `error_topic`) | exit 1: the setting is wrong for every request | same, without ack | same |
| `error_topic` cannot be written | | broker down: as a sink that is down. Message or resolved topic refused: logged and acknowledged (ADR-0018) | |
| Source down at start | exit 1 | exit 1 | exit 1 |
| Source down later | | reconnects as in ADR-0018 | starts again after 1 s, doubled up to 30 s; exit 1 after 5 exits in a row without an ack |
| `SIGTERM`, `Ctrl-C` | no new requests; what is in progress has 30 s | same; the rest is not acknowledged | same |

- While it waits, `sink.mqtt` reconnects as MQTT does today and `sink.external` repeats the same write every second.
- Every refusal increases `mallops_serve_rejected_total{node,status}` and logs node, index and status, without values. One bad message therefore cannot stop the server at every restart.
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
| Start and request of a script | 30 s | `with.timeout_secs`; fixed for `source.external` |
| Line of the protocol | 64 MiB | fixed |
| stderr kept for the error of a crashed script | last 4 KiB | fixed |
| Chunk in `build` and batch | 1000 rows | fixed |
| End of the requests in progress at stop | 30 s | fixed |
| Drift window | as today | `with` of `std/monitor.profile` |

### D14 — Trust

Everything is refused by default, **before** resolving a variable, starting a process or opening a connection, and again at every `SIGHUP`.

| The package has | Starts only with |
|---|---|
| code: `mallops-rows` nodes, `source.external`, `sink.external`, model flavors that run code | `--trust-unsafe-flavors`, also when signed ([ADR-0020](0020-package-signing.md) D7) |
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
- `mallops sign` prints source, sinks, flavors, code, `env`, secrets, connections and TLS files before the key, so that who signs sees what they allow.
- The control API still refuses a write that adds a new `${env:NAME}`, wherever it is.

### D15 — Monitoring

`std/monitor.profile` can be at any point of `inference`, more than once. It counts the columns that are there and that the profile has.

| Where | v1 package | v2 package |
|---|---|---|
| `GET /monitor` | unchanged | `{"package":"…","nodes":{"watch":{"window":100,"rows":12,"columns":{…}}}}` |
| webhook, `drift_topic` | unchanged | adds `"node":"watch"` |
| logs | unchanged | add `node` |

A graph without profiles answers with `"nodes":{}`. Requests that were refused or not delivered are not counted.

### D16 — Command line, deploy, edge

`mallops serve` and `mallops-edge serve`:

| Option | With a v2 package |
|---|---|
| `--transport` | error: the source is in the package |
| `--host`, `--port` | http and grpc; `--port` is an error with the others, `--host` then applies to `--metrics-port` |
| `--metrics-port` | every source but http |
| `--max-batch-size` above 1 | only with exactly one model node, else error |
| `--auth-token-secret` | http and grpc; with the others needs `--metrics-port`, as MQTT today |
| `--sink-timeout SECS` | new; an error with a v1 |
| `--trust-package-io` | new; no effect with a v1 |

- With `inference`, `serve:` is an error in the file: these options are the only settings.
- `SIGHUP` with the same source and sinks (`use` and literal `with`) swaps the graph without losing requests. Otherwise it is refused, the old package stays and the log says to restart. A v1 counts as `source.http` or `source.grpc` with `sink.reply`; one served over MQTT cannot be swapped with a v2.
- `mallops graph` draws `inference` as a node of `build` and as its own graph. JSON adds `"inference":{"nodes":[…],"edges":[…]}`.
- `mallops api --triggers` never watches the node `inference` as a data source.

`std/deploy.local` and `std/deploy.docker`, in `build` with `package: inference.package`:

- They read the summary in the manifest: transport from `source` (`--transport` is not passed), and `env` and `secrets` to pass to the server by name.
- New field `trust_package_io`, next to `trust_unsafe_flavors`. A missing permission, an unset variable or secret, `with.transport`, TLS files with docker, and any source but http and grpc are errors **before** the old server is stopped.

`mallops-edge` runs what is pure Rust: http and MQTT sources, `sink.reply`, `sink.mqtt`, rules, preprocessing, `smartcore-*` and `onnx` models, monitors. For the rest it exits at start: ``this build cannot run `std/external.rows` (node `media`)``.

### D17 — `serve` stays a command

ADR-0007 D5 is refined, not reversed: `inference` is packed by the DAG and run by `mallops serve`. mallops does not become a streaming engine: no windows, no state between rows, no joins between messages.

### D18 — Validation

All errors are reported together, each with its path. **C** = core, during `validate()`; **I** = `std/inference`, whose paths the core rewrites from `blocks.inference.with.nodes.<id>…` to `inference.<id>…`; **R** = `mallops run`, before the package is created.

| Path | Error | By |
|---|---|---|
| `blocks.<id>.in` | not allowed with `build` or `inference` | C |
| `blocks.<id>.use` | `std/inference` cannot be used directly | C |
| `blocks.inference` | the id is reserved when the section `inference` exists | C |
| `blocks.<id>.cache`, `.seed` | no effect on an inference-only node | C |
| `blocks.<id>.with…` | error of the block's own configuration, also for inference-only nodes (on a copy with `${env:…}` resolved, if set) | C |
| `blocks.<id>.with…` | `${env:MALLOPS_SECRET_*}` in an inference-only node | C |
| `build.<id>`, `inference.<id>` | not defined in `blocks` | C |
| `build.<id>` | sources and sinks belong in `inference` | C |
| `build.<id>.<port>` | unknown port, missing required port, wrong kind or format, unknown node or output, cycle: the errors of `blocks.<id>.in.<port>` today | C |
| `inference.<id>` | must also be in `build` | I |
| `inference.<id>` | no output, or more than one, of kind `model` or `transform` | C |
| `inference.<id>.<port>` | the reference is not `<node>.rows`, the node is not in `inference`, or is a sink; cycle | C |
| `inference.<id>.<port>` | unknown or missing port (D3) | I |
| `inference` | no source, more than one source, or no sink | C |
| `inference` | http and grpc need exactly one `std/sink.reply`; the others allow none | I |
| `blocks.<id>.with.topic`, `.connection.client_id` | loop between topics; same `client_id` on the same `url` | I |
| `inference` | this build does not have `std/inference` | C |
| `serve` | not allowed with `inference` | C |
| `register` | needs `inference` or `serve` | C |
| `inference.<id>.<port>` | ``column `x` is needed by `model_a` but `features` does not give it`` | R |

**Warnings** do not change the exit code: a block defined and never used (`blocks.<id>`); `std/external.rows` without `columns`; an unset `${env:…}` of an inference-only node. They need a new channel: `ValidatedPipeline::warnings()`, lines `warning: <path>: <message>` on stderr, and `"warnings":[{"path","message"}]` in `mallops validate --json` and the API.

### D19 — Compatibility

| | Before | After |
|---|---|---|
| YAML without `build` and `inference` | valid | same meaning, same nodes. `blocks.<id>.in` stays, with no deprecation |
| YAML with the new sections, older mallops | | refused: unknown field |
| Package v1, new mallops | | same id, answers and options |
| Package v2, older mallops | | refused (D6) |
| Cache of `std/validate.tabular`, `std/monitor.profile`, `std/evaluate.*` | valid | runs again once: the version changes, since the cache does not check that an entry has all the outputs. Existing outputs keep their ids. Each needs a test that starts from an old entry |
| Cache of `std/predict.batch` | valid | runs again once |
| `pipeline_hash` in lineage | | changes for pipelines that use those blocks, since it includes their version |
| `runs/<id>/config.json` | `blocks` | adds `build` and `inference` if present, `v` stays 1. `env` has only the variables read by `mallops run` |
| `mallops runs compare` | compares `blocks` | also the two sections |
| API `/v1` | | only new fields: `build`, `inference`, `warnings`; `nodes` in the deployment metrics, where `drift` is present only for a v1 |
| Core API | | additive |

## The example against the rules

| Node | `build` | `inference` | Carries |
|---|---|---|---|
| `raw` | no inputs → `dataset` | | |
| `mqtt` | | source, `with` complete, no `sink.reply` in the graph | its `with` |
| `validate` | `data` ← dataset | `data` ← `mqtt.rows`. `min_rows` only in `build`; `churned` missing is accepted, nobody downstream needs it | `step` |
| `features` | `data` ← dataset | `data` ← `validate.rows`; needs the 4 selected columns | `transform` |
| `model_a`, `model_b` | `train` ← features | `data` ← `features.rows`; the 5 columns that `features` gives | `model` |
| `eval_a`, `eval_b` | `model`, `test` → `metrics`, `predictions` | | gate |
| `media` | `a`, `b` ← predictions of the same `test`, so the same number of rows → `data` | `a`, `b` ← rows of the two models | `step` |
| `watch` | `data` ← dataset with `prediction` | `data` ← `media.rows` with `prediction` | `step` |
| `out` | | sink; `client_id` differs from `mqtt`; `churn/predictions/…` and `churn/errors` do not match `customers/+` | its `with` |
| `inference` | 5 steps and 2 metrics, all required → `package` | | |

## Points to confirm

**The gate also counts models that are not used** (D5). With a third model that is only compared:

```yaml
eval_c: { model: model_c.model, test: features.test }   # model_c is not in `inference`
```

`eval_c` depends on `features`, which is in `inference`, through its port `test`. By the rule of D5 its failed gate prevents the package, although `model_c` would not be in it.

Proposed correction: if the ancestors of the evaluation include nodes with a `kind: model` output, at least one of them must be used in `inference`. The correction alone lets the package be created; today a run with any skipped node also leaves `runs/latest.json` as it was and does not register. For the pipeline to publish, that rule should ignore the skipped nodes on which `inference.package` does not depend.

## Considered options

| Point | Refused | Why |
|---|---|---|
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
| Package | extending v1 with optional fields | an older mallops refuses unknown fields anyway |
| | source and sinks outside the package | what is signed and tested would not be what runs |
| Processes | gRPC, or a container for each node | a server to write and run; see [#122](https://github.com/bighands2304/mallops/issues/122) |
| | one process for each request | the start of an interpreter for every row |
| | using the script of the machine | not the one that was built; the package would not be complete |
| | retrying a failed step | hides errors and doubles side effects |
| Delivery | exactly once | needs transactions with every destination |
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

- One file describes how a model is made and how it is used, and the package holds all of it but the interpreter.
- The gate, signature and registry apply to the whole graph.
- A package can contain code and connections: `serve` needs explicit permissions that it did not need before, and only for those packages.
- A branch adds its time to the request, since nodes run one after the other.
- Duplicates are possible with MQTT and external sources: consumers must accept them.

**Not in 0.3**: several sources; rows multiplied or dropped; memory between rows ([#85](https://github.com/bighands2304/mallops/issues/85)); WASM and gRPC blocks ([#122](https://github.com/bighands2304/mallops/issues/122), [#123](https://github.com/bighands2304/mallops/issues/123)); third-party Rust nodes; installing Python libraries; deploy blocks for sources other than http and grpc.

**To update with the implementation**: SPEC §3.7, §3.9, §3.10, §3.11, §3.13, §3.15, §4.1, §5 and §5.1; ARCHITECTURE §3, §4, §5, §7, §7.1, §7.2 and §8; the guides `pipeline-yaml`, `getting-started` and `python-sdk`; the references `package`, `serve`, `deploy`, `external`, `predictor`, `predict-batch`, `predict-forecast`, `explain`, `validate`, `profile`, `evaluate`, `edge`, `api`, `cli` and `lineage`, and new pages for sources, sinks and `external.rows`; the feature lists and the edge dependency check in CI.
