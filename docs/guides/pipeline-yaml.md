# Pipeline YAML (`mallops.yaml`)

A `mallops.yaml` describes a pipeline: the blocks to run and how they connect, where results are stored,
optionally which model to serve and register, and when to run by itself.

```yaml
version: 1                      # always 1
name: churn                     # pipeline name
store: { path: .mallops }       # where artifacts go (optional)
lineage: [{ sink: json }]       # run history (optional)
blocks:                         # the steps
  raw:
    use: std/ingest.csv
    with: { path: data/customers.csv }
  features:
    use: std/preprocess.tabular
    in: { data: raw.dataset }   # input port <- <node>.<output>
    with: { target: churned, steps: [{ split: { test: 0.25 } }] }
serve: { package: package.package }   # what `mallops serve` exposes (optional)
register: { model: churn }            # register the package after a run (optional)
triggers: { schedule: ["@daily"] }    # run by itself (optional)
```

Blocks run in dependency order, not file order: `in:` decides what runs after what. Independent blocks run in parallel.
Unknown keys and duplicate names are errors, reported with file, line and column.

| Key | Required | Default | Purpose |
|---|:---:|---|---|
| `version` | yes | | `1` |
| `name` | yes | | pipeline name, matched by `mallops serve` |
| `store` | | `{ kind: local, path: ./.mallops }` | [where artifacts are stored](#store) |
| `lineage` | | `[{ sink: json }]` | [where run history goes](#lineage) |
| `blocks` | yes | | [the pipeline steps](#blocks) |
| `build` <!-- md:since 0.3.0 --> | | | [connections of the run](#build-and-inference) |
| `inference` <!-- md:since 0.3.0 --> | | | [what happens to each request](#inference) |
| `serve` | | | [what `mallops serve` exposes](#serve) |
| `register` <!-- md:since 0.2.0 --> | | | [register the package in the model registry](#register) |
| `triggers` <!-- md:since 0.3.0 --> | | | [run the pipeline on a schedule, an alert, or new data](#triggers) |

## Build and inference

<!-- md:since 0.3.0 -->

A file with `build` or `inference` has the form with the sections: `blocks` only says what each block is, and `build` says how they connect:

```yaml
version: 1
name: churn
blocks:                      # definitions: no `in:`
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  features:
    use: std/preprocess.tabular
    with: { target: churned, steps: [{ split: { test: 0.25 } }] }
  old_model: { use: std/train.smartcore, with: { algorithm: logistic_regression } }
build:                       # block: { input port: <block>.<output> }
  raw: {}                    # no inputs
  features: { data: raw.dataset }
```

```text
$ mallops validate
warning: blocks.old_model: defined but not used in `build` or `inference`
ok: churn (2 blocks)
```

| Rule | Form of 0.2 (no sections) | With the sections |
|---|---|---|
| Connections | `blocks.<id>.in` | `build.<id>` |
| Blocks that run | all of `blocks` | those listed in `build` |
| `serve:` | allowed | not allowed |
| `register:` | needs `serve:` | needs `inference` |

The form of 0.2 still works. To serve a model, keep using it for now.

### `inference`

`inference` describes what happens to each request, with the blocks of the same file:
`<block>: { <port>: <block>.rows }`. It needs one source, at least one sink and no cycles.
A block in `build` and in `inference` must have exactly one output of kind `model` or `transform`.
`mallops run` adds a node named `inference` that packs the section, so that name is reserved.

```yaml
blocks:
  # ... raw, features, model and eval as above
  api: { use: std/source.http }
  reply: { use: std/sink.reply }
inference:
  api: {}                        # the source has no inputs
  features: { data: api.rows }
  model: { data: features.rows }
  reply: { data: model.rows }
```

The source is `std/source.http` or `std/source.grpc`; it decides how `mallops serve` is called.

`mallops run` creates the [package](../reference/package.md#package-of-the-inference-section) as the output
`inference.package`, and [`mallops serve`](../reference/serve.md#inference-graph) runs it.

!!! warning "Not everywhere yet"
    `sign` and batch predictions cannot use this package, and `inference` cannot run monitors.
    [Validation rules](../reference/validate.md#on-live-requests) and
    [scripts](../reference/external.md#inference-protocol) do run.

### Warnings

Warnings do not stop `validate`, which exits with `0`. Each is a line `warning: <path>: <message>` on stderr.

| Message | Meaning |
|---|---|
| ``defined but not used in `build` or `inference` `` | the block does not run |
| `NAME is not set` | unset variable in a block that is in neither section; its `with:` is not checked |
| `NAME is a secret and is not read` | `${env:MALLOPS_SECRET_…}` in a block that is in neither section; its `with:` is not checked |
| `NAME is not set, checked when the server starts` | unset variable in a block that is only in `inference` |
| ``connected only in `build`: the script will not receive it in requests`` | an input of a shared `std/external` block is connected in `build` but not in `inference` (path `inference.<id>.<port>`) |

## `store`

| Field | Default | Description |
|---|---|---|
| `kind` | `local` | `local`, `memory` (nothing persisted) or `object` (S3, GCS, Azure: see [Artifact stores](../reference/store.md)) |
| `path` | `./.mallops` | directory (relative to `mallops.yaml`) or URL such as `s3://bucket/prefix` |

`mallops serve` and `register:` need a persistent store, so not `memory`.

## `lineage`

A list of sinks that record what each run did, or `lineage: off`.

```yaml
lineage:
  - sink: json                    # runs/<run-id>/lineage.json in the store (default)
  - sink: sqlite                  # queryable, used by `mallops runs`
    with: { path: lineage.db }
```

Sinks: `json`, `sqlite` <!-- md:since 0.2.0 -->, `openlineage` <!-- md:since 0.2.0 --> (Marquez and others), `mlflow` <!-- md:since 0.2.0 -->.
Their options are in [Lineage sinks](../reference/lineage.md).

## `blocks`

Each key is a node id (letters, digits, `_`, `-`).

| Field | Description |
|---|---|
| `use` | block to run, e.g. `std/ingest.csv`. `mallops blocks list` shows them all with their ports |
| `in` | inputs: `port: <node>.<output>` (form of 0.2; with the sections use [`build`](#build-and-inference)) |
| `with` | block settings, documented on each block's page |
| `cache` | `false` always re-runs this node |
| `seed` | number added to the cache key and lineage; blocks that use randomness read their own `seed` from `with:` |

**Inputs.** Every required input must be connected and must match the kind of data the port accepts.
Optional inputs are marked `?` in `mallops blocks list` (e.g. `std/package`'s `preprocess?`).

**Skipping.** A block can skip itself, for example an evaluation whose quality gate fails.
Every block that needs its output is then skipped too.

**Caching.** A node is not re-run when its block version, `with:`, `seed` and inputs are all unchanged.
`mallops run --no-cache` re-runs everything.

## Environment variables and secrets

Inside `with:`, `store.path` and lineage `with:` strings:

| Syntax | Replaced by | Use for |
|---|---|---|
| `${env:NAME}` | the variable's value, when the file is loaded (unset = error) | paths, hosts, switches |
| `${secret:NAME}` | nothing in the file: the block reads `MALLOPS_SECRET_NAME` at run time | passwords, tokens, keys |

!!! warning "Never put credentials in `${env:…}`"
    `${env:…}` values become part of the configuration: they are saved with the run (`runs/<id>/config.json`),
    shown by `mallops runs`, and sent to MLflow. `${secret:…}` values are never stored or logged. See [Security](../security.md#secrets).

<!-- md:since 0.3.0 --> With the sections, only blocks listed in `build` need their variables when the file is loaded.
In the `with:` of any other block `${env:NAME}` stays as written, and an unset one is a [warning](#warnings).
A block that is only in `inference` cannot use `${env:MALLOPS_SECRET_…}`: name the secret in the block's secret setting.
[`mallops serve`](../reference/serve.md#options) resolves only `store.path` in a file with the sections, and does not
validate it: use `mallops validate`.

Other `${...}` text (like `${HOME}`) is left as is. `use`, `in`, `register` and `triggers` are never interpolated; in `serve:`, only string fields of `serve.mqtt` interpolate `${env:…}`.

## `serve`

```yaml
serve:
  package: package.package   # required: a `package` output
  host: 127.0.0.1            # default
  port: 8080                 # default; 0 = any free port
  transport: http            # http | grpc | mqtt
  # mqtt: { ... }            # required when transport is mqtt
```

`serve:` is not a block: `mallops run` builds the package, `mallops serve` serves the one from the last fully successful run.
Command-line flags override these values. `transport` <!-- md:since 0.2.0 -->: see [gRPC](../reference/serve.md#grpc) and
[MQTT](../reference/serve.md#mqtt) <!-- md:since 0.3.0 -->.
The [deploy blocks](../reference/deploy.md) use `transport` too <!-- md:changed 0.3.0 -->.

## `register`

<!-- md:since 0.2.0 -->

```yaml
register:
  model: churn
```

After a successful run, `mallops run` adds the package as a new version of the model `churn` in the
[model registry](../reference/models.md). Needs a persistent store.

| Form | Package | A successful run has |
|---|---|---|
| with `inference` <!-- md:since 0.3.0 --> | `inference.package` | no failed node, and `inference` made the package |
| form of 0.2 (needs `serve:`) | `serve.package` | no failed or skipped node |

- If the same package is already a version of the model, nothing is added.
- New versions have no stage: promote them with `mallops models promote churn <version> production`.
- If registration fails, `mallops run` exits with `1` even though the run itself succeeded.

## `triggers`

<!-- md:since 0.3.0 -->

```yaml
triggers:
  schedule:
    - "0 3 * * *"       # every day at 03:00 UTC
    - "*/30 8-18 * * 1-5"  # every half hour, 08:00-18:30 UTC, Monday to Friday
  alerts: true             # also run when an alert arrives
  new_data: true           # also run when a source file or remote object changes
```

| Key | Default | Meaning |
|---|---|---|
| `schedule` | `[]` | cron expressions ([below](#schedule)) |
| `alerts` <!-- md:since 0.3.0 --> | `false` | accept [`POST /v1/triggers/alert`](../reference/api.md#alerts) ([below](#alerts)) |
| `new_data` <!-- md:since 0.3.0 --> | `false` | check sources every 60 s and run when one changes ([below](#new_data)) |

Triggers work only with `mallops api --triggers`; `mallops run` ignores them.

### `schedule`

Times are always UTC.

Each expression has five fields: minute (`0-59`), hour (`0-23`), day of month (`1-31`), month (`1-12`)
and day of week (`0-7`, where `0` and `7` are Sunday).

| Syntax | Meaning |
|---|---|
| `*` | every value |
| `5` | that value |
| `1-5` | a range |
| `1,15` | a list |
| `*/15`, `1-30/5` | every 15th value, every 5th of a range |
| `5/15` | every 15th value from 5 to the end of the field |
| `@hourly`, `@daily`, `@weekly` | `0 * * * *`, `0 0 * * *`, `0 0 * * 0` |

If both day of month and day of week are something other than `*`, a day matching **either** one counts.
Names (`MON`, `JAN`), a step of `0`, inverted ranges and dates that never occur (`0 0 30 2 *`) are errors.

### `alerts`

<!-- md:since 0.3.0 -->

Retrain when the input of [`mallops serve`](../reference/serve.md#input-drift) drifts:

```yaml
triggers:
  alerts: true
```

```bash
export MALLOPS_SECRET_API_TOKEN=change-me
mallops api -f mallops.yaml --triggers --token-secret API_TOKEN
# in another terminal, with the same variable
mallops serve -f mallops.yaml \
  --on-drift http://127.0.0.1:7700/v1/triggers/alert --on-drift-token-secret API_TOKEN
```

The same endpoint takes alerts from other tools. For [Alertmanager](https://prometheus.io/docs/alerting/latest/configuration/#webhook_config):

```yaml
receivers:
  - name: retrain
    webhook_configs:
      - url: http://127.0.0.1:7700/v1/triggers/alert
        send_resolved: false
        http_config:
          authorization:
            type: Bearer
            credentials_file: /etc/alertmanager/mallops-token
```

- Each repetition of an alert (`repeat_interval`) is a new signal. Signals are merged only while a run is active, so
  keep `repeat_interval` long.
- The API checks the `Host` header: with `--host 0.0.0.0` only IP addresses and `localhost` pass, not DNS names.
- To send the token to another machine, `mallops serve` needs an `https` URL (a reverse proxy in front of the API).

### `new_data`

<!-- md:since 0.3.0 -->

Re-run the pipeline when a source file or remote object changes:

```yaml
blocks:
  raw:
    use: std/ingest.csv
    with: { path: "s3://bucket/customers.csv", cache_by: etag }
triggers:
  new_data: true
```

```bash
mallops api -f mallops.yaml --triggers
```

| Source block (no inputs, cache enabled) | Watched? |
|---|---|
| Local `std/ingest.csv` / `std/ingest.parquet` | yes (file content) |
| Remote `std/ingest.csv` / `std/ingest.parquet` with `cache_by: etag` | yes (ETag / version + size) |
| `std/external` with `files` or `watch_files` | yes (listed files) |
| `cache: false`, `std/external` without `files` or `watch_files`, remote ingest with `cache_by: content` | no (warning logged once) |

- Sources are checked every 60 s. The state at API startup is the baseline (no initial run), and a change must match
  across two consecutive checks (~1 min extra delay) so half-written files do not trigger early.
- A missing file that appears starts a run. Editing a source block in `mallops.yaml` resets its baseline without
  running. A source read error logs a warning and keeps the last good state.
- Any run started by the scheduler (`schedule`, `alerts`, or `new_data`) refreshes the baseline first, so a scheduled
  run after a change does not start a second one.
- Limits: a failed run is not retried until data changes again; changes while the API is stopped are missed; manual
  runs (`mallops run` and `POST /v1/runs`) do not update the baseline; with `cache_by: etag`, a weak or missing ETag
  causes a full download on every 60 s check; server replicas returning different ETags cause repeated runs; editing a
  script in `files` or `watch_files` starts a run; files only (no directories); large local files are re-hashed every 60 s.

## A full example

[`examples/churn/mallops.yaml`](https://github.com/bighands2304/mallops/blob/dev/examples/churn/mallops.yaml):

```yaml
version: 1
name: churn-python
store: { path: .mallops/python }
blocks:
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  holdout: { use: std/ingest.csv, with: { path: data/holdout.csv } }
  validate:                                  # stop bad data early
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
  features:                                  # train/test split + fitted transforms
    use: std/preprocess.tabular
    in: { data: validate.data }
    with:
      target: churned
      steps:
        - select: { columns: [tenure_months, monthly_charges, support_calls, contract] }
        - split: { test: 0.25, seed: 42 }
        - scale: { method: standard }
        - encode: { method: one_hot }
  model:                                     # train.py, any Python code
    use: std/external
    in: { train: features.train }
    with:
      command: ["python3", "./train.py"]
      inputs: { train: features }
      outputs: { model: model }
      flavor: sklearn-pickle
      watch_files: [train.py]                # re-run when the script changes
  eval:                                      # skipped if f1 < 0.65
    use: std/evaluate.classification
    in: { model: model.model, test: features.test }
    with: { gate: { metric: f1, min: 0.65 } }
  package:                                   # model + transform + metrics
    use: std/package
    in: { model: model.model, preprocess: features.transform, metrics: eval.metrics }
  score:                                     # batch predictions on new rows
    use: std/predict.batch
    in: { package: package.package, data: holdout.dataset }
    with: { keep_columns: [customer_id] }
serve: { package: package.package }
```

If the quality gate fails, `package` and `score` are skipped and `mallops serve` keeps serving the previous package.

## Common errors

`mallops validate` reports every wiring and configuration error at once.

| Message contains | Cause | Fix |
|---|---|---|
| ``blocks.serve: unknown field `package` `` | `serve:` indented under `blocks:` | move it to the top level |
| `duplicate key` | two nodes or two inputs with the same name | rename one |
| `missing environment variable` | `${env:NAME}` not set | export it |
| `invalid node id` | node name with `.` or other symbols | use letters, digits, `_`, `-` |
| `required input is not connected` | an input port without a connection | wire it in `in:` or `build` |
| ``connections go in `build. `` | `in:` in a file with `build` or `inference` | move the connections to `build` |
| ``cannot be used with `build` or `inference` `` | `serve:` in a file with `build` or `inference` | remove `serve:` |
| `unsupported version` | `version` is not `1` | set `version: 1` |
| ``is not defined in `blocks` `` | a name in `build` or `inference` with no definition | add it to `blocks` |
| `kind mismatch` | wrong kind of data on an input (e.g. a dataset into `model`) | connect a matching output |
| `dependency cycle` | blocks depend on each other in a loop | remove the loop |
| `triggers.schedule[…]` | invalid cron expression | see [`schedule`](#schedule) |
| `404 triggers_off` on an alert | no `--triggers`, or no `triggers.alerts: true` | see [`alerts`](#alerts) |
| `unsupported store kind` / sink | unknown `store.kind` or lineage sink | see the lists above |
| `wasm:, grpc: and plugin/ blocks are not supported` | plugin block references | not available yet; use [`std/external`](../reference/external.md) |

## See also

- [CLI reference](../reference/cli.md)
- [Security](../security.md)
