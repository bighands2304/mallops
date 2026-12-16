---
since: 0.2.0
---

# Lineage sinks

The `lineage:` section of [`mallops.yaml`](../guides/pipeline-yaml.md) picks where the runtime writes its lineage
events ([SPEC FR-LIN-1..5](../SPEC.md), [ARCHITECTURE §6.2](../ARCHITECTURE.md#62-lineage)). Blocks never touch
lineage: the runtime emits `run_started`, `block_started`, `artifact_produced`, `block_finished` and `run_finished`
to every configured sink.

| `sink` | Destination | Notes |
| --- | --- | --- |
| `json` (default) | `runs/<run-id>/lineage.json` in the store | One file per run, rewritten on every event. |
| `sqlite` <!-- md:since 0.2.0 --> | One SQLite database file | All runs in one queryable file. |
| [`openlineage`](#openlineage) <!-- md:since 0.2.0 --> | An OpenLineage HTTP endpoint (e.g. Marquez) | Best effort, one `POST` per event. |
| [`mlflow`](#mlflow) <!-- md:since 0.2.0 --> | An MLflow tracking server | Best effort; one run per pipeline run, nested run per node. |

`lineage: off` disables lineage entirely (caching still works: it relies on artifact hashes, not on lineage).
Several sinks can be active at once.

## `sqlite`

```yaml
lineage:
  - sink: json
  - sink: sqlite
    with:
      path: lineage.db
```

`with` is optional (`null`, `{}` or `{ path: … }`); unknown keys are rejected.

- **`path`**: file path, relative to the directory of `mallops.yaml`; it must be a non-empty string and may use
  `${env:NAME}`. `${secret:NAME}` is rejected. The parent directory must already exist (it is not created).
- **Default**: when `path` is omitted, `<store.path>/lineage.db` with `store.kind: local`. With `memory` or `object`
  stores there is no local directory, so `path` is mandatory (`mallops validate` reports the error).

## Features

In `mallops-std` the sink is `mallops_std::SqliteSink`, behind the `lineage-sqlite` Cargo feature (not in
`default`; it bundles SQLite through `rusqlite`, so no system library is needed). `mallops-cli` enables it, so release
binaries include it. `SqliteSink::open(path)` returns `Result<SqliteSink, mallops_core::Error>`.

## Schema v1

The schema version is stored in `PRAGMA user_version` (`1`). `events` is the source of truth; `runs` and
`artifacts` are views over it.

```sql
CREATE TABLE events(id INTEGER PRIMARY KEY, run TEXT NOT NULL, event TEXT NOT NULL, body TEXT NOT NULL);
CREATE INDEX events_run ON events(run, event);
CREATE VIEW runs AS SELECT run,
  max(CASE WHEN event='run_started'  THEN json_extract(body,'$.timestamp') END) AS started_at,
  max(CASE WHEN event='run_finished' THEN json_extract(body,'$.timestamp') END) AS finished_at,
  max(CASE WHEN event='run_finished' THEN json_extract(body,'$.status') END)    AS status,
  max(CASE WHEN event='run_started'  THEN json_extract(body,'$.pipeline_hash') END) AS pipeline_hash,
  max(CASE WHEN event='run_started'  THEN json_extract(body,'$.git_commit') END) AS git_commit
  FROM events GROUP BY run;
CREATE VIEW artifacts AS SELECT run, json_extract(body,'$.node') AS node,
  json_extract(body,'$.artifact') AS artifact FROM events WHERE event='artifact_produced';
```

- `event` is the `snake_case` tag (`run_started`, …); `body` is the JSON of the whole event, the same JSON that
  appears in `lineage.json`.
- Rows are in **arrival order** (`ORDER BY id`), not timestamp order: parallel nodes can interleave.
- A run still in progress (or one that crashed) has `NULL` `finished_at` and `status`.

```sql
-- latest runs and their outcome
SELECT run, started_at, status FROM runs ORDER BY started_at DESC LIMIT 10;

-- failed runs
SELECT run, finished_at FROM runs WHERE status != 'succeeded';

-- artifacts produced by one run
SELECT node, artifact FROM artifacts WHERE run = '<run-id>';

-- full event stream of one run, in order
SELECT event, body FROM events WHERE run = '<run-id>' ORDER BY id;
```

The JSON functions (`json_extract`, …) are available in the bundled SQLite; the `sqlite3` shell works too.
For read-only programmatic access, `mallops-std` (feature `lineage-sqlite`) exposes
`read_events(path: &Path) -> Result<Vec<String>, mallops_core::Error>`, which opens the database in read-only mode
(`SELECT body FROM events ORDER BY id`), never creates a missing file (`Error::Config("lineage db not found: …")`),
and rejects any `PRAGMA user_version` other than `1`.

## Concurrency

The file is opened in WAL mode with a 5 second `busy_timeout`, and every event is one `INSERT` in its own
transaction. Several `mallops run` processes (or several sinks on the same file) can write the same database at
once; opening a new database is serialized, so concurrent first opens are safe. Do not put the file on a network
filesystem (NFS, SMB): WAL does not work there. Next to the database SQLite keeps `-wal` and `-shm` files while it is open.

A database whose schema version is not the one this build supports (v1) is refused rather than modified.

## Errors

- **Opening** the sink is part of startup: if it fails, `mallops run` prints
  `lineage sink sqlite: <path>: <cause>`, exits `1` and runs no node. `mallops validate` checks the configuration
  only; it does not open or create the file.
- **Writing** an event is warn-only: a failing `record` logs a `tracing::warn!` and never fails the run
  (FR-LIN-3).
- Secrets are never written to the database, as for every sink (FR-LIN-4; checked by `lineage_anti_leak_*`).

## OpenLineage
<!-- md:since 0.2.0 -->

The `openlineage` sink sends every lineage event to an [OpenLineage](https://openlineage.io) HTTP backend such as
Marquez, as one `RunEvent` (spec 2-0-2) per `POST`.

```yaml
lineage:
  - sink: json
  - sink: openlineage
    with:
      url: http://localhost:5000/api/v1/lineage   # Marquez
      namespace: mallops
      api_key_secret: MARQUEZ_API_KEY             # optional
      timeout_secs: 5
```

`with` is mandatory (`url` is required); unknown keys are rejected.

| Key | Default | Description |
| --- | --- | --- |
| `url` | — (required) | The **complete** endpoint, e.g. `http://host:5000/api/v1/lineage`; mallops appends nothing. `http` or `https`; no userinfo, query or fragment. May use `${env:NAME}`; `${secret:…}` is rejected. Error messages never print the URL. |
| `namespace` | `mallops` | Job and dataset namespace; non-empty. `${secret:…}` is rejected. |
| `api_key_secret` | none | Name of a secret (resolved like every `${secret:…}`, through the environment) holding the **bare** key: the sink sends `Authorization: Bearer <key>` (marked sensitive). Allowed only with `https` or with `http` on a loopback host (`127.0.0.1`, `::1`, `localhost`). |
| `timeout_secs` | `5` | Timeout of each request; must be greater than 0. |

### Mapping

The mapping is 1:1 and stateless: each mallops event becomes one OpenLineage event. The `producer` is
`https://github.com/bighands2304/mallops`.

| mallops event | OpenLineage `eventType` | Job `name` | Content |
| --- | --- | --- | --- |
| `run_started` | `START` | `<pipeline>` | Run facet `mallops` (pipeline: `run`, `pipeline_hash`, `git_commit`). |
| `block_started` | `START` | `<pipeline>.<node>` | Facets `parent` (the pipeline run, `ParentRunFacet` 1-0-1) and `mallops` (`block`, `block_version`, `config_hash`, `seed`); `inputs`. |
| `artifact_produced` | `RUNNING` | `<pipeline>.<node>` | Facet `parent`; `outputs`. |
| `block_finished` | `COMPLETE` (`succeeded`), `FAIL` (`failed`), `ABORT` (`cancelled`, `skipped` or unknown status) | `<pipeline>.<node>` | Facets `parent` and `mallops` (only `cached`). |
| `run_finished` | `COMPLETE`, `FAIL` or `ABORT`, same rule | `<pipeline>` | No facets. |

- **`runId`**: a UUID derived with BLAKE3 from the mallops run id (and the node id for a block), so it is stable and
  the same for every event of the same run or block.
- **Datasets** (`inputs`, `outputs`): `namespace` is the sink's `namespace`, `name` is the hex `ArtifactId`; no facets.
- **Run facet `mallops`**: `run_started` carries the run ULID, `pipeline_hash` and `git_commit`; `block_started`
  carries `block`, `block_version`, `config_hash` and `seed`; `block_finished` carries `cached`. Null values are
  omitted and host information is not sent.

### Delivery: best effort

- `record` never waits for the network: the event is serialized and queued (bounded queue of 1024) to a worker
  that sends one `POST` per event, with no retry. A failed `POST` or an event dropped on a full queue is never an error
  of `record`: the first one is logged as a `tracing::warn!`, all are counted in the final warning (only the HTTP
  status or error kind, never a body).
- On `run_finished` the sink waits for the queue to drain, for at most twice `timeout_secs`; if it expires, a warning
  says how many events may be undelivered (preceded by the failed and dropped count, if any). The run is never failed.
- Events can therefore be lost: on Ctrl-C, when the endpoint is down or slow, or when `Runtime::run` returns `Err`
  before `run_finished`. Use the `json` or `sqlite` sink for a complete local record.
- The worker is a task spawned lazily, at the first event, on the tokio runtime of the caller; do not reuse a sink on a
  second runtime (its events would fail with a "worker stopped" warning).

### Features and errors

In `mallops-std` the sink is `mallops_std::OpenLineageSink`, behind the `lineage-openlineage` Cargo feature (not in
`default`; no new dependency: it reuses `reqwest` with `rustls`). `mallops-cli` enables it, so release binaries
include it.

- A configuration or construction error is a startup error: `mallops run` prints
  `lineage sink openlineage: <cause>`, exits `1` and runs no node. `mallops validate` checks the configuration
  (keys, `url`, `timeout_secs`, token over plain non-loopback `http`) without contacting the endpoint or resolving
  the secret.
- Secrets never appear in request bodies, errors, `Debug` output or logs (FR-LIN-4; checked by `lineage_anti_leak_*`).

## MLflow
<!-- md:since 0.2.0 -->

The `mlflow` sink records every pipeline run in an [MLflow](https://mlflow.org) tracking server (REST API 2.0): a
parent run for the pipeline and one nested run per node, with the node's `with:` as params and the numeric metrics
it produced as metrics.

```yaml
lineage:
  - sink: json
  - sink: mlflow
    with:
      tracking_uri: http://localhost:5000
      experiment: churn              # optional, default: pipeline name
      token_secret: MLFLOW_TOKEN     # optional
      timeout_secs: 5
```

`with` is mandatory (`tracking_uri` is required); unknown keys are rejected.

| Key | Default | Description |
| --- | --- | --- |
| `tracking_uri` | — (required) | Base URL of the tracking server, also with a path prefix (e.g. `https://host/mlflow`); mallops appends `api/2.0/mlflow/...`. `http` or `https`; no userinfo, query or fragment. May use `${env:NAME}`; `${secret:…}` is rejected. Redirects are not followed. |
| `experiment` | pipeline name | Experiment name, created on first use. `${secret:…}` is rejected. On Databricks it must be an absolute workspace path (e.g. `/Users/me@example.com/churn`). |
| `token_secret` | none | Name of a secret (resolved like every `${secret:…}`, through the environment) holding the **bare** token: the sink sends `Authorization: Bearer <token>` (marked sensitive). Allowed only with `https` or with `http` on a loopback host. Only Bearer is supported: there is no Basic auth. |
| `timeout_secs` | `5` | Timeout of each request; must be greater than 0. |

!!! warning "Credentials only in `${secret:…}`"

    The `with:` of every node is sent to MLflow as **params** on the nested run, **as written in `mallops.yaml`**
    (`${env:NAME}` and `${secret:NAME}` stay literal), and the resolved `${env:NAME}` values referenced in block
    `with:` strings are sent as `env.<NAME>` **params on the parent run**. Never put credentials or tokens in
    `${env:…}` or as plain values in `with:` — always use `${secret:…}` (names starting with `MALLOPS_SECRET_` are
    also excluded from `env` with a warning).

### Mapping

| mallops event | MLflow call | Content |
| --- | --- | --- |
| `run_started` | `runs/create` (parent) + `runs/log-batch` | `run_name` = pipeline; tags `mallops.run`, `mallops.pipeline_hash`, `mlflow.source.git.commit`; params `env.<NAME>` for each `${env:NAME}` recorded from block `with:` strings (configured via `MlflowSink::with_run_params`, in batches of 100). |
| `block_started` | `runs/create` (nested) + `runs/log-batch` | `run_name` = node; tags `mlflow.parentRunId`, `mallops.block`, `mallops.block_version`, `mallops.config_hash`, `mallops.seed`, `mallops.inputs` (artifact ids, comma separated); params = the node's `with:` as written in the YAML (`${env:…}` / `${secret:…}` literal); `mallops.config_hash` is the hash of the interpolated `with:`, so it changes when an `${env:…}` value does. |
| `artifact_produced` | — (buffered) | Only artifacts of `kind: metrics` are read: the top-level finite numbers of their `metrics.json` become metrics. |
| `block_finished` | `runs/log-batch` + `runs/update` | Tag `mallops.outputs` (artifact ids, comma separated, truncated to 5000 characters) and the buffered metrics, in separate `log-batch` requests; status `FINISHED` (`succeeded` or `skipped`), `FAILED` (`failed`) or `KILLED` (`cancelled`), plus `end_time`. Nodes that never started are ignored. |
| `run_finished` | `runs/log-batch` + `runs/update` (parent) | Every node metric is also copied on the parent as `<node>.<metric>` (to compare runs in the experiment table); parent status as above. |

The experiment is resolved once per sink (`experiments/get-by-name`, then `create` if it does not exist). Timestamps
are sent in milliseconds since the epoch.

- **Params**: nested node runs receive the node's `with:` flattened with dotted keys (`a.b`), and the parent run receives any run-level params configured via `MlflowSink::with_run_params` (in `mallops run`, `env.<NAME>` for recorded `${env:NAME}` values from block `with:` strings). Both follow the same rules: string values are sent as they are (no quotes), anything else as JSON, truncated to 500
  characters; see *Keys* below for how names are mapped and dropped; params are sent in batches of 100, metrics in
  batches of 1000.
- **Keys**: param and metric names (including the parent's `<node>.<metric>`) are sent to MLflow with every
  character outside `A-Za-z0-9_-. /` replaced by `_` (one `_` per character, also non-ASCII), so the one-hot column
  `contract=month` is logged as `contract_month`. Names that collide after the mapping keep the first one, and names
  that are still invalid (longer than 250 characters, empty `/` segments, `.` or `..` segments) are dropped; dropped
  names are counted apart from failed deliveries (at the end of the run, one warning for the names still invalid and one for the duplicates, which also covers a repeated metric name). The store, the lineage events and
  the other sinks keep the original names.
- **Limits**: `mallops.inputs` and `mallops.outputs` are truncated to 5000 characters; a `metrics.json` larger than 1 MiB is ignored (the whole artifact is still fetched from the store first); non-numeric
  or non-finite values are skipped.

### Delivery: best effort

- `record` never waits for the network: requests are queued (bounded queue of 1024) to a sequential worker, with
  no retry. A failed request or an event dropped on a full queue is never an error of `record`: the first one is
  logged as a `tracing::warn!`, all are counted in the final warning (never a body, URL or token). An event of a run whose MLflow run could not be created is skipped and counted.
- On `run_finished` the sink waits for the queue to drain, for at most twice `timeout_secs`. If it expires, the parent
  run **stays `RUNNING`** in MLflow and some events are lost; the mallops run is never failed.
- Events can also be lost on Ctrl-C or when the server is down or slow. Use the `json` or `sqlite` sink for a
  complete local record. As for OpenLineage, do not reuse a sink on a second tokio runtime.

### Features and errors

In `mallops-std` the sink is `mallops_std::MlflowSink` (`MlflowSink::new(…)`, plus `MlflowSink::with_run_params(…)` for parent run params), behind the `lineage-mlflow` Cargo
feature (not in `default`; no new dependency: it reuses `reqwest` with `rustls`). `mallops-cli` enables it.

- A configuration or construction error is a startup error: `mallops run` prints `lineage sink mlflow: <cause>`,
  exits `1` and runs no node. `mallops validate` checks the configuration (keys, `tracking_uri`, `timeout_secs`, token
  over plain non-loopback `http`) without contacting the server or resolving the secret.
- Secrets never appear in request bodies, errors, `Debug` output or logs (FR-LIN-4).

## Reading runs (`mallops runs`)
<!-- md:since 0.2.0 -->

[`mallops runs list` and `mallops runs compare`](cli.md#mallops-runs) read recorded runs from the local lineage
sources configured in `mallops.yaml` (without resolving secrets) and require a persistent artifact store
(`store.kind: memory` is rejected).

### Source selection (`sqlite` vs `json`)

1. **`sqlite` configured:** reads all event bodies from the SQLite database via read-only `read_events` (relative
   `path` resolves against the directory of `mallops.yaml`). If the database file does not exist or its
   `PRAGMA user_version` is not `1`, the command fails without creating or modifying any file.
2. **Otherwise, `json` configured:** calls `list_meta("runs")` on the store and reads only `runs/<id>/lineage.json`
   entries (ignoring `runs/latest.json` and `runs/<id>/config.json`).
3. **Neither configured** (for example `lineage: off`, or only `openlineage`/`mlflow`): exits `1` with
   ``mallops runs needs a `json` or `sqlite` lineage sink``.

Both sources produce the same JSON event stream; `list` and `compare` parse them with one code path. A run missing a
`run_started` event (such as a truncated file) is skipped with a `warning:` on stderr. Numeric metrics are read from
top-level finite numbers in `metrics.json` of each `kind: metrics` artifact produced by the run, named
`<node>.<metric>`.

### Recorded config (`runs/<run-id>/config.json`)

Right after `Runtime::run` returns (before summary printing or non-zero exit), `mallops run` writes
`runs/<run-id>/config.json` through `put_meta` (on `LocalStore`: `meta/runs/<run-id>/config.json`) for every run
status — succeeded, failed, cancelled, or skipped. Only a runtime error from `Runtime::run` itself (which yields no
run ID) produces no file. Write failures log `warning:` on stderr and never fail the run.

The file has the form:

```json
{"v": 1, "pipeline": "<name>", "blocks": { ... }, "env": { ... }}
```

`blocks` is the pipeline's `blocks:` map (`use`, `in`, `with`, `cache`, `seed`) serialized **as written in
`mallops.yaml`** (`${env:…}` and `${secret:…}` stay literal).

- **`env` records `${env:NAME}` values used in block `with:` strings.** It is a sorted map of `(NAME, value)` for every
  `${env:NAME}` referenced in string values (recursively in objects and arrays, never object keys) of
  `blocks.<node>.with`, captured from the same environment lookup used during YAML load. Variables used only in
  `store.path` or `lineage[*].with`, or exported in the environment without being referenced in `with:`, are omitted.
  `env` is always present on new runs (even `{}`); its absence identifies an older `config.json`.
- **Secrets are never recorded.** `${secret:…}` is never an env reference and never enters `config.json`, `mallops runs`,
  or MLflow. Names prefixed with `MALLOPS_SECRET_` are also excluded from `env` with a `warning:` on stderr suggesting
  `${secret:…}`. Never put secrets in `${env:…}`.
- **Comparing runs (`mallops runs compare`):** when both runs have `env` in `config.json`, `compare` shows differing
  variables under `env:` (`<NAME>: <a> -> <b>`, unquoted, `<absent>` if missing on one side; `"env"` in `--json`) and
  leaves `env_changed` empty (an unexplained `config_hash` difference, such as a `block_version` change, is not flagged
  in `env_changed`). Only when both runs have a `config.json` and at least one is older and lacks `env` does
  `compare` leave `env:` empty (`"env": []`) and fall back to comparing each node's `block_started.config_hash`
  (`<node>: config differs (values from ${env:…} are not recorded)`, listed in `env_changed` under `--json`).
- **Missing `config.json`:** if a run has no `config.json` (for example an older run or a warned write failure),
  `list` prints `-` for `PIPELINE` (`"pipeline": null` and `"env": null` in `--json`) and `compare` leaves the `config`,
  `env` and `env_changed` diffs empty with `note: run <id> has no config.json` on stderr.
