---
since: 0.2.0
---

# Lineage sinks

Lineage is the history of every run: which blocks ran, with which settings and inputs, and which artifacts they
produced. The `lineage:` section of [`mallops.yaml`](../guides/pipeline-yaml.md) says where it goes; several sinks can be active at once.

| `sink` | Writes to | Good for |
|---|---|---|
| `json` (default) | `runs/<run-id>/lineage.json` in the store | a simple local record |
| [`sqlite`](#sqlite) | one SQLite file for all runs | SQL queries, [`mallops runs`](#reading-runs-mallops-runs) |
| [`openlineage`](#openlineage) | an OpenLineage server, e.g. Marquez | data catalogs |
| [`mlflow`](#mlflow) | an MLflow tracking server | experiment tracking UI |

`lineage: off` turns it off; the cache keeps working, as it does not depend on lineage.

Each run records five kinds of events: `run_started`, `block_started`, `artifact_produced`, `block_finished`,
`run_finished`. Secrets are never written by any sink.

## `sqlite`

```yaml
lineage:
  - sink: sqlite
    with: { path: lineage.db }   # relative to mallops.yaml; default <store.path>/lineage.db
```

`path` is required with a `memory` or `object` store. Its folder must exist. Avoid network filesystems (NFS, SMB);
several `mallops run` at the same time on one file are fine.

Tables and views:

```sql
-- events(id, run, event, body): every event, body = its JSON
-- runs: one row per run (started_at, finished_at, status, pipeline_hash, git_commit)
-- artifacts: (run, node, artifact) for every produced artifact

SELECT run, started_at, status FROM runs ORDER BY started_at DESC LIMIT 10;
SELECT node, artifact FROM artifacts WHERE run = '<run-id>';
SELECT event, body FROM events WHERE run = '<run-id>' ORDER BY id;
```

A run still in progress or interrupted has no `finished_at` and no `status`.

## OpenLineage

```yaml
lineage:
  - sink: openlineage
    with:
      url: http://localhost:5000/api/v1/lineage   # full endpoint, nothing is appended
      namespace: mallops                          # default
      api_key_secret: MARQUEZ_API_KEY             # optional: Bearer token from MALLOPS_SECRET_MARQUEZ_API_KEY
      timeout_secs: 5                             # default
```

Every mallops event becomes one OpenLineage `RunEvent`. The pipeline is a job named `<pipeline>`, each block a child
job `<pipeline>.<node>`, and artifacts are datasets named by their id.

| mallops | OpenLineage |
|---|---|
| `run_started`, `block_started` | `START` |
| `artifact_produced` | `RUNNING` with `outputs` |
| `block_finished`, `run_finished` | `COMPLETE`, `FAIL` or `ABORT` |

## MLflow

```yaml
lineage:
  - sink: mlflow
    with:
      tracking_uri: http://localhost:5000
      experiment: churn              # default: pipeline name (on Databricks: a workspace path)
      token_secret: MLFLOW_TOKEN     # optional: Bearer token from MALLOPS_SECRET_MLFLOW_TOKEN
      timeout_secs: 5                # default
```

Each pipeline run becomes an MLflow run, with one **nested run per block**:

- **params**: the block's `with:`, flattened (`split.test`); the parent run gets `env.<NAME>` for each `${env:…}` value;
- **metrics**: the numbers in each `metrics.json` produced by the block, also copied on the parent as `<node>.<metric>`
  so runs can be compared in the experiment table;
- **tags**: block id and version, input and output artifact ids, git commit;
- **status**: `FINISHED`, `FAILED` or `KILLED`.

MLflow does not accept some characters in names: they become `_` (`contract=month` is logged as `contract_month`).

!!! warning "Credentials only in `${secret:…}`"
    `with:` values and `${env:…}` values are sent to MLflow as params. Put credentials only in `${secret:…}`.

## Delivery to remote servers

`openlineage` and `mlflow` never slow down or fail a run: events are sent in the background, without retries.
At the end of the run mallops waits for them at most twice `timeout_secs`, then prints a warning with the number of
events not delivered. Events can be lost if the server is down or the run is interrupted (an MLflow run can stay
`RUNNING`): keep a `json` or `sqlite` sink for a complete local record.

Tokens are sent only over `https`, or `http` to `localhost`. A wrong configuration stops `mallops run` before any
block runs; `mallops validate` checks it without contacting the server.

## Reading runs (`mallops runs`)

[`mallops runs list` and `compare`](cli.md#mallops-runs) read the `sqlite` sink if configured, otherwise the `json` one.
Metrics are the numbers in each run's `metrics.json` files.

`compare` also uses the configuration saved with every run, `runs/<run-id>/config.json`:

```json
{"v": 1, "pipeline": "churn", "blocks": { "...": "as written in mallops.yaml" }, "env": {"DATA_SPLIT": "0.3"}}
```

With the sections (`build` or `inference`) <!-- md:changed 0.3.0 --> the file also has `build` and `inference`, as written.

`env` holds the values of the `${env:…}` variables used in block `with:`. With the sections it has only the variables
used in the `with:` of the blocks in `build`. Variables of `store` and `lineage` are never in it. Secrets are never saved; variables named
`MALLOPS_SECRET_*` are left out with a warning.

## Rust API

The sinks are `JsonSink` (core), `SqliteSink`, `OpenLineageSink` and `MlflowSink` in `mallops-std`, behind the features
`lineage-sqlite`, `lineage-openlineage` and `lineage-mlflow` (all in the CLI). `read_events(path)` reads a SQLite lineage
file without modifying it. See [docs.rs](https://docs.rs/mallops-std).
