---
since: 0.2.0
---

# Lineage sinks

The `lineage:` section of [`mallops.yaml`](../guides/pipeline-yaml.md) picks where the runtime writes its lineage
events ([SPEC FR-LIN-1..4](../SPEC.md), [ARCHITECTURE §6.2](../ARCHITECTURE.md#62-lineage)). Blocks never touch
lineage: the runtime emits `run_started`, `block_started`, `artifact_produced`, `block_finished` and `run_finished`
to every configured sink.

| `sink` | Destination | Notes |
| --- | --- | --- |
| `json` (default) | `runs/<run-id>/lineage.json` in the store | One file per run, rewritten on every event. |
| `sqlite` <!-- md:since 0.2.0 --> | One SQLite database file | All runs in one queryable file. |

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

In `mallops-std` the sink is `mallops_std::lineage::SqliteSink`, behind the `lineage-sqlite` Cargo feature (not in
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
There is no read API in `mallops-std` yet.

## Concurrency

The file is opened in WAL mode with a 5 second `busy_timeout`, and every event is one `INSERT` in its own
transaction. Several `mallops run` processes (or several sinks on the same file) can write the same database at
once; opening a new database is serialized, so concurrent first opens are safe. Do not put the file on a network
filesystem (NFS, SMB): WAL does not work there. Next to the database SQLite keeps `-wal` and `-shm` files while it is open.

A database whose schema version is newer than the one this build supports is refused rather than modified.

## Errors

- **Opening** the sink is part of startup: if it fails, `mallops run` prints
  `lineage sink sqlite: <path>: <cause>`, exits `1` and runs no node. `mallops validate` checks the configuration
  only; it does not open or create the file.
- **Writing** an event is warn-only: a failing `record` logs a `tracing::warn!` and never fails the run
  (FR-LIN-3).
- Secrets are never written to the database, as for every sink (FR-LIN-4; checked by `lineage_anti_leak_*`).
