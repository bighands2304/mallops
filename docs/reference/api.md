---
since: 0.3.0
---

# `mallops api`

The HTTP control API: read your pipeline, blocks, runs, models and deployments as JSON, so tools and scripts need no
CLI text parsing. It is a separate process from [`mallops serve`](serve.md), never on the same port. The CLI side of
the command is in [`mallops commands`](cli.md#mallops-api).

```bash
mallops api -f mallops.yaml
# listening on http://127.0.0.1:7700
# token: 3f9a0c4e8b1d27f65a0e9c3b7d4f1a28

curl -s http://127.0.0.1:7700/v1/runs -H 'Authorization: Bearer 3f9a0c4e8b1d27f65a0e9c3b7d4f1a28'
```

One process serves one pipeline file. Responses are the same documents as the matching `--json` CLI commands, where there is one.

## Options

| Flag | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | bind address |
| `--port` | `7700` | bind port (`0` = any free port) |
| `--token-secret NAME` | generated | read the token from `MALLOPS_SECRET_NAME`; otherwise a random token is generated and printed once at startup |
| `--allow-write` | off | enable the write endpoints (without it they answer `403 write_disabled`) |
| `--files` | off | enable the endpoints of the [project files](#project-files) (without it they answer `403 files_disabled`) <!-- md:since 0.3.0 --> |
| `--triggers` | off | start the runs of `triggers`: [`schedule`](#scheduled-runs), [`alerts`](#alerts), and [`new_data`](#new-data) <!-- md:since 0.3.0 --> |
| `--cors-origin ORIGIN` | none | allow this exact origin; repeatable, never `*` |
| `--static-dir DIR` | none | serve the files of `DIR` at `/` (with `index.html` fallback), so a browser client shares the API origin |

## Security

- **Token:** every request, reads included, needs `Authorization: Bearer <token>`; otherwise `401`. No cookies. Exceptions: `GET`/`HEAD` outside `/v1` with `--static-dir`, and CORS preflight `OPTIONS` from an allowed origin.
- **Writes** are off unless `--allow-write`. The pipeline file is trusted code, so a write is code execution.
- **Project files** are off unless `--files`. With it, whoever has the token reads every text file of the project that is
  not [excluded](#project-files): a secret in a file with an ordinary name (`credentials.json`) is readable. With `--files`
  and `--allow-write` together, the token gives code execution: it can change the scripts the pipeline runs.
- **Host check:** the `Host` header must be `localhost`, a loopback address or the bound host (against DNS
  rebinding); otherwise `400 host_not_allowed`.
- **CORS** is off unless `--cors-origin` is given. There is no TLS: put a reverse proxy in front of a non-loopback bind.
- Request bodies are limited to 1 MiB, except when [creating a project file](#changing-files). Secrets are never in a response: `${secret:…}` stays literal. The one secret the API
  reads besides its own token is the token of a deployment, to ask it for its [metrics](#deployment-metrics).

## Endpoints

All `GET` unless noted (writes below), JSON in and out, under `/v1`.

| Endpoint | Returns |
|---|---|
| `/v1/health` | liveness |
| `/v1/schema` | JSON Schema of `mallops.yaml`: the CLI refines the core schema with the store kinds and lineage sinks (and the `with` of each) it supports |
| `/v1/schema/api` | JSON Schemas of the API responses (see below) |
| `/v1/blocks` | registered blocks: id, version, ports, `config_schema` (as `blocks list --json`) |
| `/v1/pipeline` | the pipeline as written, plus the validated DAG |
| `POST /v1/pipeline/validate` | validates a submitted config, saves nothing; the answer has [`warnings`](#warnings) <!-- md:changed 0.3.0 --> |
| `/v1/triggers` | whether the scheduler is on, the triggers of the file and the next scheduled run ([Scheduled runs](#scheduled-runs)) <!-- md:since 0.3.0 --> |
| `POST /v1/triggers/alert` | asks for a run; needs `--triggers` and `triggers.alerts: true` ([Alerts](#alerts)) |
| `/v1/artifacts/{id}` | manifest and lineage parents (never the payload) |
| `/v1/runs` | runs, as `runs list --json` |
| `/v1/runs/compare?a=&b=` | comparison of two runs |
| `/v1/runs/{id}` | one run |
| `/v1/runs/{id}/events` | live progress of a run started by this API process ([Runs](#runs)) |
| `/v1/models` | registered models |
| `/v1/models/{name}` | one model with its versions |
| `/v1/deployments` | deployment records |
| `/v1/deployments/{name}/metrics` | requests, latency and input drift of one deployment ([Deployment metrics](#deployment-metrics)) |
| `/v1/secrets` | the secrets the pipeline refers to: name, `set`, where used (never a value) |
| `/v1/files?path=` | the entries of one folder of the project; needs `--files` ([Project files](#project-files)) <!-- md:since 0.3.0 --> |
| `/v1/files/content?path=` | one text file and its hash; needs `--files` <!-- md:since 0.3.0 --> |

`/v1/runs*` (except the events) needs a persistent store and a lineage sink of kind `json` or `sqlite`; models need a persistent store.

### `GET /v1/secrets`

Names and status only, sorted by name; `used_by` lists the config paths (array indexes as `.0`) that use the secret. A
reference is a `${secret:NAME}` in any string of `blocks.*.with` or `lineage.*.with`, or a secret name in a top-level
`with` field `auth_secret`, `auth_token_secret`, `api_key_secret`, `token_secret` or `secrets` (a list). `set` is `true`
when `MALLOPS_SECRET_<NAME>` exists and is not empty. The response never has a value, a length or a hash.

```json
[{ "name": "TOK", "set": true, "used_by": ["blocks.train.with.token", "lineage.1.with.api_key_secret"] }]
```

### Deployment metrics

<!-- md:since 0.3.0 -->

```bash
curl -s localhost:7700/v1/deployments/churn/metrics -H "$AUTH"
```

```json
{
  "name": "churn",
  "package": { "id": "<artifact-id>", "flavor": "smartcore-logistic" },
  "requests": [{ "route": "/predict", "status": "200", "count": 12 }],
  "duration_seconds": { "count": 12, "sum": 0.034, "buckets": [{ "le": 0.001, "count": 3 }, { "le": 10.0, "count": 12 }] },
  "in_flight": 0,
  "swaps": { "ok": 1, "error": 0 },
  "drift": {
    "watch": {
      "window": 100, "rows": 37,
      "columns": { "age": { "out": 0.02, "missing": 0.0, "consecutive": 0, "drifting": false } }
    }
  }
}
```

- The counters start when the server starts. `buckets` are cumulative (only two are shown); above the last one the value
  is `count`.
- `package` is `null` while the server loads it.
- `drift` is the `nodes` map of [`GET /monitor`](serve.md#input-drift) (`profile` for a `std/package` bundle with a
  profile, `{}` when the package has no monitors); `null` while the package is loading or with a server without
  `/monitor`.

The API asks the server at the recorded address, after checking that it is the recorded one. If the deployment has
`auth_token_secret`, set the same `MALLOPS_SECRET_<NAME>` in the environment of `mallops api`: it is sent to that server
only ([ADR-0021](../adr/0021-deployment-metrics-in-the-api.md)).

Only deployments made by the [deploy blocks](deploy.md) over HTTP: not servers started by hand, and not MQTT. A gRPC
deployment, or a server older than 0.3, answers `409 metrics_unavailable`.

### Project files

<!-- md:since 0.3.0 -->

```bash
mallops api -f mallops.yaml --files
curl -s 'localhost:7700/v1/files?path=scripts' -H "$AUTH"
# {"path":"scripts","entries":[{"name":"train.py","kind":"file","size":214}],"truncated":false}
curl -s 'localhost:7700/v1/files/content?path=scripts/train.py' -H "$AUTH"
# {"path":"scripts/train.py","content":"import sys\n…","hash":"<blake3>"}
```

Reading needs no `--allow-write`; [writing](#changing-files) does. The root is the folder of the pipeline file.

- `path` is relative to the root, with `/` separators, encoded like any query value (`+` is a space). Without it, or
  empty, the listing is of the root. It is given once. `..`, absolute paths and `\` are `400 invalid_path`.
- A listing has folders first, then files, by name; `size` is `null` for a folder. Above 10000 entries `truncated` is
  `true`.
- The content is UTF-8 text up to 1 MiB; `hash` is its BLAKE3, as in `/v1/pipeline`. A larger file is
  `413 file_too_large`, any other `415 not_text`; both are still listed.
- **Excluded**, never listed, read, written or deleted: names starting with `.` (`.git`, `.env`), `*.pem`, `*.key`, `*.p12`, `*.pfx`, the
  `local` store and the SQLite lineage file. Names are compared ignoring case.
- Symbolic links are not followed nor listed, in any part of the path; nor are sockets, pipes and devices.
- Excluded files and links answer `404 file_not_found`, like a missing file.
- When the store cannot be known (invalid pipeline file, unset `${env:…}` in its path) the endpoints answer
  `422 pipeline_invalid`; a missing pipeline file is `404 pipeline_not_found`.

#### Changing files

Needs `--files` and `--allow-write`.

```bash
# create (with its folders): 201
curl -s -X PUT 'localhost:7700/v1/files/content?path=scripts/clean.py' -H "$AUTH" -H 'If-None-Match: *' --data-binary @clean.py
# {"path":"scripts/clean.py","hash":"<blake3>"}

# create a binary or large file: the same request
curl -s -X PUT 'localhost:7700/v1/files/content?path=data/sales.parquet' -H "$AUTH" -H 'If-None-Match: *' -T sales.parquet

# replace: 200, only if the file still has that hash
curl -s -X PUT 'localhost:7700/v1/files/content?path=scripts/clean.py' -H "$AUTH" -H "If-Match: $H" --data-binary @clean.py

# delete: 204
curl -s -X DELETE 'localhost:7700/v1/files/content?path=scripts/clean.py' -H "$AUTH" -H "If-Match: $H"

# delete whatever the content (a binary file has no hash to send)
curl -s -X DELETE 'localhost:7700/v1/files/content?path=data/sales.parquet' -H "$AUTH" -H 'If-Match: *'
```

- `PUT` takes the content of the file as the body. Send exactly one of `If-Match: <hash>` and `If-None-Match: *`,
  otherwise `400 if_match_required`.
- **Creating** takes any bytes, with no size limit, and writes them to disk as they arrive.<!-- md:since 0.3.0 --> The
  content appears under its name when it is complete (for an instant before that the name holds an empty file). Other
  files can be written meanwhile. Creating over a file or folder is `409 file_exists`, also one made while uploading.
- A failed creation leaves no file and no folder: a body cut short (`400 upload_incomplete`), nothing received for
  60 s (`408 upload_timeout`), the API stopping (`503 shutting_down`), a full disk (`507 insufficient_storage`). Only
  a killed process or a power loss can leave a hidden `.mallops-*.tmp` file behind (or the empty file).
- **Replacing** takes UTF-8 text (`415 not_text`) of at most 1 MiB (`413 payload_too_large`). A missing file is
  `404 file_not_found`, a changed one `409 file_changed`. A replacement is atomic and on Unix keeps the permissions
  of the file. A change made by another program between the hash check and the write is not detected.
- `DELETE` of a file needs `If-Match`: the hash, or `*` for whatever content.<!-- md:since 0.3.0 --> A folder takes no
  `If-Match` (`409 not_a_file`) and must be empty (`409 directory_not_empty`): excluded files, links and uploads in
  progress count, though they are not listed. The root cannot be deleted.
- The pipeline file is changed only with [`PUT /v1/pipeline`](#write-endpoints), which validates it, and is never
  deleted: `409 use_pipeline_endpoint`.

### `GET /v1/schema/api`

```json
{
  "version": "v1",
  "endpoints": [{ "method": "GET", "path": "/v1/models", "response": { "$ref": "#/$defs/ModelsListReport" } }],
  "error": { "$ref": "#/$defs/ErrorBody" },
  "$defs": { "...": "..." }
}
```

`response` is a JSON Schema or a `$ref` into `$defs`.

## Write endpoints

Need `--allow-write`. Edit the pipeline safely: read the `hash`, send it back as `If-Match`.

```bash
H=$(curl -s localhost:7700/v1/pipeline -H "$AUTH" | jq -r .hash)
curl -s -X PUT localhost:7700/v1/pipeline -H "$AUTH" -H "If-Match: $H" --data-binary @mallops.yaml
curl -s -X POST localhost:7700/v1/models/churn/versions -H "$AUTH" -d '{"package":"<id>"}'
# {"name":"churn","version":3,"package":"<id>","run":"01J…"}
```

| Endpoint | Body | Answers |
|---|---|---|
| `PUT /v1/pipeline` | YAML or JSON config; header `If-Match: <hash>` | `200`, the new `GET /v1/pipeline` document |
| `POST /v1/models/{name}/versions` | `{"package"?, "run"?}`, as `models register` | `201 {name, version, package, run?}` |
| `POST /v1/models/{name}/versions/{n}/stage` | `{"stage"}`: `staging`, `production` or `archived` | `200`, as `GET /v1/models/{name}` |
| `POST /v1/deployments/{name}/stop` | none | `200 {name, note}` |
| `POST /v1/runs` | `{"jobs"?, "no_cache"?}`, as `mallops run` | `202 {id}` |
| `POST /v1/runs/{id}/cancel` | none | `202 {id}` |
| `PUT /v1/files/content?path=` | the content of the file; `If-Match` or `If-None-Match: *` | `200` or `201 {path, hash}`; needs `--files` ([Changing files](#changing-files)) |
| `DELETE /v1/files/content?path=` | none; `If-Match` (hash or `*`) for a file | `204`; needs `--files` |

`PUT /v1/pipeline` checks the body like `POST /v1/pipeline/validate` and replaces the file atomically; an invalid body leaves it byte-identical. Without `If-Match` it is
`400 if_match_required`; if the file changed since that hash, `409 pipeline_changed`. Edits made outside the API between
the check and the replacement are not detected.

Both answer `422 pipeline_invalid` if the text names a `${env:NAME}` that the file on disk does not name, in any
block <!-- md:changed 0.3.0 -->.

### Warnings

<!-- md:since 0.3.0 -->

The answer of `POST /v1/pipeline/validate` for a valid pipeline always has `"warnings": [{"path", "message"}]`, empty
if there are none. They are the [warnings of `mallops validate`](../guides/pipeline-yaml.md#warnings).

## Runs

Start a run, follow it, cancel it. Starting and cancelling need `--allow-write`.

```bash
ID=$(curl -s -X POST localhost:7700/v1/runs -H "$AUTH" -d '{"no_cache":true}' | jq -r .id)
curl -sN localhost:7700/v1/runs/$ID/events -H "$AUTH"
curl -s -X POST localhost:7700/v1/runs/$ID/cancel -H "$AUTH"
```

The run is a separate `mallops run` process on the same pipeline file. Only one can be active: another start answers
`409 run_active`. An invalid pipeline is not refused at the start: the run ends `failed` and its log says why.

`GET /v1/runs/{id}/events` is a stream of Server-Sent Events, always from the first one, that ends after `finished`:

```text
id: 0
event: status
data: {"status":"running"}

id: 1
event: node
data: {"node":"train","status":"running"}
```

| Event | Data |
|---|---|
| `status` | `{"status": "running"}`, the first event |
| `log` | `{"stream", "line"}`: a line the run printed on `stdout` or `stderr` |
| `node` | `{"node", "status"}`: `running`, `succeeded`, `failed`, `skipped` or `cancelled`; only with a `json` or `sqlite` lineage sink, up to half a second late |
| `finished` | `{"status", "exit_code"}`: `succeeded`, `failed` or `cancelled`; `exit_code` is `null` if the process was killed |

- Only the last 16 runs started by this API process have events; any other run is `404 run_not_found` here, and still
  listed by `/v1/runs`.
- Events are kept in memory. Beyond 1 MiB of log per run the oldest lines are dropped, which leaves a gap in the `id`s.
- **Cancel** is `Ctrl-C` on `mallops run`: it answers at once, and the run is over at the `finished` event. A run that
  does not stop within 10 seconds is killed. Once ended, cancelling answers `409 run_not_active`.
- Stopping the API cancels the active run and waits for it.

## Scheduled runs

<!-- md:since 0.3.0 -->

```yaml
# mallops.yaml
triggers:
  schedule: ["0 3 * * *"]   # cron, UTC
```

```bash
mallops api -f mallops.yaml --triggers
# trigger: run 01J… started
# trigger: run 01J… succeeded
```

- Nothing starts by itself without `--triggers` (a file with `triggers:` then only logs a warning). The flag does not
  need `--allow-write` and does not enable the write endpoints.
- A scheduled run is a run like any other: the one active run, in the same `/v1/runs` endpoints, cancellable with
  `--allow-write`. During it `POST /v1/runs` still answers `409 run_active`.
- Fires during a run, however many, start one run after it. If `mallops run` in a terminal holds the pipeline, the
  scheduled run waits for it.
- On a `local` store a second `mallops api --triggers` for the same pipeline fails at startup. Restart the API after
  changing `name` or `store`.
- Edits to `triggers:` apply within a minute, without a restart. While the file is invalid nothing fires. Fires missed
  while the API was not running are not recovered.

`GET /v1/triggers` tells whether the scheduler is on and what starts a run. <!-- md:since 0.3.0 -->

```bash
curl -s localhost:7700/v1/triggers -H "$AUTH"
# {"scheduler":true,"schedule":["0 3 * * *"],"alerts":false,"new_data":false,"next_fire":"2026-12-29T03:00:00.000Z"}
```

- `scheduler` is `true` with `--triggers`. The other triggers are read from the file at each request; without a
  `triggers:` section they are `[]`, `false` and `false`.
- `next_fire` is the earliest next fire of `schedule`, in UTC: `null` without `--triggers`, or without a schedule.
  If a run is active at that moment, the scheduled one starts after it.
- A missing file is `404 pipeline_not_found`, an invalid one `422 pipeline_invalid`. It needs no `--allow-write`.

## Alerts

<!-- md:since 0.3.0 -->

```yaml
# mallops.yaml
triggers:
  alerts: true
```

```bash
mallops api -f mallops.yaml --triggers
curl -s -X POST localhost:7700/v1/triggers/alert -H "$AUTH" -d '{"status":"firing"}'
# 202 {"signalled":true}
```

`POST /v1/triggers/alert` asks for a run. [`mallops serve --on-drift`](serve.md#input-drift) and alert managers call it
([setup](../guides/pipeline-yaml.md#alerts)).

| Answer | When |
|---|---|
| `202 {"signalled": true}` | a run starts, or one starts after the active one |
| `202 {"signalled": false}` | the body is JSON with `"status": "resolved"`: nothing starts |
| `404 triggers_off` | no `--triggers`, or the file has no `triggers.alerts: true` (read at each request) |
| `422 pipeline_invalid` | the pipeline file is invalid |

- It needs the token, not `--allow-write`. Apart from `status`, the body is ignored (at most 1 MiB).
- Alerts and scheduled fires are merged: any number of them during a run start one run after it.
- Alerts sent while the API is not running are lost.

## New data

<!-- md:since 0.3.0 -->

```yaml
# mallops.yaml
triggers:
  new_data: true
```

```bash
mallops api -f mallops.yaml --triggers
# trigger: run 01J… started
# trigger: run 01J… succeeded
```

Every 60 s `mallops api --triggers` checks observable source blocks and starts a run when one changes, through the
same run manager, pipeline lock and coalescing as `schedule` and `alerts`. Rules, watched block types and limits
(including that manual `mallops run` and `POST /v1/runs` do not update the baseline) are in
[`triggers.new_data`](../guides/pipeline-yaml.md#new_data).

## Errors

Every error has the same shape; `details` is a list (empty unless noted):

```json
{ "error": { "code": "run_not_found", "message": "run not found: 01J…", "details": [] } }
```

| Status | `code` |
|---|---|
| `400` | `host_not_allowed`, `invalid_artifact_id`, `missing_parameter`, `invalid_model_name`, `if_match_required`, `invalid_body`, `invalid_run_id`, `invalid_version`, `invalid_stage`, `invalid_deployment_name`, `invalid_path`, `upload_incomplete` |
| `401` | `unauthorized` |
| `403` | `write_disabled`, `files_disabled` |
| `404` | `not_found` (no such endpoint), `pipeline_not_found`, `artifact_not_found`, `run_not_found`, `model_not_found`, `package_not_found`, `version_not_found`, `deployment_not_found`, `triggers_off`, `file_not_found` |
| `405` | `method_not_allowed` |
| `408` | `upload_timeout` |
| `409` | `not_a_file`, `not_a_directory`, `file_exists`, `file_changed`, `directory_not_empty`, `use_pipeline_endpoint`, `run_active`, `run_not_active`, `pipeline_changed`, `version_exists` (another register took the number: retry), and for [deployment metrics](#deployment-metrics): `not_running` (stopped, or not confirmed to be the recorded server), `metrics_unavailable`, `secret_missing`, `token_rejected` (the server refused the token) |
| `413` | `payload_too_large`, `file_too_large` |
| `415` | `not_text` |
| `422` | `pipeline_invalid`, `store_not_persistent`, `lineage_not_configured`, `package_unresolved` |
| `500` | `internal` |
| `502` | `bad_server_response` (the deployed server gave no usable answer) |
| `503` | `shutting_down` (no new runs while the API stops; an upload in progress is dropped) |
| `507` | `insufficient_storage` |

`POST /v1/pipeline/validate` with an invalid pipeline answers `422 pipeline_invalid`, never `200` with
`valid: false`; `details` lists each problem with its `path` (for example `blocks.train.with.model`).

## Versioning

`/v1` changes only by addition: new endpoints and new optional fields, so clients must ignore unknown fields.
Removing or changing a field or a status code needs `/v2`, served next to `/v1` for at least one minor release.
