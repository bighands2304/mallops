# `mallops` CLI

```bash
mallops [-f mallops.yaml] [-v] <command>
```

| Command | What it does | Runs code |
|---|---|:---:|
| [`init`](#mallops-init) | creates a minimal `mallops.yaml` | |
| [`validate`](#mallops-validate) | checks a pipeline | |
| [`run`](#mallops-run) | runs a pipeline | ✓ |
| [`serve`](serve.md) | serves a packaged model over HTTP, gRPC, or MQTT | ✓ |
| [`sign`](#mallops-sign) <!-- md:since 0.3.0 --> | signs a package | |
| [`api`](#mallops-api) <!-- md:since 0.3.0 --> | HTTP control API for tools and dashboards | |
| [`models`](models.md) <!-- md:since 0.2.0 --> | model registry: register, list, show, promote | |
| [`runs`](#mallops-runs) <!-- md:since 0.2.0 --> | lists and compares past runs | |
| [`gc`](#mallops-gc) <!-- md:since 0.2.0 --> | deletes artifacts no longer needed | |
| [`deploy stop`](#mallops-deploy) <!-- md:since 0.2.0 --> | stops a deployment started by a deploy block | |
| [`deploy list`](#mallops-deploy-list) <!-- md:since 0.3.0 --> | lists the deployments of a pipeline | |
| [`graph`](#mallops-graph) | prints the pipeline as a Mermaid or Graphviz diagram, or as JSON | |
| [`blocks list`](#mallops-blocks-list) | lists the available blocks | |
| [`store verify`](#mallops-store-verify) | checks that a stored artifact is intact | |

Commands without ✓ never execute blocks or start other programs, so they are safe on untrusted pipelines
(see [Security](../security.md#what-is-trusted)).

**Common flags:** `-f, --file` pipeline file (default `mallops.yaml`); `-v, --verbose` debug logs; `-h, --help`; `-V, --version`.
Relative paths in the pipeline are resolved from the folder of the pipeline file, not from where you run the command.

**Exit codes:** `0` success (also when some nodes were skipped), `1` any error, `2` invalid command line,
`130` second `Ctrl-C` during `run`.

## `mallops init`

```bash
mallops init [DIR]      # creates DIR/mallops.yaml (default: current folder), never overwrites
```

The generated pipeline has two chained `core/noop` blocks and runs as is.

## `mallops validate`

```bash
mallops validate
# ok: churn-python (8 blocks)

mallops validate --json
# {"valid": true, "errors": [], "warnings": []}
```

| Option | Meaning |
|---|---|
| `--json` <!-- md:since 0.3.0 --> | print `{"valid", "errors": [{"path", "message"}], "warnings": [{"path", "message"}]}` <!-- md:changed 0.3.0 --> on stdout instead of text; any failure (also a parse error, with `path` empty) is an entry in `errors`; exit code `1` when `valid` is `false` |

Checks YAML syntax, block wiring (`in:`, or `build` and `inference`), every `with:`, `serve:`, `register:`, and the store and lineage settings.
After the YAML is parsed, **all** errors are reported at once. See [common errors](../guides/pipeline-yaml.md#common-errors).

<!-- md:since 0.3.0 --> [`mallops serve`](serve.md#options) does not validate a file with `build` or `inference`: run
`validate` for that.

<!-- md:since 0.3.0 --> [Warnings](../guides/pipeline-yaml.md#warnings) are lines `warning: <path>: <message>` on stderr and keep
exit code `0`. With `--json` they are in `warnings`, which is always present.

## `mallops run`

```bash
mallops run [--jobs N] [--no-cache] [--metrics-file PATH]
```

| Option | Default | Meaning |
|---|---|---|
| `--jobs N` | number of CPUs | blocks running at the same time |
| `--no-cache` | off | re-run every block, ignoring and not updating the cache |
| `--metrics-file PATH` | none | at the end of the run, success or not, write metrics in the Prometheus text format to `PATH` <!-- md:since 0.3.0 --> |

It prints one line per block and a summary:

```text
raw succeeded 47ms
...
score succeeded 17ms
run 01M8V9721GP8Z4RW0VAV8NRSY8: 8 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled
```

- **Metrics** <!-- md:since 0.3.0 -->: `--metrics-file` writes the file atomically (temporary file in the same
  directory, then rename), for the node_exporter textfile collector. Gauges: `mallops_run_duration_seconds`,
  `mallops_run_success`, `mallops_run_last_timestamp_seconds`, `mallops_run_nodes{status}` (cached nodes count as
  `cached`), `mallops_run_node_duration_seconds{node}` and `mallops_run_node_cached{node}`, all labelled with
  `pipeline`. Labels never carry `with:` values, data or errors.

  ```bash
  mallops run --metrics-file /var/lib/node_exporter/textfile/mallops.prom
  node_exporter --collector.textfile.directory=/var/lib/node_exporter/textfile
  ```

  - The file name must end in `.prom` (node_exporter ignores other files), and each pipeline needs its own file,
    because every run overwrites `PATH`.
  - The file is written when the run ends, whether it succeeds, fails or is cancelled by a first Ctrl-C
    (`mallops_run_success 0`, cancelled nodes counted). A second Ctrl-C quits at once with exit code 130 and
    writes nothing.
  - Errors before the run starts (invalid YAML, backend or store errors) leave the file untouched, so a stale
    `mallops_run_success 1` can stay exposed: alert on the age of `mallops_run_last_timestamp_seconds`.
  - `mallops_run_success` only says that no node failed or was cancelled. The file is written before
    `runs/latest.json` and `register:`, so if one of those fails the exit code is `1` while the metric stays `1`.
  - A failure to write the file is a warning on stderr and does not change the exit code.

- **One run per pipeline**: with a `local` store, a second `mallops run` of the same pipeline (same `name`) fails at
  once with exit code `1`. Different pipelines can run at the same time on one store. `memory` and `object` stores have
  no lock, and a file system without lock support only prints a warning.

  ```text
  error: another run of pipeline `churn` is active (lock ./.mallops/run-4f9c2a1b7d3e8a05.lock)
  ```

- **Last successful run.** A successful run is recorded in `runs/latest.json`, which `serve`, `sign` and `models register`
  read. A run with a failed block never is. For the rest:

    | Pipeline | Recorded when | Otherwise the CLI prints `latest.json not updated:` |
    |---|---|---|
    | with `inference` <!-- md:since 0.3.0 --> | the node `inference` made the package (other skipped blocks do not matter) | ``the node `inference` was skipped and made no package`` |
    | without | no block was skipped | `<N> skipped` |
- **Registration** <!-- md:since 0.2.0 -->: with [`register:`](../guides/pipeline-yaml.md#register), the same condition
  adds the package to the model registry (`churn: registered version 3`).
- **Run record** <!-- md:since 0.2.0 -->: every run saves its configuration in the store (`runs/<run-id>/config.json`),
  including the values of `${env:…}` variables, for [`mallops runs`](#mallops-runs). Secrets are never saved.
  With the sections it has `build` and `inference` too, and no values for blocks outside `build` <!-- md:changed 0.3.0 -->.
- **Stopping**: `Ctrl-C` (or `SIGTERM`/`SIGHUP` on Unix) cancels the run cleanly, also stopping external programs;
  a second `Ctrl-C` exits at once with code `130`.
- The current git commit, if any, is recorded in the lineage.

## `mallops sign`

<!-- md:since 0.3.0 -->

```bash
export MALLOPS_SECRET_SIGNING_KEY="$(cat signing.pem)"
mallops sign --key-secret SIGNING_KEY                           # last successful run
mallops sign model:churn@production --key-secret SIGNING_KEY
```

| Argument | Meaning |
|---|---|
| `PACKAGE` | what to sign, chosen as for [`mallops serve`](serve.md): nothing, `model:<name>@<version\|stage>` or an id |
| `--key-secret NAME` | the ed25519 private key (PEM, PKCS#8) is read from `MALLOPS_SECRET_NAME` |

A package of the [`inference` section](package.md#package-of-the-inference-section) cannot be signed yet
<!-- md:since 0.3.0 -->.

Checks that the package is intact, prints the reference, id, flavor and key id, and saves the signature in the store. How to
create keys and require signatures: [Signing](package.md#signing).

## `mallops runs`

<!-- md:since 0.2.0 -->

```bash
mallops runs list [--json]
mallops runs compare <A> <B> [--json]
```

Reads the run history from the `sqlite` or `json` [lineage sink](lineage.md#reading-runs-mallops-runs) of the pipeline
(needs one of them and a persistent store).

```text
$ mallops runs list
RUN                         STARTED                   STATUS     PIPELINE         METRICS
01M9QDC2K8V0Q3JXT1F6Y4ZB7N  2026-12-14T10:15:02.113Z  succeeded  churn-smartcore  eval.accuracy=0.91 eval.f1=0.88
01M9QDA6H7A2MW78K7D17GR03W  2026-12-14T10:12:29.475Z  succeeded  churn-smartcore  eval.accuracy=0.85 eval.f1=0.82
```

`compare` shows what changed from run A to run B: configuration, `${env:…}` values, produced artifacts and every metric
with its delta:

```text
$ mallops runs compare 01M9QDA6H7A2MW78K7D17GR03W 01M9QDC2K8V0Q3JXT1F6Y4ZB7N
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

Metrics are the numbers in the `metrics.json` of each run's metrics artifacts, named `<node>.<metric>`.
A value missing on one side shows `<absent>` (`null` in JSON). `--json` prints the same data for scripts.

## `mallops gc`

<!-- md:since 0.2.0 -->

```bash
mallops gc --keep-last 5                          # preview only (default)
mallops gc --keep-last 5 --older-than 7d --delete # really delete
```

| Option | Default | Meaning |
|---|---|---|
| `--keep-last N` | keep all | keep the N most recent runs |
| `--older-than DUR` | keep all | drop runs older than `DUR` (`30m`, `24h`, `7d`) |
| `--grace DUR` | `1h` | never delete anything written more recently than this |
| `--delete` | off | delete instead of only reporting |

With both `--keep-last` and `--older-than`, a run is dropped only if it matches both.
An artifact is kept when it is used by a kept run, by the last successful run, by any model registry version, or by a
running deployment. If something cannot be read, `--delete` stops without deleting anything.

The [signatures](package.md#signing) of deleted artifacts are removed with them.

Do not run `gc` while a pipeline is running on the same store. More: [Artifact stores](store.md#garbage-collection).

## `mallops deploy`

<!-- md:since 0.2.0 -->

```bash
mallops deploy stop <name>
```

Stops a deployment started by [`std/deploy.local` or `std/deploy.docker`](deploy.md) and removes its record.

## `mallops deploy list`

<!-- md:since 0.3.0 -->

```bash
mallops deploy list [--json]
```

```text
NAME   BLOCK             PACKAGE                                                           ENDPOINT               PID    STATUS
churn  std/deploy.local  abababababababababababababababababababababababababababababababab  http://127.0.0.1:8080  48213  running
```

Lists the deployments recorded next to the pipeline file (`.mallops-deploy/`). `STATUS` is `running` when the
recorded server still answers (local) or its container runs (docker), and `stale` otherwise: the record is left
over, so `deploy stop` removes it. `PID` shows the container name for docker. With no deployments it prints
`no deployments`. Like `deploy stop`, it reads only the folder of `--file`, not the YAML.

`--json` prints `{"deployments": [{name, block, package, endpoint, transport, pid?, container?, status}]}`, sorted by name.
`transport` <!-- md:since 0.3.0 --> is `http` or `grpc`.

## `mallops api`

<!-- md:since 0.3.0 -->

```bash
mallops api [--host 127.0.0.1] [--port 7700] [--token-secret NAME] [--allow-write] [--files] [--triggers] [--cors-origin ORIGIN]... [--static-dir DIR]
```

```text
listening on http://127.0.0.1:7700
token: 3f9a0c4e8b1d27f65a0e9c3b7d4f1a28
```

Starts the [HTTP control API](api.md) for the pipeline of `--file` (one pipeline per process) until `Ctrl-C` or `SIGTERM`, which
also cancel the run it started, if one is active.
`--port 0` lets the OS pick a free port; the first line shows the real address. Endpoints so far (all `GET` unless noted): `/v1/health`, `/v1/schema`, `/v1/schema/api`, `/v1/blocks`, `/v1/pipeline`, `POST /v1/pipeline/validate`, `/v1/artifacts/{id}`, `/v1/runs`, `/v1/runs/{id}`, `/v1/runs/compare?a=&b=`, `/v1/models`, `/v1/models/{name}`, `/v1/deployments`, `/v1/secrets`, [`/v1/files` and `/v1/files/content`](api.md#project-files) (with `--files`), [`POST /v1/triggers/alert`](api.md#alerts) and [`POST /v1/runs`, `/v1/runs/{id}/events` and `POST /v1/runs/{id}/cancel`](api.md#runs) to start, follow and cancel a run. The runs, models and deployments ones return the document of the matching `--json` command (`/v1/runs/{id}` is that run's row of `runs list --json`); an unknown run or model is a `404`, a memory store a `422 store_not_persistent`, and a store that does not exist yet an empty list.

- **Token:** every request, reads included, needs `Authorization: Bearer <token>`, otherwise `401`. With
  `--token-secret NAME` the token is read from `MALLOPS_SECRET_<NAME>` and never printed; without it a random token
  is generated at startup and printed only on the second line above.
- **Host check:** against DNS rebinding, the `Host` header (any port) must be `localhost`, a loopback address, the
  `--host` name or the bound address; with `--host 0.0.0.0` or `::`, any IP address. Otherwise, and always for
  `0.0.0.0` or `::`, the answer is `400` (`host_not_allowed`). Binding a non-loopback host prints a warning, and
  there is no TLS (put a reverse proxy in front).
- **Writes** are off unless `--allow-write`: write endpoints answer `403` (`write_disabled`).
- **CORS** is off unless `--cors-origin`, which allows one exact origin such as `http://localhost:5173`
  (repeatable; `*`, `null` and a trailing `/` are refused). Preflight requests from an allowed origin get `204`
  without the token.
- **`--files`** enables [`/v1/files` and `/v1/files/content`](api.md#project-files), which list and read the text files
  of the project; without it they answer `403` (`files_disabled`). With `--allow-write` they also create (any type and size),
  replace and delete files, so the token gives code execution. <!-- md:since 0.3.0 -->
- **`--triggers`** starts the runs of `triggers`: [`schedule`](api.md#scheduled-runs), [`alerts`](api.md#alerts)
  received on `POST /v1/triggers/alert`, and [`new_data`](api.md#new-data) <!-- md:since 0.3.0 -->.
- **`--static-dir DIR`** serves the files of `DIR` at `/` from the same origin, so a browser client needs no CORS.
  `GET`/`HEAD` outside `/v1` need no token (the client asks the user for it); a missing file or a directory gets
  `index.html`, and a path that leaves `DIR` (`..`, a symlink out) gets `404`. `/v1` keeps every rule above.
- Request bodies over 1 MiB get `413`, except when creating a project file. Errors are JSON: `{"error": {"code", "message", "details"}}`.

## `mallops graph`

```bash
mallops graph [--format mermaid|dot|json]
```

```text
flowchart TD
  n0["raw<br/>std/ingest.csv"]
  n1["validate<br/>std/validate.tabular"]
  n0 -->|data| n1
```

Each node shows its name and block. `serve:` is not drawn, because it is not a block.

| Format | Output |
|---|---|
| `mermaid` | Mermaid `flowchart TD` (default) |
| `dot` | Graphviz DOT |
| `json` <!-- md:since 0.3.0 --> | `{"name", "nodes": [{"id", "block", "inputs", "outputs"}], "edges": [{"from": {"node", "port"}, "to": {"node", "port"}}]}`, nodes in topological order, ports as `{"name", "kind", "required"}` |

## `mallops blocks list`

```bash
mallops blocks list [--json]
```

```text
ID                           VERSION  STAGE         INPUTS                                                                 OUTPUTS
core/noop                    1.0.0    custom        in?:blob                                                               out:blob
std/deploy.docker            0.2.0    deploy        package:package                                                        deployment:blob
std/deploy.local             0.2.0    deploy        package:package                                                        deployment:blob
std/evaluate.classification  0.2.0    evaluate      model:model,test:features                                              metrics:metrics,predictions:dataset
std/evaluate.clustering      0.2.0    evaluate      model:model,test:features                                              metrics:metrics,predictions:dataset
std/evaluate.regression      0.2.0    evaluate      model:model,test:features                                              metrics:metrics,predictions:dataset
std/explain.package          0.1.0    evaluate      package:package,data:dataset                                           explanation:metrics
std/explain.permutation      0.2.0    evaluate      model:model,test:features                                              explanation:metrics
std/external                 0.2.0    custom        -                                                                      -
std/ingest.csv               0.2.0    ingest        -                                                                      dataset:dataset
std/ingest.mqtt              0.1.0    ingest        -                                                                      dataset:dataset
std/ingest.parquet           0.2.0    ingest        -                                                                      dataset:dataset
std/join                     0.1.0    preprocess    left:dataset,right:dataset                                             data:dataset
std/monitor.drift            0.1.0    monitor       reference:dataset,current:dataset                                      drift:metrics
std/monitor.profile          0.2.0    monitor       data:dataset                                                           step:transform
std/package                  0.1.0    package       model:model,preprocess?:transform,metrics?:metrics,profile?:transform  package:package
std/predict.batch            0.1.0    deploy        package:package,data:dataset                                           predictions:dataset
std/predict.forecast         0.1.0    deploy        package:package,history:dataset                                        forecast:dataset
std/preprocess.tabular       0.2.0    preprocess    data:dataset                                                           train:features,test:features,transform:transform
std/sink.reply               0.1.0    serve         data:dataset                                                           -
std/source.grpc              0.1.0    serve         -                                                                      rows:dataset
std/source.http              0.1.0    serve         -                                                                      rows:dataset
std/storage.mqtt             0.1.0    data_storage  dataset?:dataset,features?:features,metrics?:metrics                   metrics:metrics
std/train.smartcore          0.2.0    train         train:features                                                         model:model
std/validate.tabular         0.3.0    preprocess    data:dataset                                                           data:dataset,report:metrics,step:transform
```

Ports are `name:kind`; `?` marks an optional input. `std/external` shows `-` because its ports come from its `with:`.

`--json` <!-- md:since 0.3.0 --> prints an array sorted by id instead: `{"id", "version", "stage", "inputs", "outputs", "config_schema"}` per block, ports as `{"name", "kind", "required"}`, `config_schema` is the JSON Schema (draft 2020-12, no `$ref`) of the block's `with:`: every `std/` block publishes one (the `mallops` binary always does); it is `null` for blocks that declare none, such as `core/noop` or plugins.

## `mallops store verify`

```bash
mallops store verify <ARTIFACT_ID>
# ok: 7ed1b5d700ffcc64649ee1e1fe38137ea31328b8a1ebf28b8230ae56df1b46eb
```

Recomputes the artifact's hash from its files and exits with `1` if anything was changed, added or removed.
