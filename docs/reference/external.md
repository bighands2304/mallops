# `std/external`

<!-- md:feature external -->

Runs any program (Python, R, Julia, a container…) as a pipeline block: custom preprocessing, training, metrics,
reports. Step-by-step guide: [Write an external block](../guides/write-external-block.md); for Python, the
[Python SDK](../guides/python-sdk.md).

```yaml
blocks:
  prep:
    use: std/external
    with:
      command: ["python3", "./prep.py"]
      files: [prep.py]
      inputs: { data: dataset }
      outputs: { train: features, test: features }
      target: wear
      params: { test_fraction: 0.25 }
```

Runnable examples: [`examples/own-code/`](https://github.com/bighands2304/mallops/tree/dev/examples/own-code)
(two-phase `build` + `inference`),
[`examples/onnx/`](https://github.com/bighands2304/mallops/tree/dev/examples/onnx) (ONNX),
[`examples/churn/`](https://github.com/bighands2304/mallops/tree/dev/examples/churn) (pickle),
[`examples/python-sdk/`](https://github.com/bighands2304/mallops/tree/dev/examples/python-sdk).

## `with:`

| Field | Default | Description |
|---|---|---|
| `command` | required | program and arguments, run directly (no shell) |
| `files` <!-- md:since 0.3.0 --> | `[]` | files next to `mallops.yaml` packaged with the step; required in `inference`, cannot be combined with `watch_files` |
| `inputs` | required | input ports, `port: kind` (`{}` for none) |
| `outputs` | required | output ports, `port: kind` or `port: { kind, format }` <!-- md:changed 0.3.0 --> (`{}` allowed only with `files`) |
| `flavor` | none | flavor of `model` ports; only if a port has kind `model` |
| `columns` <!-- md:since 0.3.0 --> | inferred | columns the script needs in `inference`: a list, or `{ <input>: [names] }` with several connected inputs |
| `target` <!-- md:since 0.3.0 --> | none | column present only in `build`: not required in `inference` and stripped from requests |
| `params` | `{}` | free-form settings, passed in `config.json` |
| `env` | `[]` | names of environment variables to pass from your shell |
| `secrets` | `[]` | names of secrets to pass as environment variables |
| `timeout_secs` | none | kill the program in `build` after this many seconds |
| `request_timeout_secs` <!-- md:since 0.3.0 --> | `30` | timeout in seconds for startup and each request in `inference` |
| `log_cap_bytes` | 1 MiB | output kept per stream (stdout, stderr) |
| `watch_files` | `[]` | files that make a block without `files` cacheable, see [Cache](#cache) |

- Port names: lowercase letters, digits and `_`, starting with a letter. All ports are required.
- <!-- md:changed 0.3.0 --> `dataset` and `features` outputs default to `format: parquet`, and mallops checks that each
  such output contains a readable `data.parquet` (also when `files` is empty). To migrate a 0.2 block that writes
  another format (for example CSV), declare it explicitly (`outputs: { data: { kind: dataset, format: csv } }`) or write
  `data.parquet`.
- <!-- md:since 0.3.0 --> With `files`, every path must be a regular file relative to `mallops.yaml` (no `..`, no
  symlinks). A directory is an error: list its files one by one. `./a.py` and `a.py` are equivalent. Every `command`
  argument starting with `./` must be listed in `files`, and `../` is refused. Without a `model` output, mallops
  automatically adds a `step` output (`kind: transform`, `format: dir`, `flavor: mallops-rows`) carrying `files/` and
  `state/`. `outputs.json` must not declare `step`.
- Without `files`, `command` arguments starting with `./` or `../` are relative to `mallops.yaml`; bare names (`python3`)
  are looked up in `PATH`.
- `${secret:…}` is not allowed in `with:`: list the name in `secrets:` instead.
- For an inference-only node, `${env:…}` is allowed only in `command` (never `${env:MALLOPS_SECRET_*}`), `files` is
  required, and `outputs` must be `{}`.
- `mallops validate` never runs the program.

Kinds: `dataset`, `features`, `transform`, `model`, `metrics`, `package`, `blob`.

## Contract v1

The program runs inside a fresh working directory (private to your user, deleted afterwards):

```text
inputs.json        written by mallops (build phase)
config.json        written by mallops
inputs/<port>/     read-only copies of the input artifacts (build phase)
files/             copy of with.files (when files is set)
state/             written in build, read-only in inference (when files is set)
outputs.json       written by the program (build phase)
```

All paths are relative to that directory and use `/`. Every file has `"protocol_version": 1`; reject any other value.
In `build`, the program must exit with `0`; otherwise the block fails and the error shows the end of its stderr.

Empty folders in `state/` are not kept in the package: in `inference` the script must not expect them.

With `files`, the working directory is the directory **above** `files/`, not the project directory or `files/` itself.
Because of that, `python3 -m mymod` (looking up a module in the cwd) and `./.venv/bin/python` (outside `files`) do not
work: use an interpreter from `PATH` (`python3`) or an absolute path.

### `inputs.json`

```json
{
  "protocol_version": 1,
  "inputs": {
    "train": {
      "id": "<artifact id>",
      "path": "inputs/train",
      "manifest": { "schema_version": 1, "kind": "features", "format": "parquet", "metadata": {}, "parents": [] }
    }
  }
}
```

### `config.json`

<!-- md:changed 0.3.0 -->

```json
{
  "protocol_version": 1,
  "phase": "build",
  "flavor": "sklearn-pickle",
  "params": { "n_estimators": 200 },
  "run_id": "<run id>"
}
```

- `phase` is `"build"` or `"inference"`.
- `flavor` is `null` when not set; `run_id` is `null` in `inference`.
- In `inference`, `config.json` also carries `input_columns` (the Parquet schemas seen in `build` by port name).
- Secrets are never written here.

### `outputs.json`

```json
{
  "protocol_version": 1,
  "status": "produced",
  "outputs": {
    "model": {
      "path": "out/model.onnx",
      "kind": "model",
      "format": "onnx",
      "flavor": "onnx",
      "io_schema": { "input": [{ "name": "sqft", "type": "float64" }], "output": [{ "name": "price", "type": "float64" }] },
      "metadata": { "n_estimators": 200 }
    }
  }
}
```

- Each output needs `path`, `kind`, `format`; `flavor`, `io_schema`, `metadata` are optional. A `model` output without
  `flavor` gets `with.flavor`.
- `path` is a file or a folder inside the working directory: no `..`, no absolute paths, no symlinks. With `files` it
  cannot be in `state/`, which goes into the package.
- `"status": "skipped"` (with an optional `"skip_reason"`) produces nothing: the blocks that need these outputs are skipped too.
- For a pickle model: `"path": "out/model.pkl"`, `"format": "pickle"`, `"flavor": "sklearn-pickle"`.

### `inference` protocol

<!-- md:since 0.3.0 -->

In `inference`, the process stays alive and exchanges one UTF-8 JSON object per line over stdin and stdout (logs go to
stderr). First it writes a ready line:

```json
{"v":1,"type":"ready"}
```

Then mallops sends one `predict_batch` request at a time, and the process answers with one of four forms:

```json
{"id":1,"type":"predict_batch","inputs":[{"machine":"m1","kind":"pump","hour":2,"temp":66.5}]}
{"id":1,"ok":true,"outputs":[{"kind_code":1,"temp":66.5,"temp_mean_3":65.8}]}
{"id":1,"ok":true,"outputs":[null]}
{"id":1,"ok":false,"reject":{"index":0,"message":"missing temp"}}
{"id":1,"ok":false,"error":"ZeroDivisionError"}
```

- With one connected input, each element of `inputs` is the row object itself; with several, `{"<port>": row}`. If a
  shared block has inputs connected only in `build`, `mallops validate` emits a warning (`inference.<id>.<port>`), and
  if only one input remains connected in `inference` the script receives the row object directly.
- `outputs` has one entry per input row, in the same order: either the new row object or `null` (not ready). Downstream
  nodes skip `null` rows, `std/sink.reply` returns `null` in that position with status `200`, and
  `mallops_serve_not_ready_total{node}` counts them on accepted requests.
- `reject` refuses the whole request as bad input (HTTP 400, with `node` and `index`) and is not logged; `error`
  reports a failure of the script (HTTP 500, `{"error": "<node>: <text>", "node": "<node>"}`) and is not logged. Never
  put raw input values in `reject.message` or `error`.
- **Missing columns and `target`:** if a request is missing a required column (`with.columns`, or the columns seen in
  `build` without `target`), mallops returns `400` before calling the script. `target` is stripped if present.
- **Process lifecycle in `mallops serve`:** one process stays alive per node, handling one request at a time, in a
  temporary working directory with executable `files/`, read-only `state/` (created empty if missing) and `config.json`.
  Starting a package with script nodes requires `--trust-unsafe-flavors` (plus `--trust-package-io` when the node uses
  `env`, `secrets` or `${env:…}` in `command`). Hitting the server's `--timeout` returns `504` while the script finishes
  its current reply (which is discarded); a queued request that expires never reaches the script. A crash, invalid
  reply or `request_timeout_secs` timeout returns a generic `500` (logging the last 4 KiB of stderr on a crash, with
  secrets masked as `***`) and kills the process so the next request restarts it with empty memory.
- Running `std/external` nodes in `std/predict.batch` is not available yet
  ([#293](https://github.com/bighands2304/mallops/issues/293)), and `mallops-edge` does not run scripts
  ([#319](https://github.com/bighands2304/mallops/issues/319)).

??? note "JSON Schemas"

    `inputs.json`:

    ```json
    {
      "$schema": "https://json-schema.org/draft/2020-12/schema",
      "type": "object",
      "required": ["protocol_version", "inputs"],
      "additionalProperties": false,
      "properties": {
        "protocol_version": { "const": 1 },
        "inputs": {
          "type": "object",
          "additionalProperties": {
            "type": "object",
            "required": ["id", "path", "manifest"],
            "additionalProperties": false,
            "properties": { "id": { "type": "string" }, "path": { "type": "string" }, "manifest": { "type": "object" } }
          }
        }
      }
    }
    ```

    `config.json`:

    ```json
    {
      "type": "object",
      "required": ["protocol_version", "phase", "flavor", "params", "run_id"],
      "additionalProperties": false,
      "properties": {
        "protocol_version": { "const": 1 },
        "phase": { "enum": ["build", "inference"] },
        "flavor": { "type": ["string", "null"] },
        "params": { "type": "object" },
        "run_id": { "type": ["string", "null"] },
        "input_columns": {
          "type": "object",
          "additionalProperties": {
            "type": "array",
            "items": {
              "type": "object",
              "required": ["name", "type"],
              "properties": { "name": { "type": "string" }, "type": { "type": "string" } }
            }
          }
        }
      }
    }
    ```

    `outputs.json`:

    ```json
    {
      "type": "object",
      "required": ["protocol_version", "status"],
      "additionalProperties": false,
      "properties": {
        "protocol_version": { "const": 1 },
        "status": { "enum": ["produced", "skipped"] },
        "skip_reason": { "type": ["string", "null"] },
        "outputs": {
          "type": "object",
          "additionalProperties": {
            "type": "object",
            "required": ["path", "kind", "format"],
            "additionalProperties": false,
            "properties": {
              "path": { "type": "string" },
              "kind": { "enum": ["dataset", "features", "transform", "model", "metrics", "package", "blob"] },
              "format": { "type": "string" },
              "flavor": { "type": ["string", "null"] },
              "io_schema": {},
              "metadata": { "type": "object" }
            }
          }
        }
      }
    }
    ```

## Environment of the child

The program starts with an **empty environment** plus:

- `PATH` (and `SYSTEMROOT` on Windows);
- `MALLOPS_PIPELINE_DIR`: the folder of `mallops.yaml` — **only when `files` is empty** <!-- md:changed 0.3.0 -->;
- the variables listed in `env` that are set in your shell (in `inference`, every variable in `env` and every `${env:…}`
  in `command` must be set at startup, otherwise `mallops serve` refuses to start);
- the `secrets`, as variables with the same name (all must be set at startup in `inference`).

Anything else (`HOME`, `VIRTUAL_ENV`, `CUDA_VISIBLE_DEVICES`…) must be listed in `env`.

## Secrets

A secret named in `secrets:` comes from `MALLOPS_SECRET_<NAME>` and reaches the program **only** as an environment variable.
It never appears in `config.json`, the cache or the lineage, and it is replaced by `***` in the captured output.
Never write secrets into `state/`: `state/` is copied into the package.

## Cache

- With `files` <!-- md:since 0.3.0 --> or `watch_files`, the block is re-run only when inputs, `with:` or the content of
  those files change.
- Without either, the block runs every time.

Installed packages, interpreter versions and environment values are not tracked: add a lock file to `watch_files` (or
`files`), or change a `params` value, when you upgrade them.

## Timeouts and cancellation

On timeout or cancellation the program's whole process group is killed (on Windows only the program itself, so avoid
starting detached sub-processes). The kill cannot be caught: write only inside the working directory.

## Containers and virtual environments

mallops does not manage Python, virtual environments or containers.

- Without `files`, point `command` at the interpreter you want (`["./.venv/bin/python", "./train.py"]`), or wrap a
  container in a script that mounts the working directory:

```bash
#!/bin/sh
# run-in-docker.sh, used as command: ["./run-in-docker.sh"]
exec docker run --rm -v "$PWD:/work" -w /work -e MLFLOW_TOKEN my-runner:1.2
```

- With `files`, `./.venv/bin/python` is not allowed because it is outside `files`: activate the virtual environment so
  `python3` comes from `PATH`, or pass an absolute path to the interpreter.

## Security

The program is your code and runs with your user's permissions: this is not a sandbox. The empty environment and
read-only inputs prevent accidents, not attacks. See [Security](../security.md).

Using the block from Rust requires a tokio runtime with all features enabled (`enable_all()`).
