# `std/external`

<!-- md:feature external -->

Runs any program (Python, R, Julia, a container…) as a pipeline block: custom preprocessing, training, metrics,
reports. Step-by-step guide: [Write an external block](../guides/write-external-block.md); for Python, the
[Python SDK](../guides/python-sdk.md).

```yaml
model:
  use: std/external
  in: { train: features.train }
  with:
    command: ["python", "./train.py"]
    inputs: { train: features }
    outputs: { model: model }
    flavor: onnx              # or sklearn-pickle
    params: { n_estimators: 200 }
    secrets: [MLFLOW_TOKEN]
    timeout_secs: 3600
    watch_files: [train.py, requirements.txt]
```

Runnable examples: [`examples/onnx/`](https://github.com/bighands2304/mallops/tree/dev/examples/onnx) (ONNX),
[`examples/churn/`](https://github.com/bighands2304/mallops/tree/dev/examples/churn) (pickle),
[`examples/python-sdk/`](https://github.com/bighands2304/mallops/tree/dev/examples/python-sdk).

## `with:`

| Field | Default | Description |
|---|---|---|
| `command` | required | program and arguments, run directly (no shell) |
| `inputs` | required | input ports, `port: kind` (`{}` for none) |
| `outputs` | required | output ports, `port: kind` (at least one) |
| `flavor` | none | flavor of `model` ports; only if a port has kind `model` |
| `params` | `{}` | free-form settings, passed in `config.json` |
| `env` | `[]` | names of environment variables to pass from your shell |
| `secrets` | `[]` | names of secrets to pass as environment variables |
| `timeout_secs` | none | kill the program after this many seconds |
| `log_cap_bytes` | 1 MiB | output kept per stream (stdout, stderr) |
| `watch_files` | `[]` | files that make the block cacheable, see [Cache](#cache) |

- Port names: lowercase letters, digits and `_`, starting with a letter. All ports are required.
- `command` arguments starting with `./` or `../` are relative to `mallops.yaml`; other words (`python`) are looked up in `PATH`.
- `${secret:…}` is not allowed in `with:`: list the name in `secrets:` instead.
- `mallops validate` never runs the program.

Kinds: `dataset`, `features`, `transform`, `model`, `metrics`, `package`, `blob`.

## Contract v1

The program runs inside a fresh working directory (private to your user, deleted afterwards):

```text
inputs.json        written by mallops
config.json        written by mallops
inputs/<port>/     read-only copies of the input artifacts
outputs.json       written by the program
```

All paths are relative to that directory and use `/`. Every file has `"protocol_version": 1`; reject any other value.
The program must exit with `0`; otherwise the block fails and the error shows the end of its stderr.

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

```json
{ "protocol_version": 1, "flavor": "sklearn-pickle", "params": { "n_estimators": 200 }, "run_id": "<run id>" }
```

`flavor` is `null` when not set. Secrets are never written here.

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
- `path` is a file or a folder inside the working directory: no `..`, no absolute paths, no symlinks.
- `"status": "skipped"` (with an optional `"skip_reason"`) produces nothing: the blocks that need these outputs are skipped too.
- For a pickle model: `"path": "out/model.pkl"`, `"format": "pickle"`, `"flavor": "sklearn-pickle"`.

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
      "required": ["protocol_version", "flavor", "params", "run_id"],
      "additionalProperties": false,
      "properties": {
        "protocol_version": { "const": 1 },
        "flavor": { "type": ["string", "null"] },
        "params": { "type": "object" },
        "run_id": { "type": "string" }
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
- `MALLOPS_PIPELINE_DIR`: the folder of `mallops.yaml`;
- the variables listed in `env` that are set in your shell;
- the `secrets`, as variables with the same name.

Anything else (`HOME`, `VIRTUAL_ENV`, `CUDA_VISIBLE_DEVICES`…) must be listed in `env`.

## Secrets

A secret named in `secrets:` comes from `MALLOPS_SECRET_<NAME>` and reaches the program **only** as an environment variable.
It never appears in `config.json`, the cache or the lineage, and it is replaced by `***` in the captured output.

## Cache

- Without `watch_files` the block runs every time.
- With `watch_files` it is re-run only when inputs, `with:` or the content of those files change.

Installed packages, interpreter versions and environment values are not tracked: add a lock file to `watch_files`,
or change a `params` value, when you upgrade them.

## Timeouts and cancellation

On timeout or cancellation the program's whole process group is killed (on Windows only the program itself, so avoid
starting detached sub-processes). The kill cannot be caught: write only inside the working directory.

## Containers and virtual environments

mallops does not manage Python, virtual environments or containers. Point `command` at the interpreter you want
(`["./.venv/bin/python", "./train.py"]`), or wrap a container in a script that mounts the working directory:

```bash
#!/bin/sh
# run-in-docker.sh, used as command: ["./run-in-docker.sh"]
exec docker run --rm -v "$PWD:/work" -w /work -e MLFLOW_TOKEN my-runner:1.2
```

## Security

The program is your code and runs with your user's permissions: this is not a sandbox. The empty environment and
read-only inputs prevent accidents, not attacks. See [Security](../security.md).

Using the block from Rust requires a tokio runtime with all features enabled (`enable_all()`).
