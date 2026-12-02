# Write an external block

`std/external` runs any executable — Python, R, Julia, a shell wrapper, or a container — as a
pipeline block without Rust bindings. mallops passes inputs and parameters through the versioned
**CLI contract v1**, executes your command directly via `argv`, and commits the outputs your
command declares.

This guide walks through building a Python training block modeled on `examples/churn/train.py`. For
the complete configuration table, JSON Schemas, and error list, see the
[`std/external` reference](../reference/external.md).

## How contract v1 works

When `std/external` runs a node, mallops creates an isolated working directory (`0700` on Unix) and
sets it as the child process's current working directory (`cwd`):

```text
<workdir>/
  inputs.json        written by mallops (protocol_version: 1)
  config.json        written by mallops (protocol_version: 1, never contains secrets)
  inputs/<port>/…    read-only copies of every declared input artifact
  outputs.json       written by your command (protocol_version: 1)
  out/…              payload files or directories your command writes
```

1. mallops materializes each input artifact into `inputs/<port>/` with read-only files and writes
   `inputs.json` and `config.json`.
2. mallops spawns your command directly (`argv`, no shell, `stdin` set to null) with a cleared
   environment.
3. Your command reads `inputs.json` and `config.json`, writes its output files under `<workdir>`,
   and writes `outputs.json`.
4. If the command exits `0`, mallops parses and validates `outputs.json`, checks every declared
   output path, and commits the artifacts to the store. A non-zero exit is always an error, even if
   `outputs.json` was written.

The run workdir is deleted when the run ends (input files are made writable again on drop so
cleanup succeeds on Windows).

## 1. Declare the block in `mallops.yaml`

`std/external` has **no default ports**: you must declare `inputs` and `outputs` explicitly in
`with:` (`inputs` may be `{}`, `outputs` must have at least one port, and every declared port is
required). Port names must match `[a-z][a-z0-9_]*`.

Here is the `model` node from `examples/churn/mallops.yaml`, extended with `params`:

```yaml
blocks:
  model:
    use: std/external
    in:
      train: features.train
    with:
      command: ["python3", "./train.py"]
      inputs:
        train: features
      outputs:
        model: model
      flavor: sklearn-pickle
      params:
        max_iter: 1000
      watch_files:
        - train.py
```

Key rules for `command` and `flavor`:

- **`argv`, never a shell:** `command` is passed directly to the OS process launcher. Shell syntax
  (`&&`, `|`, `$VAR`, globs) is not interpreted and cannot cause command injection.
- **Relative script paths need `./` or `../`:** Because the child's `cwd` is the temporary workdir,
  mallops resolves any `command` element starting with `./` or `../` against the directory of
  `mallops.yaml` (making it absolute). Bare words like `python3` or `-m` are left untouched and
  looked up on `PATH`. Write `["python3", "./train.py"]`, not `["python3", "train.py"]`.
- **`flavor`:** Allowed only when at least one declared input or output port has kind `model`. It
  sets the expected flavor on every `model` port and supplies the default `flavor` for `model`
  outputs that omit it in `outputs.json`.

## 2. Read `inputs.json` and `config.json`

Both files live in the child's current directory and carry `"protocol_version": 1`. Check
`protocol_version` first and abort if it differs so future contract revisions fail cleanly instead
of misparsing fields.

- **`inputs.json`** maps each input port name to `{ "id", "path", "manifest" }`, where `path` is a
  `/`-separated path relative to the workdir (e.g. `"inputs/train"`).
- **`config.json`** contains `{ "protocol_version": 1, "flavor": ..., "params": {...}, "run_id": "..." }`.
  `flavor` is `null` when not configured; `params` is `{}` when absent. **Secrets are never written
  to `config.json`.**

```python
#!/usr/bin/env python3
"""Train a scikit-learn LogisticRegression model via std/external (contract v1)."""

import json
import pickle
import sys
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
from sklearn.linear_model import LogisticRegression


def load_contract(filename: str) -> dict:
    data = json.loads(Path(filename).read_text(encoding="utf-8"))
    if data.get("protocol_version") != 1:
        sys.exit(f"{filename}: unsupported protocol_version {data.get('protocol_version')!r}")
    return data


def main() -> None:
    inputs_doc = load_contract("inputs.json")
    config_doc = load_contract("config.json")

    inp = inputs_doc["inputs"]["train"]
    params = config_doc["params"]
    max_iter = int(params.get("max_iter", 1000))

    io = inp["manifest"]["io_schema"]
    feature_names = [col["name"] for col in io["features"]]
    target_name = io["target"]["name"]

    # `inp["path"]` is a read-only directory containing the Parquet files.
    table = pq.read_table(inp["path"])
    X = np.column_stack([table.column(name).to_numpy() for name in feature_names])
    y = table.column(target_name).to_numpy()

    model = LogisticRegression(max_iter=max_iter).fit(X, y)

    out_dir = Path("out")
    out_dir.mkdir(exist_ok=True)
    with (out_dir / "model.pkl").open("wb") as f:
        pickle.dump(model, f)

    outputs = {
        "protocol_version": 1,
        "status": "produced",
        "outputs": {
            "model": {
                "path": "out/model.pkl",
                "kind": "model",
                "format": "pickle",
                "io_schema": {
                    "input": io["features"],
                    "output": [io["target"]],
                },
                "metadata": {"max_iter": max_iter},
            }
        },
    }
    Path("outputs.json").write_text(json.dumps(outputs, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
```

Compare this with `examples/churn/train.py`, which implements the same contract in minimal form
(without `params` or `metadata`).

## 3. Write `outputs.json` and follow `RelPath` rules

`outputs.json` must be a regular file (never a symlink) in the workdir root with
`"protocol_version": 1`. Unknown fields at the top level or inside any output entry are rejected.

- **`"status": "produced"`:** declares an entry in `"outputs"` for every required output port.
  Each entry requires `"path"`, `"kind"`, and `"format"`. `"flavor"`, `"io_schema"`, and
  `"metadata"` are optional; when `"flavor"` is omitted on a `model` output, mallops fills it from
  `with.flavor`.
- **`"status": "skipped"`:** signals that the block intentionally produced no outputs (for example,
  no new data). You may add `"skip_reason": "..."`. Downstream nodes with a required input from a
  skipped block are automatically skipped.

### Output path (`RelPath`) validation

Every `"path"` in `outputs.json` is parsed as a `RelPath` and checked on disk before committing:

- Must be a non-empty UTF-8 POSIX relative path using `/` separators (e.g. `out/model.pkl` or `out`).
- Must **not** start or end with `/`, contain empty segments (`a//b`), or contain `.` or `..`
  segments (`./out/model.pkl` and `../escape` are rejected).
- Must **not** contain `\`, `:`, NUL bytes, or ASCII control characters (`0x00`–`0x1F`).
- No path segment may end with `.` or an ASCII space, or use a Windows reserved device name
  (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`, case-insensitive, bare or with an
  extension).
- No component under the workdir may be a symlink, and the canonical path must remain inside the
  workdir.
- The target must be a regular file (committed as a file artifact) or a directory (committed as a
  directory artifact). Special files (sockets, FIFOs, devices) are rejected.

## 4. Pass environment variables and secrets

mallops **clears the inherited host environment** before spawning the child. By default the child
only sees:

- `PATH` (plus `SYSTEMROOT` on Windows),
- `MALLOPS_PIPELINE_DIR` — the absolute path to the directory containing `mallops.yaml`.

Nothing else is inherited. Pass additional host variables and secrets explicitly:

```yaml
blocks:
  model:
    use: std/external
    in: { train: features.train }
    with:
      command: ["python3", "./train.py"]
      inputs: { train: features }
      outputs: { model: model }
      flavor: sklearn-pickle
      env: [OMP_NUM_THREADS, CUDA_VISIBLE_DEVICES]
      secrets: [MLFLOW_TOKEN]
      watch_files: [train.py, requirements.txt]
```

- **`env:`** copies only the listed host variables that are currently set (unset names are skipped).
- **`secrets:`** resolves each name through `ctx.secret(name)` — in the CLI, that reads the host
  environment variable `MALLOPS_SECRET_<NAME>` — and injects it into the child as `<NAME>`.
  ```bash
  export MALLOPS_SECRET_MLFLOW_TOKEN="tok_..."
  mallops run
  ```
  Inside `train.py`, read `os.environ["MLFLOW_TOKEN"]`.
- **No `${secret:...}` in `with:`:** `std/external` rejects `${secret:...}` in `command`, `flavor`,
  `params`, `env`, `secrets`, and `watch_files`. Always use `secrets:` so the value never enters
  `config.json`, cache keys, or lineage.
- **Reserved and duplicate names:** Variable names must match `[A-Za-z_][A-Za-z0-9_]*`. `PATH`,
  `SYSTEMROOT`, and any `MALLOPS_*` name are rejected (case-insensitively), and a name cannot
  appear in both `env` and `secrets` or be repeated.
- **Log redaction:** Captured `stdout` and `stderr` (capped per stream by `log_cap_bytes`, default
  1 MiB) have all secret values replaced with `***` before logging or quoting the `stderr` tail in
  failure errors.

## 5. Enable caching with `watch_files`

Without `watch_files`, `std/external` reports `CachePolicy::Uncacheable` and executes on every
`mallops run`.

Listing files in `watch_files` (paths relative to `mallops.yaml`'s directory) makes the block
cacheable: mallops computes a domain-separated BLAKE3 digest (`mallops/external/watch_files/v1`)
over the sorted paths and contents of every watched file and mixes it into the node's cache key.

- Order in `watch_files` does not affect the hash.
- Every entry must be an existing regular file; a missing path or a directory fails the run.
- **Not included in the cache key:** host `env` values, the interpreter binary, and installed
  libraries. Include your script **and** a lock or requirements file (for example
  `watch_files: [train.py, requirements.txt]`), or bump a field in `params` when you upgrade the
  runtime environment.

## 6. Validate and run

Because `std/external` resolves `python3` from `PATH`, activate your virtual environment first (or
point `command[0]` at `./.venv/bin/python`):

```bash
cd examples/churn
python3 -m venv .venv
source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt

# Validates YAML, ports, and with: config without launching train.py
mallops validate

# Runs the DAG; re-running hits the cache as long as inputs and train.py are unchanged
mallops run
```

To bound runtime or log size, set `timeout_secs` (kills the process group on Unix, or the direct
child on Windows) and `log_cap_bytes` (default 1 MiB per stream).

!!! warning "Serving `sklearn-pickle` models"
    If your external block emits a code-executing flavor such as `sklearn-pickle`, `mallops serve`
    refuses to load the resulting package unless you explicitly pass `--trust-unsafe-flavors`. See
    [Security and trust model](../security.md) for isolation boundaries and safer model formats.

## Further reading

- [`std/external` reference](../reference/external.md) — complete `with:` options, JSON Schemas,
  error table, container wrapper pattern, and platform notes.
- [Security and trust model](../security.md) — trust boundaries, secret isolation, and safe model
  flavors.
- [ADR-0003](../adr/0003-plugins-wasm-and-grpc.md) and
  [ADR-0007](../adr/0007-core-contracts-revision.md) — plugin architecture and core contracts.
