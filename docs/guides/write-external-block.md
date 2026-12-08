# Write an external block

`std/external` runs any executable — Python, R, Julia, a shell wrapper, or a container — as a
pipeline block without Rust bindings. mallops passes inputs and parameters through the versioned
**CLI contract v1**, executes your command directly via `argv`, and commits the outputs your
command declares.

For the full configuration table, JSON Schemas, and error list, see the
[`std/external` reference](../reference/external.md).

## How contract v1 works

When `std/external` runs a node, mallops creates an isolated working directory (`0700` on Unix) and
sets it as the child's current working directory (`cwd`):

```text
<workdir>/
  inputs.json        written by mallops (protocol_version: 1)
  config.json        written by mallops (protocol_version: 1, never contains secrets)
  inputs/<port>/…    read-only copies of every declared input artifact
  outputs.json       written by your command (protocol_version: 1)
  out/…              payload files or directories your command writes
```

1. mallops materializes inputs into `inputs/<port>/` (read-only) and writes `inputs.json` and `config.json`.
2. mallops spawns your command directly via `argv` (no shell, `stdin` null) with a cleared environment.
3. Your command reads `inputs.json`/`config.json`, writes output files under `<workdir>`, and writes `outputs.json`.
4. On exit `0`, mallops validates `outputs.json` and every declared output path, then commits the artifacts. Non-zero exit is always an error. The workdir is deleted when the run ends.

## 1. Declare the block in `mallops.yaml`

`std/external` has **no default ports**: declare `inputs` (`{}` allowed) and `outputs` (at least one,
all required) in `with:`. Port names match `[a-z][a-z0-9_]*`.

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

Key rules:

- **`argv`, never a shell:** shell syntax (`&&`, `|`, `$VAR`, globs) is not interpreted.
- **Relative script paths need `./` or `../`:** mallops resolves `command` elements starting with `./`
  or `../` against the directory of `mallops.yaml`. Bare words like `python3` are looked up on
  `PATH`. Write `["python3", "./train.py"]`, not `["python3", "train.py"]`.
- **`flavor`:** allowed only when at least one port has kind `model`; sets the expected flavor on
  `model` ports and the default `flavor` for `model` outputs that omit it in `outputs.json`.

## 2. Read `inputs.json` and `config.json`

Both files live in the child's `cwd` and carry `"protocol_version": 1`. Check `protocol_version`
first so future contract revisions fail cleanly:

- **`inputs.json`** maps each input port to `{ "id", "path", "manifest" }` (`path` is relative to
  the workdir, e.g. `"inputs/train"`).
- **`config.json`** contains `{ "protocol_version": 1, "flavor": ..., "params": {...}, "run_id": "..." }`.
  **Secrets are never written to `config.json`.**

```python
import json, sys
from pathlib import Path

def load_contract(filename: str) -> dict:
    data = json.loads(Path(filename).read_text(encoding="utf-8"))
    if data.get("protocol_version") != 1:
        sys.exit(f"{filename}: unsupported protocol_version {data.get('protocol_version')!r}")
    return data

inputs_doc = load_contract("inputs.json")
config_doc = load_contract("config.json")
train_dir = Path(inputs_doc["inputs"]["train"]["path"])
max_iter = int(config_doc["params"].get("max_iter", 1000))
```

See the full runnable Python trainer in
[`examples/churn/train.py`](https://github.com/bighands2304/mallops/blob/dev/examples/churn/train.py)
(tested in CI by the `examples-python` job).

## 3. Write `outputs.json` and follow `RelPath` rules

`outputs.json` must be a regular file (never a symlink) in the workdir root with
`"protocol_version": 1` and no unknown fields:

- **`"status": "produced"`:** declares an entry in `"outputs"` for every required output port with
  `"path"`, `"kind"`, and `"format"` (plus optional `"flavor"`, `"io_schema"`, `"metadata"`).
- **`"status": "skipped"`:** signals no outputs were produced (optional `"skip_reason"`). Downstream
  nodes with a required input from a skipped block are automatically skipped.

Every `"path"` in `outputs.json` must be a valid `RelPath` pointing to a regular file or directory
confined inside the workdir with no symlinks, `..`, leading `/`, or Windows reserved names — see
[`outputs.json` in the `std/external` reference](../reference/external.md#outputsjson) and
[ADR-0007 D3](../adr/0007-core-contracts-revision.md#d3-immutable-artifactstore-validated-artifactidrelpath-and-auxiliary-metadata-api).

### Exporting ONNX from Python (`skl2onnx`)

To train in Python and serve in pure Rust with `OnnxPredictor` (no Python at serve time and no
`--trust-unsafe-flavors`), export with `skl2onnx` using `FloatTensorType`, disable `zipmap` on
classifiers, and emit `flavor: "onnx"` with `io_schema`:

```python
import json
from pathlib import Path
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType

onnx_model = convert_sklearn(
    model,
    initial_types=[("features", FloatTensorType([None, len(feature_names)]))],
    # Required for classifiers; omit for regressors.
    options={id(model): {"zipmap": False}},
)
out_dir = Path("out")
out_dir.mkdir(exist_ok=True)
(out_dir / "model.onnx").write_bytes(onnx_model.SerializeToString())

outputs = {
    "protocol_version": 1,
    "status": "produced",
    "outputs": {
        "model": {
            "path": "out/model.onnx",
            "kind": "model",
            "format": "onnx",
            "flavor": "onnx",
            "io_schema": {
                "input": io["features"],
                "output": [io["target"]],
            },
        }
    },
}
Path("outputs.json").write_text(json.dumps(outputs, indent=2), encoding="utf-8")
```

See the full runnable example in
[`examples/onnx/train.py`](https://github.com/bighands2304/mallops/blob/dev/examples/onnx/train.py)
and the [`OnnxPredictor` reference](../reference/predictor.md#onnxpredictor).

## 4. Pass environment variables and secrets

mallops **clears the inherited host environment** before spawning the child. By default, the child
only sees `PATH` (`SYSTEMROOT` on Windows) and `MALLOPS_PIPELINE_DIR`. Pass additional variables and
secrets explicitly:

```yaml
    with:
      command: ["python3", "./train.py"]
      inputs: { train: features }
      outputs: { model: model }
      flavor: sklearn-pickle
      env: [OMP_NUM_THREADS, CUDA_VISIBLE_DEVICES]
      secrets: [MLFLOW_TOKEN]
      watch_files: [train.py, requirements.txt]
```

- **`env:`** copies listed host variables that are currently set.
- **`secrets:`** resolves each name via `ctx.secret(name)` (`MALLOPS_SECRET_<NAME>` in the CLI) and
  injects it into the child as `<NAME>` (read `os.environ["MLFLOW_TOKEN"]` in Python). Never use
  `${secret:...}` inside `with:`.

Identifier rules (`PATH`/`SYSTEMROOT`/`MALLOPS_*` reserved, no duplicates) and automatic `***`
secret redaction in captured logs are detailed in the
[`std/external` reference](../reference/external.md#environment-of-the-child)
([Secrets](../reference/external.md#secrets)).

## 5. Enable caching with `watch_files`

Without `watch_files`, `std/external` is uncacheable and runs on every `mallops run`. Listing files
in `watch_files` (relative to `mallops.yaml`) makes the block cacheable by hashing their sorted
paths and contents with BLAKE3 (`mallops/external/watch_files/v1`).

Every entry must be an existing regular file. Host `env` values and installed packages are **not**
hashed — include a lock/requirements file in `watch_files` or bump a field in `params` when
upgrading dependencies.

## 6. Validate and run

Activate your virtual environment so `python3` resolves from `PATH` (or set `command[0]` to
`./.venv/bin/python`):

```bash
cd examples/churn
python3 -m venv .venv && source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt

mallops validate   # static check only — never runs train.py
mallops run        # re-running hits the cache while inputs and watch_files are unchanged
```

Set `timeout_secs` and `log_cap_bytes` (default 1 MiB per stream) to bound execution.

!!! warning "Serving `sklearn-pickle` models"
    Code-executing flavors such as `sklearn-pickle` are refused by `mallops serve` unless you pass
    `--trust-unsafe-flavors`. See [Security and trust model](../security.md).

## Further reading

- [`std/external` reference](../reference/external.md) — full options, JSON Schemas, container wrapper pattern, and errors.
- [Security and trust model](../security.md) — trust boundaries and secret isolation.
- [ADR-0003](../adr/0003-plugins-wasm-and-grpc.md) and [ADR-0007](../adr/0007-core-contracts-revision.md).
