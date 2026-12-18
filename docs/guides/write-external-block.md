# Write an external block

[`std/external`](../reference/external.md) runs any program (Python, R, Julia, a shell script, a container) as a
pipeline block. Your program reads its inputs from files, writes its outputs to files, and mallops stores them as artifacts.

!!! tip
    Writing Python? The [Python SDK](python-sdk.md) handles the files below for you.

## How it works

For each run mallops creates a private working directory and starts your program **inside it**:

```text
<workdir>/
  inputs.json        written by mallops: where each input is
  config.json        written by mallops: your params, flavor, run id
  inputs/<port>/     read-only copies of the input artifacts
  out/               where you write your results
  outputs.json       written by you: what you produced
```

Your program exits with `0` after writing `outputs.json`; any other exit code is an error.
The working directory is deleted afterwards.

## 1. Declare the block

```yaml
blocks:
  model:
    use: std/external
    in: { train: features.train }
    with:
      command: ["python3", "./train.py"]   # argv: no shell, so no &&, |, $VAR or globs
      inputs: { train: features }          # port: kind
      outputs: { model: model }            # at least one
      flavor: sklearn-pickle               # needed when a port is a model
      params: { max_iter: 1000 }           # free-form, passed to your program
      watch_files: [train.py]              # makes the block cacheable
```

Script paths must start with `./` or `../` (relative to `mallops.yaml`). Bare names like `python3` are looked up in `PATH`.

## 2. Read the inputs

Both files contain `"protocol_version": 1`; check it so a future version fails clearly.

```python
import json, sys
from pathlib import Path

def load(name):
    doc = json.loads(Path(name).read_text(encoding="utf-8"))
    if doc.get("protocol_version") != 1:
        sys.exit(f"{name}: unsupported protocol_version")
    return doc

inputs = load("inputs.json")
config = load("config.json")
train_dir = Path(inputs["inputs"]["train"]["path"])        # e.g. inputs/train
max_iter = int(config["params"].get("max_iter", 1000))
```

## 3. Write the outputs

Write the payload under `out/`, then `outputs.json`:

```json
{
  "protocol_version": 1,
  "status": "produced",
  "outputs": {
    "model": { "path": "out/model.pkl", "kind": "model", "format": "pickle", "flavor": "sklearn-pickle" }
  }
}
```

- Every declared output needs `path`, `kind` and `format`; `flavor`, `io_schema` and `metadata` are optional.
- Paths are relative to the working directory, without `..` or symlinks.
- To produce nothing, write `"status": "skipped"` (optionally with `"skip_reason"`): blocks that need your output are skipped too.

A complete trainer: [`examples/churn/train.py`](https://github.com/bighands2304/mallops/blob/dev/examples/churn/train.py).
Full schema: [`outputs.json`](../reference/external.md#outputsjson).

### Train in Python, serve in Rust (ONNX)

<!-- md:since 0.2.0 -->

Export the model with `skl2onnx` and declare `flavor: "onnx"`: `mallops serve` then runs it natively, with no Python
and no `--trust-unsafe-flavors`. Use `FloatTensorType` for the input and, for classifiers, disable `zipmap`
(`options={id(model): {"zipmap": False}}`). Example: [`examples/onnx/train.py`](https://github.com/bighands2304/mallops/blob/dev/examples/onnx/train.py).

## 4. Environment variables and secrets

Your program starts with an **empty environment** except `PATH` (`SYSTEMROOT` on Windows) and `MALLOPS_PIPELINE_DIR`.
Pass what it needs explicitly:

```yaml
    with:
      env: [OMP_NUM_THREADS, CUDA_VISIBLE_DEVICES]   # copied from your shell
      secrets: [MLFLOW_TOKEN]                        # from MALLOPS_SECRET_MLFLOW_TOKEN
```

A secret arrives as an environment variable with its plain name (`os.environ["MLFLOW_TOKEN"]`) and is masked as `***`
in the captured logs. Never write `${secret:…}` inside `with:` of this block. Details: [environment of the child](../reference/external.md#environment-of-the-child).

## 5. Caching

Without `watch_files` the block runs every time. With it, the block is re-run only when its inputs, `with:` or the
content of the listed files change.

Installed packages are not tracked: add your `requirements.txt` or lock file to `watch_files`.

## 6. Run it

```bash
python3 -m venv .venv && source .venv/bin/activate   # so python3 is the venv's
pip install -r requirements.txt
mallops validate   # checks the YAML, never runs your program
mallops run
```

Use `timeout_secs` to stop a stuck program, and `log_cap_bytes` (default 1 MiB per stream) to limit captured output.

!!! warning "Serving pickle models"
    `mallops serve` refuses `sklearn-pickle` models unless you pass `--trust-unsafe-flavors`, because loading a pickle
    runs code. See [Security](../security.md).

## See also

- [Python SDK](python-sdk.md)
- [`std/external` reference](../reference/external.md): every option, containers, errors.
