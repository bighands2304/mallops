---
since: 0.2.0
---

# Python SDK

The `mallops.external` module of the `mallops` Python package implements the
[`std/external` CLI contract v1](../reference/external.md#contract-v1) for you: a block is a decorated function that receives a `Context` and returns its outputs. The
package is pure Python, uses only the standard library and has no runtime dependencies (`pyarrow` is
optional, for the table helpers). It supports Python 3.9 and later.

It does not change the contract: it reads `inputs.json` and `config.json`, checks
`protocol_version`, and writes `outputs.json`. You can still write a block by hand, see
[Write an external block](write-external-block.md).

## Install

<!-- md:changed 0.3.0 -->

```bash
pip install mallops-py
```

The package is called `mallops-py` on PyPI and imported as `mallops`.

The interpreter in `command` must be the one where `mallops-py` is installed (for example
`["./.venv/bin/python", "./make.py"]` with a virtual environment); see
[Containers and virtual environments](../reference/external.md#containers-and-virtual-environments).

From a checkout or for unreleased code:

```bash
pip install -e python/                                                      # editable checkout
pip install "git+https://github.com/bighands2304/mallops#subdirectory=python"  # unreleased code
```

Or, without installing, set `PYTHONPATH` to the **absolute** path of `python/src` and forward it
with `env:` (the child runs in a temporary working directory with a cleared environment):

```yaml
with:
  command: ["python3", "./make.py"]
  env: [PYTHONPATH]
```

## A block in a few lines

```python
from __future__ import annotations

import mallops.external as m


@m.block
def main(ctx: m.Context) -> dict[str, m.Output]:
    """Writes `rows` rows of x, y = 2x as out/data/data.csv."""
    n = int(ctx.params.get("rows", 5))
    out = ctx.out("data")  # out/data, already created
    (out / "data.csv").write_text(
        "x,y\n" + "".join(f"{i},{2 * i}\n" for i in range(n)), encoding="utf-8"
    )
    return {"data": m.Output(out, kind="dataset", format="csv")}


if __name__ == "__main__":
    main()
```

`@m.block` turns `main` into the entry point: calling `main()` reads the contract files from the
current directory, runs your function, and writes `outputs.json` when it returns.

## API

Full signatures and docstrings: [Python SDK reference](../reference/python-sdk.md).

Everything below comes from `import mallops.external as m`. The top-level `mallops` namespace
is kept empty on purpose (reserved for future engine bindings).
The package ships type hints (`py.typed`), so mypy, pyright or ty check your blocks.

| Name | Meaning |
|---|---|
| `ctx.params` | `dict` from `with.params` |
| `ctx.flavor` | configured `with.flavor`, or `None` |
| `ctx.run_id` | id of the current run, or `None` in `inference` |
| `ctx.inputs["port"]` | `m.Input(id, path, manifest)`: `path` is a `pathlib.Path` relative to the workdir, `manifest` the artifact manifest dict (empty in `inference`) |
| `ctx.input_columns` <!-- md:since 0.3.0 --> | Parquet column schemas seen in `build`, by input port name |
| `ctx.state` <!-- md:since 0.3.0 --> | `pathlib.Path("state")`: created in `build` to save learned parameters; read-only in `inference` |
| `ctx.out("port")` | creates and returns the relative directory `out/<port>` to write the payload into |
| `m.Output(path, kind, format, flavor=None, io_schema=None, metadata=None)` | one declared output; keys left at `None` are omitted from `outputs.json` |
| `m.run(build=..., inference=...)` <!-- md:since 0.3.0 --> | entry point for two-phase blocks: dispatches on `phase` in `config.json` |
| `raise m.Skip("reason")` | in `build`, writes `{"status": "skipped", "skip_reason": …}`; downstream nodes with a required input are skipped |
| `raise m.Reject(index, "reason")` <!-- md:since 0.3.0 --> | in `inference`, refuses the whole batch (HTTP 400) naming the offending row index; never include raw values in the message |

The function returns a dict `port -> m.Output`. Paths are written to `outputs.json` with `/`
separators; an absolute path inside the workdir is made relative to it, and one outside raises
`ValueError`. mallops validates them as usual ([`RelPath` rules](../reference/external.md#outputsjson)).

If the function raises, the traceback goes to stderr and the process exits with status 1, which
mallops reports as an error with the tail of stderr. `outputs.json` is written only when the
function returns, and mallops reads it only after a zero exit. A `protocol_version` other than 1
makes the block exit non-zero.

### Parquet helpers (optional)

These need `pyarrow`; it is imported lazily and a clear `ImportError` is raised if it is missing.

- `m.read_table(ctx.inputs["train"])` returns a `pyarrow.Table` read from the input's directory.
- `m.write_table(table, ctx.out("data"), kind="dataset")` writes `<dir>/data.parquet` and returns an
  `m.Output` with `format="parquet"`.

### File names matter

mallops does not look inside payloads, but the `std` consumers expect conventional names. Keep
them: `model.pkl` for a `sklearn-pickle` model, `data.parquet` for Parquet datasets and features,
`metrics.json` for metrics.

## Validating `params`

`ctx.params` is the free-form `with.params` object of the node. The SDK does not validate it; to
catch a missing or mistyped value before any work starts, parse it with a model of your own, for
example with [pydantic](https://docs.pydantic.dev/) (install it in your environment, the SDK does
not depend on it):

```python
from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, ConfigDict

import mallops.external as m


class Params(BaseModel):
    model_config = ConfigDict(extra="forbid")  # reject unknown keys (typos)

    n_estimators: int = 100
    max_depth: Optional[int] = None


@m.block
def main(ctx: m.Context) -> dict[str, m.Output]:
    """Trains a model with validated parameters."""
    p = Params.model_validate(ctx.params)  # ValidationError -> exit 1, error on stderr
    out = ctx.out("model")
    ...  # train with p.n_estimators, p.max_depth
    return {"model": m.Output(out, kind="model", format="pickle")}


if __name__ == "__main__":
    main()
```

A validation error ends the block like any other exception: exit code 1, no `outputs.json`, and
mallops reports the tail of stderr with the field that failed.

## Two-phase blocks (`build` and `inference`)

<!-- md:since 0.3.0 -->

Use `m.run(build=..., inference=...)` when a block runs in both `build` and `inference` (with `files:` in
`mallops.yaml`). Put the row logic in **one shared function** so both phases compute the same features:

```python
import json
from typing import Any, Optional

import mallops.external as m


def transform(row: dict[str, Any], memory: dict[str, dict[int, float]], codes: dict[str, int]) -> Optional[dict[str, Any]]:
    ...  # shared logic: return None when not enough history yet


def build(ctx: m.Context) -> dict[str, m.Output]:
    # 1. Split by time FIRST, then learn codes from the training part only
    # 2. Save learned state in ctx.state (never secrets)
    # 3. Call transform() on train and test rows and write Parquet outputs
    ...


def inference(ctx: m.Context):
    codes = json.loads((ctx.state / "codes.json").read_text(encoding="utf-8"))
    memory: dict[str, dict[int, float]] = {}

    def predict(rows: list[dict[str, Any]]) -> list[Optional[dict[str, Any]]]:
        return [transform(row, memory, codes) for row in rows]

    return predict


if __name__ == "__main__":
    m.run(build=build, inference=inference)
```

!!! note "Serving and batch prediction"
    `mallops run` packs the script and `state/` into `inference.package`. Executing `std/external` inside
    `mallops serve` and `std/predict.batch` is not available yet
    ([#289](https://github.com/bighands2304/mallops/issues/289),
    [#293](https://github.com/bighands2304/mallops/issues/293)).

Rules for two-phase scripts:

- **Learn from training rows only.** Split before fitting anything that goes into `ctx.state`.
- **Handle duplicates and late rows.** Keep rolling history keyed by timestamp (bounded in size) and compute each
  answer from readings up to that row's own timestamp, so a duplicate repeats its answer and a late row is not counted
  twice.
- **No secrets in `ctx.state`, no values in `m.Reject`.** `state/` is bundled into the package; `m.Reject(index, msg)`
  is sent back to the caller.
- **Test both phases together.** Start the real script in `build`, then in `inference` on the same workdir, and compare
  row-by-row and batched answers against the Parquet outputs, plus duplicates, late rows, and `state/` invariance when
  only test rows change.

Full runnable example and test: [`examples/own-code/`](https://github.com/bighands2304/mallops/tree/dev/examples/own-code).

## Complete example: `make` → `stats`

`mallops.yaml`:

```yaml
blocks:
  make:
    use: std/external
    with:
      command: ["python3", "./make.py"]
      inputs: {}
      outputs: { data: { kind: dataset, format: csv } }
      params: { rows: 5 }
      env: [PYTHONPATH]
      watch_files: [make.py]
  stats:
    use: std/external
    in: { data: make.data }
    with:
      command: ["python3", "./stats.py"]
      inputs: { data: dataset }
      outputs: { metrics: metrics }
      env: [PYTHONPATH]
      watch_files: [stats.py]
```

`make.py` is the block above; `stats.py` is in
[`examples/python-sdk/stats.py`](https://github.com/bighands2304/mallops/blob/dev/examples/python-sdk/stats.py).

The runnable pipeline lives in
[`examples/python-sdk/`](https://github.com/bighands2304/mallops/tree/dev/examples/python-sdk) and is
exercised by the Rust test matrix: it runs the pipeline, then runs it again and expects
`0 executed, 2 cached`.

## Caching

The block is cacheable when `files` or `watch_files` is set. The cache key hashes those files and
nothing else of the Python side: **the SDK itself and your installed dependencies are not seen**.
After upgrading `mallops-py`, `pyarrow` or any other package, either add a lock file to `watch_files`
(or `files`) or change a value in `params`. See [Cache](../reference/external.md#cache).

!!! tip "One file per block"
    Keep each block in its own script, as in the example. `watch_files` hashes whole files, so
    with several blocks in one file, editing any of them reruns all of them.

## Cancellation and timeouts

On cancellation or `timeout_secs`, mallops sends `SIGKILL` to the child's process group (on
Windows only the direct child is killed). That signal cannot be caught, so the SDK installs no
handler and your code gets no chance to clean up. Write only inside the workdir, which mallops
deletes at the end of the run, and do not rely on `finally` blocks for external side effects.
A partial `outputs.json` left behind is ignored.

## See also

- [Write an external block](write-external-block.md): the contract without the SDK.
- [`std/external` reference](../reference/external.md): options, JSON Schemas, errors.
