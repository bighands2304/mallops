# mallops-py (Python SDK)

Pure-Python helper for the mallops `std/external` CLI contract v1: a build-only block is a
decorated function (`@m.block`), or a two-phase `build` + `inference` script uses `m.run(...)`.
Requires Python 3.9 or later; no runtime dependencies (`pyarrow` is optional for table helpers).

```python
import mallops.external as m


@m.block
def main(ctx: m.Context):
    d = ctx.out("model")  # relative dir out/model, created
    (d / "model.pkl").write_bytes(b"...")
    return {"model": m.Output(d, kind="model", format="pickle")}
    # or: raise m.Skip("reason")


if __name__ == "__main__":
    main()
```

For a two-phase script shared between `build` and `inference`, pass one shared transformation
function to `m.run(build=..., inference=...)`, save learned state in `ctx.state` (from the training
split only, never secrets), and raise `m.Reject(index, message)` without input values to refuse a
bad row. See [`examples/own-code/`](https://github.com/bighands2304/mallops/tree/dev/examples/own-code).
Serve the package live with `mallops serve --trust-unsafe-flavors` (running scripts in
`std/predict.batch` is not available yet, #293).

## Install

```sh
pip install mallops-py
```

The import name is `mallops`.

Point `command` in `mallops.yaml` at the interpreter where `mallops-py` is installed (for example
`./.venv/bin/python`); see
[Containers and virtual environments](https://bighands2304.github.io/mallops/latest/reference/external/#containers-and-virtual-environments).

API, caching and cancellation: see the [Python SDK guide](https://bighands2304.github.io/mallops/latest/guides/python-sdk/).
Contract: [`std/external` reference](https://bighands2304.github.io/mallops/latest/reference/external/).

## Development

Dev tools (ruff, ty) are in the `dev` dependency group, locked in `uv.lock`:

```sh
cd python
python3 -m unittest discover -s tests
uv run ruff check . ../examples/python-sdk ../examples/own-code
uv run ruff format --check . ../examples/python-sdk ../examples/own-code
uv run ty check src tests ../examples/python-sdk ../examples/own-code
```
