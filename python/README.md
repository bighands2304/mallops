# mallops (Python SDK)

Pure-Python helper for the mallops `std/external` CLI contract v1
: a block is a decorated function.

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

API, caching and cancellation: see the [Python SDK guide](https://bighands2304.github.io/mallops/latest/guides/python-sdk/).
Contract: [`std/external` reference](https://bighands2304.github.io/mallops/latest/reference/external/).

Tests: `python3 -m unittest discover -s python/tests`.

## Development

```sh
pip install --no-deps --only-binary=:all: -r python/requirements-dev.txt
python3 -m unittest discover -s python/tests
ruff check --config python/pyproject.toml python examples/python-sdk
ruff format --check --config python/pyproject.toml python examples/python-sdk
ty check --project python python/src python/tests
```
