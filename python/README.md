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

Dev tools (ruff, ty) are in the `dev` dependency group, locked in `uv.lock`:

```sh
cd python
python3 -m unittest discover -s tests
uv run ruff check . ../examples/python-sdk
uv run ruff format --check . ../examples/python-sdk
uv run ty check src tests ../examples/python-sdk
```
