# mallops (Python SDK)

Pure-Python helper for the mallops `std/external` CLI contract v1
([reference](../docs/reference/external.md)): a block is a decorated function.

```python
import mallops as m

@m.block
def main(ctx: m.Context):
    d = ctx.out("model")                      # relative dir out/model, created
    (d / "model.pkl").write_bytes(b"...")
    return {"model": m.Output(d, kind="model", format="pickle")}
    # or: raise m.Skip("reason")

if __name__ == "__main__":
    main()
```

- `ctx.params`, `ctx.flavor`, `ctx.run_id`, `ctx.inputs["port"]` (`id`, `path`, `manifest`).
- `m.read_table(input)` / `m.write_table(table, dir, kind="dataset")`: need `pyarrow` (optional).
- An exception exits with code 1 and a traceback; `outputs.json` is written only on return.
- Cancellation is a SIGKILL of the process group: it cannot be intercepted.
- File names matter to mallops consumers (`model.pkl`, `data.parquet`, `metrics.json`).

Tests: `python3 -m unittest discover -s python/tests`.
