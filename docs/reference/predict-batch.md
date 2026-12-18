# `std/predict.batch`

<!-- md:feature predict-batch -->

Applies a package (preprocessing + model) to a dataset and writes one prediction per row, inside the pipeline.
For live predictions use [`mallops serve`](serve.md); for scores against known labels use [`std/evaluate`](evaluate.md).

```yaml
score:
  use: std/predict.batch
  in: { package: package.package, data: holdout.dataset }
  with: { keep_columns: [customer_id] }
```

| Port | Kind | |
|---|---|---|
| `package` (in) | package | from [`std/package`](package.md) |
| `data` (in) | dataset | **raw** rows: the package applies its own preprocessing |
| `predictions` (out) | dataset (Parquet) | |

| `with:` | Default | Description |
|---|---|---|
| `keep_columns` | `[]` | input columns copied to the output (e.g. an id), before the predictions |

## Output

Columns: the `keep_columns`, then `prediction`, then `probability` if the model gives one for every row.
Rows keep the input order.

The type of `prediction` follows the values: integer if all are integers, float if all are numbers, text or boolean.
A Python model that returns sometimes `1` and sometimes `1.5` can therefore switch between integer and float across runs.

## Notes

- The whole dataset is loaded in memory and sent to the model in one call. An empty dataset is an error.
- Pickle models are allowed (the pipeline is trusted); only `mallops serve` needs `--trust-unsafe-flavors`.
- Without preprocessing in the package and without `io_schema.input` in the model, **every** column except the target
  is sent to the model, `keep_columns` included.
- The cache does not know about your Python environment: after upgrading scikit-learn or similar, run with `--no-cache`.
- `keep_columns` that do not exist in the data, or named `prediction`/`probability`, are rejected before running the model.
