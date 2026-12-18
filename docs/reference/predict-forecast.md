---
since: 0.2.0
---

# `std/predict.forecast`

<!-- md:feature predict-forecast --> <!-- md:experimental -->

Forecasts the next `horizon` periods of one or more time series, inside the pipeline. It takes a package trained with
[`lag`, `window` or `diff` steps](preprocess.md#lag) and the recent history, predicts one step, adds the prediction to
the history, and repeats.

```yaml
forecast:
  use: std/predict.forecast
  in: { package: package.package, history: validate.data }
  with:
    horizon: 7      # periods to forecast (1–10 000)
    step_size: 1d   # time between periods
```

Complete pipeline: [`examples/forecast/`](https://github.com/bighands2304/mallops/tree/dev/examples/forecast).

| Port | Kind | |
|---|---|---|
| `package` (in) | package | trained with lag/window/diff on the target |
| `history` (in) | dataset | recent rows of each series |
| `forecast` (out) | dataset (Parquet) | |

## `with:`

| Field | Description |
|---|---|
| `horizon` | number of future periods, 1–10 000 |
| `step_size` | time between two periods: an integer for an `int64` time column, `"<n>d"` for dates, `"<n>s"`, `"<n>min"`, `"<n>h"`, `"<n>d"` for timestamps. Months and years are not supported |

The time column (`order_by`) and the series key (`group_by`) are taken from the package's preprocessing.

## The history

- At least as many rows per series as the steps look back: the largest lag, the window size, or `order × period + 1` for `diff`.
  Longer history is fine.
- The last rows must be evenly spaced by `step_size`, without gaps, duplicates or nulls. Missing periods are an error,
  not filled in.
- Only the target, the time column and the series key: other columns would be unknown in the future, so they are
  refused (drop them with `select` before the series steps when training).
- The target must be `float64`.

A typical pipeline reads the recent data with `std/ingest.*`, checks it with [`std/validate.tabular`](validate.md)
(row count, no nulls, unique times), then forecasts.

## Output

| Column | |
|---|---|
| series key columns | if any |
| time column | the future time of each period |
| `step` | 1 … `horizon` |
| `prediction` | the forecast |

## Limitations

- Recursive forecasting only (one model, each step uses the previous predictions); no prediction intervals.
- Not available in `mallops serve`: there, send the history rows followed by a row with `target: null` to `/predict`
  for one step ahead.
- Everything is in memory, and the preprocessing is replayed at every step: long horizons on long histories are slow.
