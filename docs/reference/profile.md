# `std/monitor.profile`

<!-- md:since 0.3.0 -->
<!-- md:feature monitor-profile -->

Records the expected range of numeric columns from raw data, preprocessed features, or predictions. Place the node at
any point of `inference` so [`mallops serve`](serve.md#input-drift) checks live rows against it, or bundle it through
[`std/package`](package.md).

```yaml
blocks:
  watch_raw: { use: std/monitor.profile, with: { columns: [age, monthly_spend] } }
build:
  watch_raw: { data: training.dataset }
inference:
  watch_raw: { data: http.rows }
```

| Port | Kind | |
|---|---|---|
| `data` (in) | dataset (or features with `input: features`) | the training data, preprocessed features, or predictions (Parquet) |
| `step` (out) | transform | `profile.json` (flavor `mallops-profile`) |

## `with:`

| Field | Default | Description |
|---|---|---|
| `input` | `dataset` | artifact kind accepted on `data`: `dataset` or `features`; with `features`, `metadata.target` is excluded by default and rejected if named in `columns` |
| `columns` | every numeric column | columns to profile; list them to leave out ids and the target |
| `method` | `quantile` | `quantile` or `zscore` |
| `q` | `0.005` | `quantile`: the range goes from the `q` to the `1 - q` quantile; more than `0`, less than `0.5` |
| `k` | `3.0` | `zscore`: the range is the mean ± `k` standard deviations; more than `0` |
| `window` | `100` | how many recent rows are checked together (10 or more) |
| `consecutive` | `3` | how many windows in a row must be out of range to raise an alert (1 or more) |
| `max_out` | `0.05` | share of values out of range that a window tolerates (`0` or more, less than `1`) |

With `quantile`, `2 * q` must be lower than `max_out`, or the training data itself would be out of range.

## Output

```json
{
  "schema_version": 1,
  "method": "quantile",
  "window": 100,
  "consecutive": 3,
  "max_out": 0.05,
  "columns": {
    "age": { "lo": 19.0, "hi": 71.0 },
    "monthly_spend": { "lo": 4.5, "hi": 310.0 }
  }
}
```

The profile holds no rows, but the two bounds of a column can be close to real values of the training data.

## Notes

- Quantiles are interpolated linearly between the two nearest values (the NumPy and R default). `zscore` uses the
  population standard deviation.
- Only number columns: dates, timestamps, strings and booleans are left out, and naming one in `columns` is an error.
  With text classes and no `probability`, profiling `predictions` fails `mallops run`; with `0`/`1` classes the bounds
  are usually `0` and `1`, so only `probability` detects drift.
- Nulls, `NaN` and infinite values are ignored. A column with no other value, or an empty dataset, is an error.
- The dataset is loaded in memory.
