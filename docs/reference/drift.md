# `std/monitor.drift`

<!-- md:since 0.3.0 -->
<!-- md:feature monitor-drift -->

Compares a current dataset (recent inputs or predictions) with a reference one (usually the training data), column by
column, and says whether it has drifted. It can stop the run, or what follows, when it has.

```yaml
drift:
  use: std/monitor.drift
  in: { reference: training.dataset, current: recent.dataset }
  with:
    columns: [age, plan, monthly_spend]
    numeric: psi
    categorical: psi
    thresholds: { warn: 0.1, alert: 0.25 }
    on_alert: fail
```

| Port | Kind | |
|---|---|---|
| `reference` (in) | dataset | what the data should look like |
| `current` (in) | dataset | the data to check |
| `drift` (out) | metrics | `metrics.json` and `drift.json` |

## `with:`

| Field | Default | Description |
|---|---|---|
| `columns` | every column in both datasets | columns to compare; list them to leave out ids and timestamps |
| `numeric` | `psi` | `psi` or `ks`, for numbers, dates and timestamps |
| `categorical` | `psi` | `psi` or `chi2`, for strings and booleans |
| `bins` | `10` | how many groups PSI splits a numeric column into (2 to 1000) |
| `thresholds` | per method, below | `{ warn, alert }` |
| `on_alert` | `continue` | `continue`: only report. `fail`: the run fails. `skip`: the blocks that need `drift` are skipped and the run exits `0` |

## Status

Each column is `ok`, `warn` or `alert`, and the overall status is the worst one.

| Method | Compared with the thresholds | `warn` | `alert` | Default `warn` / `alert` |
|---|---|---|---|---|
| `psi` | the PSI value | value ≥ `warn` | value ≥ `alert` | `0.1` / `0.25` |
| `ks`, `chi2` | the p-value | p < `warn` | p < `alert` | `0.05` / `0.01` |

The two scales go in opposite directions, so `thresholds` is accepted only when both methods are `psi`, or when they
are `ks` and `chi2`. Set both fields in that case, even if the data has columns of one type only.

With many rows, `ks` and `chi2` flag even tiny differences: prefer `psi` for large datasets.

## Output

`metrics.json` holds numbers only, so it shows up with the other metrics of a run. `status` is `0` (ok), `1` (warn) or
`2` (alert).

```json
{ "status": 2, "columns_warn": 0, "columns_alert": 1, "age.psi": 0.62, "plan.psi": 0.004 }
```

`drift.json` has the detail per column. Neither file contains data values.

```json
{
  "v": 1,
  "status": "alert",
  "columns": {
    "age": { "method": "ks", "statistic": 0.41, "p_value": 0.00001, "status": "alert" },
    "plan": { "method": "chi2", "statistic": 1.9, "p_value": 0.38, "status": "ok" }
  }
}
```

With `on_alert: fail` the error names the columns in alert (e.g. `drift.age`).

## How columns are compared

- Groups come from `reference` only: quantiles for numbers (one group per value when there are at most `bins` distinct
  values), the reference categories for strings and booleans. Values never seen in `reference` form their own group
  where there is one group per value.
- Empty groups count as a share of `0.0001` in PSI.
- Nulls and `NaN` are a group of their own for `psi` and `chi2`. `ks` ignores them.

## Notes

- Both datasets are loaded in memory.
- A column missing from a dataset, or with different kinds of type in the two, is an error.
- A failed or skipped check is not cached.
