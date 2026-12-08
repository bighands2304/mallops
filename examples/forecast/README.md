# Daily Temperature Forecast Example

End-to-end pure Rust time-series forecasting pipeline using `std/preprocess.tabular` time-series
steps (`lag` and `window`), `std/train.smartcore` (`linear_regression`), `std/package`, and
`std/predict.forecast` on a synthetic 60-day daily temperature series (`data/temperatures.csv`).

## Pipeline

| Node | Block | What it does |
|---|---|---|
| `raw` | `std/ingest.csv` | Loads `data/temperatures.csv` (60 consecutive daily rows, `date: date32`, `temp: float64`). |
| `features` | `std/preprocess.tabular` | Builds past-only `temp_lag1`, `temp_lag2`, `temp_lag7`, and 7-day rolling `temp_mean7` ordered by `date`, splits chronologically (`split.by: date`), drops `date` with `select`, and imputes the initial 7 warm-up rows with `mean`. |
| `model` | `std/train.smartcore` | Trains a linear regression model (`smartcore-linear`) on `features.train`. |
| `package` | `std/package` | Bundles the model and fitted preprocessing transform (`transform.json`) into a self-contained package. |
| `forecast` | `std/predict.forecast` | Forecasts the next 7 days (`horizon: 7`, `step_size: 1d`) recursively from `raw.dataset`. |

## Run

No Python installation is required:

```bash
cd examples/forecast
mallops validate
mallops run
```

A second `mallops run` hits the cache for all 5 blocks (`0 executed, 5 cached`).

## Output

`forecast.forecast` is a Parquet `dataset` artifact (`metadata.role: "forecast"`,
`metadata.rows: 7`, `metadata.horizon: 7`) with columns:

- `date` (`date32`): `2025-03-02` through `2025-03-08`
- `step` (`int64`): `1` through `7`
- `prediction` (`float64`): predicted daily temperature

In a recurring production pipeline, wire `forecast.history` from a separate ingest + validate
branch (`std/ingest.*` → `std/validate.tabular` → `std/predict.forecast`) holding at least the
last `required_rows` observations (7 days here; longer history is accepted).
