---
since: 0.2.0
---

# `std/predict.forecast`

<!-- md:feature predict-forecast --> <!-- md:experimental -->

Batch multi-step forecasting block inside the DAG. Takes a self-contained
[`std/package`](package.md) trained with time-series preprocessing steps (`lag`, `window`, `diff`)
and a raw Parquet `history` `dataset` of recent observations, and forecasts the next `horizon`
periods recursively using the same bundled `FittedTransform` and `Predictor`. Behind the optional
`predict-forecast` Cargo feature of `mallops-std`
(`predict-forecast = ["predict-batch", "preprocess-tabular"]`, not in `default`, no new crate
dependency — enabling it also enables [`std/predict.batch`](predict-batch.md); enabled in
`mallops-cli`).
See [SPEC FR-SRV-6](../SPEC.md#310-model-serving).

Unlike [`std/predict.batch`](predict-batch.md) (which scores each row independently),
`std/predict.forecast` uses the recent history window to rebuild lag/window/diff features without
train/serve skew and feeds each step's prediction back as the target for the next step.

```yaml
blocks:
  recent:
    use: std/ingest.csv
    with:
      path: data/temperatures.csv
      schema:
        - { name: date, type: date32 }
        - { name: temp, type: float64 }

  validate:
    use: std/validate.tabular
    in: { data: recent.dataset }
    with:
      min_rows: 7
      schema:
        - { name: date, type: date32 }
        - { name: temp, type: float64 }
      checks:
        date: { unique: true, max_null_fraction: 0.0 }
        temp: { max_null_fraction: 0.0 }

  forecast:
    use: std/predict.forecast
    in:
      package: package.package
      history: validate.data
    with:
      horizon: 7
      step_size: 1d
```

See `examples/forecast/mallops.yaml` for a complete end-to-end daily temperature forecasting
pipeline.

## Configuration (`with:`)

Unknown fields are rejected (`deny_unknown_fields`). `validate_config` uses the same parser as
`run`, so `mallops validate` catches configuration errors before execution.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `horizon` | integer (`1..=10000`) | required | Number of future steps (`H`) to forecast per series. |
| `step_size` | positive integer or duration string | required | Step used to advance `order_by` at each forecast period: positive integer (`> 0`) for `int64`, `"<n>d"` for `date32`, or `"<n><unit>"` with `unit` in `s`, `min`, `h`, `d` for `timestamp` (`n >= 1`). |

- **`order_by` and `group_by` are not configured in `with:`** — they are read directly from the
  time-series steps (`lag`, `window`, `diff`) of the package's bundled `FittedTransform`, avoiding
  train/forecast mismatches.
- **`strategy` is not configurable in v1** — only recursive forecasting is implemented.

Validation rules (`validate_config`):

- Unknown fields anywhere in `with:` are rejected (`deny_unknown_fields`).
- `horizon` outside `1..=10000` is rejected (`Error::Config`).
- `step_size` shape is checked at validation time: must be a positive integer (`> 0`) or a string
  matching `<n><unit>` with `n >= 1` and `unit` in `s | min | h | d` (`Error::Config`). Variable-length
  calendar units (months, years) are rejected. Compatibility between `step_size` and the actual
  Arrow type of `order_by` is checked at runtime.
- Strings containing `${secret:` anywhere in the config are rejected (`Error::Config`, as in
  [`std/predict.batch`](predict-batch.md) and [`std/validate.tabular`](validate.md)).

## Ports

`version: "0.1.0"`, `Stage::Deploy`:

- **Block ID:** `std/predict.forecast`
- **Inputs:**
  - `package` (required): `kind: package`, `format: dir` (produced by [`std/package`](package.md);
    must bundle a `transform.json` containing at least one `lag`, `window`, or `diff` step).
  - `history` (required): `kind: dataset`, `format: parquet` — raw dataset of recent observations
    (at least `required_rows` rows per series; longer history is accepted).
- **Output:**
  - `forecast`: `kind: dataset`, `format: parquet`.

## Execution and input data rules

- **Package loading and trust policy:** `package` is verified and materialized into `package/`
  inside `ctx.workdir()` via [`Package::load`](package.md#loading-packages-mallops_stdpackage)
  (calling `store.verify` before fetching and validating `package.json`). The predictor is resolved
  via `predictors.get(flavor, true)` so trusted pipeline definitions allow code-executing flavors
  during batch runs ([SPEC §4.1](../SPEC.md#41-trust-model)). Without any `predict-*` feature
  enabled in `mallops-std`, the block fails at runtime with `Error::Config` (no predictor for
  flavor).
- **Transform series plan (`FittedTransform`):**
  - The package **must** bundle a `transform.json` with at least one time-series step (`lag`,
    `window`, or `diff`); otherwise execution fails with `Error::Runtime`
    (`"predict.forecast needs a package trained with lag/window/diff steps"`).
  - All time-series steps in the transform must share the same `order_by` and `group_by` keys, and
    every time-series step must read `column == target`. Any mismatch fails with `Error::Runtime`.
  - **No exogenous regressors:** every column in the transform's `input` schema must be `target`,
    `order_by`, or one of `group_by`. Extra input columns whose future values are unknown fail with
    `Error::Runtime` naming those columns and suggesting a `select: { columns: [target, order_by, group_by…] }`
    step before the first time-series step.
  - **Reserved names:** `order_by` and `group_by` columns cannot be named `step` or `prediction`
    (output columns); the block fails with `Error::Runtime` asking to rename them.
  - **Target type:** `target` must be `float64` (regression only). An `int64` target fails with
    `Error::Runtime` instructing to cast the target to `float64` at ingest.
  - **`order_by` type and `step_size`:** `order_by` must be `int64` (paired with an integer
    `step_size`), `date32` (paired with `"<n>d"`), or `timestamp` (`Timestamp(Millisecond, UTC)`,
    paired with `"<n>{s,min,h,d}"`). Other `order_by` types, mismatched `step_size` kinds, or a
    `step_size` that overflows a timestamp fail with `Error::Config`. Advancing `order_by` at each
    step uses checked arithmetic (`checked_add`), failing with `Error::Runtime` on overflow.
- **History requirements and continuity:**
  - `history` is fetched into `history/` inside `ctx.workdir()` and loaded into memory via the
    shared Parquet reader.
  - The minimum required rows per series (`required_rows`) is the maximum across all time-series
    steps of:
    - `lag`: `max(lags)`
    - `window`: `size`
    - `diff`: `order * max(periods) + 1`
  - Any series with fewer than `required_rows` rows fails with `Error::Runtime` naming the group,
    required rows, and present rows.
  - **Longer history is accepted:** if `history` contains more than `required_rows` rows per
    series, all rows are kept (time-series steps only look backward).
  - **No gaps:** within the last `required_rows` rows of each series, consecutive `order_by` values
    must differ by exactly `step_size`; any gap fails with `Error::Runtime` reporting the two
    consecutive values (no implicit fill rule).
  - **No duplicates or nulls:** duplicate `order_by` values within a series, nulls in `order_by` or
    `group_by`, or null `target` values in `history` fail with `Error::Runtime`.
- **Recursive forecasting loop:**
  - For each step `1..=horizon`:
    1. Appends one future row per series with `order_by = prev_order_by + step_size` and
       `target = null`.
    2. Replays `FittedTransform::apply_batch` on the accumulated `history + future rows`, producing
       the exact same feature values as training (no train/serve skew).
    3. Encodes the feature rows for the newly appended step and evaluates them in a single
       `LoadedPredictor::predict_batch` call across all groups.
    4. Validates that every prediction is a finite JSON number (`NaN`, `±inf`, or non-numeric
       values fail with `Error::Runtime` naming the step and group).
    5. Writes the predictions back as `target` on the new rows before advancing to the next step.
- **Blocking work and cancellation:** synchronous Parquet reading, transform replay, row encoding,
  output array construction, and Parquet writing run on `tokio::task::spawn_blocking`.
  `ctx.cancel()` is checked at run start, after fetching `history`, and at every forecast step; an
  in-flight `predict_batch` call is not interrupted.

## Data collection pattern (`ingest → validate → predict.forecast`)

`std/predict.forecast` keeps no state between runs (artifacts are immutable). In a recurring
forecasting pipeline, `history` comes from an ingest block ([`std/ingest.csv`](ingest.md),
[`std/ingest.parquet`](ingest.md), or a database/stream ingest block in FR-ING-3) that reads the
recent observations:

1. **`std/ingest.*`** reads the file or table containing at least the last `required_rows` periods
   per series (longer files are fine — no `tail: N` or `since:` ingest option is needed in v1).
2. **`std/validate.tabular`** checks schema, minimum row count, non-null targets, and `order_by`
   uniqueness before inference.
3. **`std/predict.forecast`** consumes `validate.data` as `history` together with `package.package`
   and writes the next `horizon` periods.

## Output (`data.parquet`) and manifest

The output artifact payload is a single uncompressed Parquet file, `data.parquet`
(`created_by: "mallops-std"`), sorted by group (`group_by`, if any) and `step`, with columns in the
following fixed order:

1. **`group_by…`** (optional): the series grouping columns from the transform, in declared order
   and with their original Arrow types (omitted when the transform has no `group_by`).
2. **`order_by`**: future time coordinates (`last_order_by + 1·step_size` through
   `last_order_by + horizon·step_size`), preserving the input `order_by` Arrow type (`Int64`,
   `Date32`, or `Timestamp(Millisecond, UTC)`).
3. **`step`** (`Int64`): 1-based forecast horizon index (`1..=horizon`).
4. **`prediction`** (`Float64`): predicted target value for that series and step.

Output manifest fields:

- `kind`: `dataset` — follows the `std/predict.*` convention ([SPEC §6](../SPEC.md#6-artifact-contract)):
  no separate `predictions` `ArtifactKind` exists, so downstream blocks that require forecasts
  check `metadata.role` at runtime (`Error::Config`), while general dataset blocks such as
  [`std/validate.tabular`](validate.md) consume it directly.
- `format`: `parquet`
- `flavor`: none (omitted; `flavor` selects a predictor and lives on the parent `package` artifact)
- `metadata`:
  - `role`: `"forecast"`
  - `rows`: total number of output rows (`groups * horizon`)
  - `horizon`: configured `with.horizon`
  - No `flavor`, package ID, timestamps, run IDs, or block-written `parents` (the runtime injects
    `parents` pointing to `package` and `history` on commit).

## Cache

`CachePolicy::Deterministic { extra_hash: None }`.

- Same `package` and `history` inputs, config (`horizon`, `step_size`), node `seed:`, and block
  version hit the cache.
- **Predictor environment changes:** as in [`std/predict.batch`](predict-batch.md#cache), the cache
  key does not capture the external predictor runtime environment (e.g. Python or `scikit-learn`
  versions for `predict-external`). After changing the predictor environment, bump
  `BlockSpec.version`, run with `--no-cache` (or `cache: false` on the node), or clear the cache.

## Errors

| Situation | Error |
|---|---|
| Unknown field, `horizon` outside `1..=10000`, invalid `step_size` syntax or unit (including months/years), `${secret:` in config | `Error::Config` (in `mallops validate`, aggregated into `Error::Validation` under `blocks.<id>.with`) |
| Missing predictor for package `flavor` (including when no `predict-*` feature is enabled) | `Error::Config` |
| `Package::load`: missing package artifact or wrong kind/format | `Error::Config` |
| `Package::load`: store corruption or tampering detected by `store.verify(id)` | `Error::Store` |
| `Package::load`: invalid `package.json`, mismatched metadata, or missing bundled subdir | `Error::Runtime` |
| Package without a bundled `transform.json`, or transform without any `lag`/`window`/`diff` step | `Error::Runtime` |
| Time-series steps with differing `order_by`/`group_by` keys, or a time-series step whose `column != target` | `Error::Runtime` |
| Exogenous input columns in `transform.input` (outside `target`, `order_by`, `group_by`) | `Error::Runtime` (names the columns and suggests `select` before the first time-series step) |
| Target column is `int64` (instead of `float64`) or non-numeric | `Error::Runtime` (for `int64`, instructs to cast the target to `float64` at ingest) |
| Unsupported `order_by` Arrow type (not `int64`, `date32`, or `timestamp`), `step_size` incompatible with `order_by` type, or `step_size` overflowing a timestamp | `Error::Config` |
| `order_by + step_size` overflow while forecasting | `Error::Runtime` |
| `order_by` or `group_by` column named `step` or `prediction` (reserved output columns) | `Error::Runtime` |
| History has fewer than `required_rows` rows for a series | `Error::Runtime` (names the group, required rows, and present rows) |
| Gap in `order_by` within the last `required_rows` rows of a series (step `!= step_size`), duplicate `order_by`, null in `order_by`/`group_by`, or null `target` in `history` | `Error::Runtime` |
| Unreadable Parquet file, empty `history`, missing feature column, or unsupported Arrow feature column type | `Error::Runtime` |
| Predictor output shape mismatch, non-numeric prediction, or non-finite prediction (`NaN`, `±inf`) | `Error::Runtime` (names step and group for non-finite/non-numeric predictions) |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |

## Known limitations (v1)

- **Recursive strategy only:** v1 implements recursive multi-step forecasting (feeding each step's
  prediction back into the history). Direct multi-horizon forecasting (one model per step) is
  deferred.
- **No variable-length calendar steps:** `step_size` supports fixed steps only (`int64`, `<n>d` for
  `date32`, `<n>{s,min,h,d}` for `timestamp`); calendar months and years are not supported in v1.
- **No exogenous regressors:** all columns entering the transform must be `target`, `order_by`, or
  `group_by`, because future values of exogenous features are unknown. Future calendar features
  derived solely from `order_by` will work without changes.
- **Batch-only (no `/forecast` endpoint in `mallops serve`):** forecasting runs only inside the
  batch DAG in v0.2. Single-step online prediction via `POST /predict` on
  [`mallops serve`](serve.md) with history rows + a `target: null` row remains possible.
- **Point forecasts only:** probabilistic forecasts and prediction intervals are out of scope for
  v1.
- **In-memory `O(H · (N + H · G))` replay:** `history` is loaded in memory and
  `FittedTransform::apply_batch` is re-applied to the growing `history + forecasts` batch at each
  step (`H` = `horizon`, capped at `10_000`; `N` = history rows; `G` = number of series).
