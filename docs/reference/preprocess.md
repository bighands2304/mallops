# `std/preprocess.tabular`

<!-- md:feature preprocess-tabular -->

Turns a dataset into training features: splits it into train/test (and validation), and fits transformations
(imputation, scaling, encoding) **on the train part only**. The fitted transformations are saved as a `transform`
artifact, so packages, batch predictions and `mallops serve` apply exactly the same preprocessing to new data.

```yaml
features:
  use: std/preprocess.tabular
  in: { data: validate.data }
  with:
    target: churned
    steps:
      - select: { columns: [tenure_months, monthly_charges, support_calls, contract] }
      - split: { test: 0.25, seed: 42 }
      - scale: { method: standard }
      - encode: { method: one_hot }
```

| `with:` | Description |
|---|---|
| `target` | the column to predict: always kept, never transformed |
| `steps` | list of steps, applied in order; exactly one `split` |

| Port | Kind | |
|---|---|---|
| `data` (in) | dataset (Parquet) | |
| `train`, `test` (out) | features (Parquet) | |
| `validation` (out) | features (Parquet) | only with `split.validation` |
| `transform` (out) | transform (`transform.json`) | for [`std/package`](package.md) |

Version `0.2.0` <!-- md:changed 0.2.0 --> (was `0.1.0`: v0.1 cache entries are recomputed once).

## Steps at a glance

| Step | Where | What it does |
|---|---|---|
| [`select`](#select) | anywhere | keep some columns |
| [`filter`](#filter) | anywhere | keep some rows (training only) |
| [`lag`](#lag) <!-- md:since 0.2.0 --> | before `split` | value from k rows back |
| [`window`](#window) <!-- md:since 0.2.0 --> | before `split` | rolling mean/min/max/sum/std of past rows |
| [`diff`](#diff) <!-- md:since 0.2.0 --> | before `split` | difference with past rows |
| [`calendar`](#calendar) <!-- md:since 0.2.0 --> | anywhere | hour, weekday, month… from a date |
| [`split`](#split) | exactly once | train / validation / test |
| [`impute`](#impute) | after `split` | fill missing values |
| [`scale`](#scale) | after `split` | standardize or min-max |
| [`encode`](#encode) | after `split` | categories to numbers |

!!! warning "Why the order matters"
    `impute`, `scale` and `encode` learn from the data (means, ranges, categories). After `split` they learn from the
    train part only, so the test score is honest. Putting them before `split` is an error.
    `lag`, `window` and `diff` read past rows, so they go **before** `split`, and the split must be by time
    (`split.by`): otherwise a train row could see a test value.

**Column types:** `bool`, `int64`, `float64`, `string`, `date32`, `timestamp`. Drop other columns with a `select` first.
`timestamp` columns <!-- md:since 0.2.0 --> are skipped by `impute`, `scale` and `encode`, and training refuses them:
turn them into numbers with `calendar` and drop the raw column.

## `select`

Keeps the listed columns, in that order. The target is always kept.

```yaml
- select: { columns: [tenure_months, monthly_charges, contract] }
```

## `filter`

Keeps the rows that match. Used only while training: it is not applied to new data at prediction time.

```yaml
- filter: { column: tenure_months, op: ge, value: 0 }
- filter: { column: signed_up_at, op: ge, value: "2024-01-01T00:00:00Z" }
- filter: { column: contract, op: not_null }
```

`op`: `eq`, `ne`, `lt`, `le`, `gt`, `ge` (need `value`), `is_null`, `not_null`. Nulls never match a comparison.
Works on `int64`, `float64`, `string`, `bool` and `timestamp` <!-- md:since 0.2.0 --> (RFC 3339 text, read as UTC if it has no offset).

## `split`

```yaml
- split: { test: 0.2, validation: 0.1, seed: 42 }   # random
- split: { test: 0.2, by: day }                     # by time: oldest rows to train
```

| Field | Description |
|---|---|
| `test` | fraction of rows for test, between 0 and 1 |
| `validation` | optional fraction for validation (`test + validation < 1`) |
| `seed` | shuffle seed: required for a random split, not allowed with `by` |
| `by` <!-- md:since 0.2.0 --> | time column (`int64`, `float64`, `date32`, `timestamp`, no nulls): train gets the oldest rows, then validation, then test |

The split is reproducible: same data and seed give the same rows. Adding `validation` does not change the test rows.
With `by`, rows with the same time value never end up on both sides of a boundary.

## `lag`

<!-- md:since 0.2.0 -->

```yaml
- lag: { column: temp, lags: [1, 2, 7], order_by: day, group_by: [station] }   # temp_lag1, temp_lag2, temp_lag7
```

Adds the value of `column` from `k` rows earlier in the same series. `order_by` sets the time order; `group_by`
(optional) makes one series per key, e.g. per station.

## `window`

<!-- md:since 0.2.0 -->

```yaml
- window: { column: temp, size: 7, aggs: [mean, std], order_by: day, group_by: [station] }   # temp_mean7, temp_std7
```

Aggregates over the `size` rows **before** the current one (never the current row, so it can read the target).
`aggs`: `mean`, `min`, `max`, `sum`, `std` (sample standard deviation; needs `size ≥ 2`).

## `diff`

<!-- md:since 0.2.0 -->

```yaml
- diff: { column: temp, periods: [1], order_by: day, group_by: [station] }   # temp_diff1
```

`<column>_diff<p>` = `x[t-1] - x[t-1-p]`. With `order: 2`, `<column>_diff<p>_o2` = `x[t-1] - 2·x[t-1-p] + x[t-1-2p]`.

**For all three:** rows without enough history get null (fill them with `impute` or drop them). A series must not have
two rows with the same `order_by` value (often a missing `group_by`). At prediction time, send the past rows of each
series followed by the rows to predict (target `null`); see also [`std/predict.forecast`](predict-forecast.md).

## `calendar`

<!-- md:since 0.2.0 -->

```yaml
- calendar: { column: ts, parts: [hour, weekday], cyclic: true, drop_source: true }
```

Adds `int64` columns `<column>_<part>` from a `timestamp` or `date32` column, computed in UTC.

| Part | Values |
|---|---|
| `hour` | 0–23 (timestamps only) |
| `weekday` | 0 = Monday … 6 = Sunday |
| `day` | 1–31 |
| `month` | 1–12 |
| `day_of_year` | 1–366 |

- `cyclic: true` also adds `<column>_<part>_sin` and `_cos`, so that hour 23 is close to hour 0.
- `drop_source: true` removes the source column afterwards.
- To one-hot a part, list it explicitly: `encode: { method: one_hot, columns: [ts_weekday] }`.

## `impute`

```yaml
- impute: { strategy: median }                                     # all numeric columns
- impute: { strategy: constant, value: unknown, columns: [contract] }
```

`strategy`: `mean`, `median` (numeric columns) or `constant` (needs `value`). By default it applies to every
numeric column, or every text column for a text constant. Integer columns filled with a non-integer become `float64`.

## `scale`

```yaml
- scale: { method: standard }   # or minmax
```

`standard`: `(x - mean) / std`; `minmax`: `(x - min) / (max - min)`, both learned on train. Applies to every numeric
column by default (`columns:` to choose). A column constant on train becomes `0.0`.

## `encode`

```yaml
- encode: { method: one_hot }   # or ordinal
```

| Method | Result | Unknown value or null |
|---|---|---|
| `ordinal` | one integer column (`0..k-1`, categories sorted) | `-1` |
| `one_hot` | one `0.0`/`1.0` column per category, named `<col>=<category>` | all `0.0` |

Applies to every text column by default. `int64` columns <!-- md:since 0.2.0 --> can be encoded when listed in `columns:`.
`one_hot` refuses to build more than 2^27 cells (rows × categories, about 1 GiB): use `ordinal` or fewer columns.

## Examples

Time series, next-day temperature per station:

```yaml
target: temp
steps:
  - lag: { column: temp, lags: [1, 2, 7], order_by: day, group_by: [station] }
  - window: { column: temp, size: 7, aggs: [mean, std], order_by: day, group_by: [station] }
  - diff: { column: temp, periods: [1], order_by: day, group_by: [station] }
  - split: { test: 0.2, by: day }
  - select: { columns: [temp_lag1, temp_lag2, temp_lag7, temp_mean7, temp_std7, temp_diff1] }
  - impute: { strategy: mean }
```

Hourly load with calendar features:

```yaml
target: load
steps:
  - lag: { column: load, lags: [1, 24], order_by: ts, group_by: [site] }
  - split: { test: 0.2, by: ts }
  - calendar: { column: ts, parts: [hour, weekday], cyclic: true, drop_source: true }
  - select: { columns: [load_lag1, load_lag24, ts_hour_sin, ts_hour_cos, ts_weekday] }
  - encode: { method: one_hot, columns: [ts_weekday] }
```

## The `transform` artifact

`transform.json` records the input columns and every step to replay (`select`, `lag`, `window`, `diff`,
`calendar`, `impute`, `scale`, `encode`) with its learned values:

```json
{
  "v": 1,
  "target": "churned",
  "input": [{ "name": "tenure_months", "type": "int64" }, { "name": "contract", "type": "string" }, { "name": "churned", "type": "int64" }],
  "steps": [
    { "scale": { "params": { "tenure_months": { "offset": 24.0, "scale": 12.0 } } } },
    { "one_hot": { "categories": { "contract": ["month", "year"] } } }
  ]
}
```

When it is applied to new data, the target column is optional, extra columns are ignored, and a missing column or
wrong type is an error. `filter` and `split` are not replayed. Files written by v0.1 still load.

## Errors

Configuration mistakes (unknown keys, steps in the wrong place, no `split`, a missing `seed`, `${secret:…}` in `with:`)
are reported by `mallops validate`. Data problems are reported at run time, for example: a missing column, an
unsupported type, an empty train or test part, values that are not finite, or a generated column name that already exists.
