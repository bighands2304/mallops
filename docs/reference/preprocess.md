# `std/preprocess.tabular`

<!-- md:feature preprocess-tabular -->

Tabular preprocessing block that applies an ordered sequence of steps to a Parquet `dataset`,
emitting feature splits (`train`, `test`, and optionally `validation`) plus a fitted, serializable
`transform` artifact (`transform.json`) for serving and batch inference. Enabled by default in
`mallops-std` (feature `preprocess-tabular`, also enabled in `mallops-cli`).
See [SPEC §3.3 Preprocessing (data → features)](../SPEC.md#33-preprocessing-data-features).

## Examples

Selecting features, splitting, scaling, and one-hot encoding (as in `examples/churn/mallops.yaml`):

```yaml
blocks:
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

Filtering rows, adding a `validation` split, and imputing missing values before scaling:

```yaml
blocks:
  features:
    use: std/preprocess.tabular
    in: { data: validate.data }
    with:
      target: churned
      steps:
        - filter: { column: tenure_months, op: ge, value: 0 }
        - select: { columns: [tenure_months, monthly_charges, support_calls, contract] }
        - split: { test: 0.2, validation: 0.1, seed: 42 }
        - impute: { strategy: median }
        - impute: { strategy: constant, value: unknown, columns: [contract] }
        - scale: { method: minmax }
        - encode: { method: ordinal }
```

Keeping only the rows from 2024 on, then dropping the timestamp before training:

```yaml
blocks:
  features:
    use: std/preprocess.tabular
    in: { data: validate.data }
    with:
      target: churned
      steps:
        - filter: { column: signed_up_at, op: ge, value: "2024-01-01T00:00:00Z" }
        - select: { columns: [tenure_months, monthly_charges] }
        - split: { test: 0.2, seed: 42 }
```

Next-day temperature per station from the last days (time-series steps, time-ordered split):

```yaml
blocks:
  features:
    use: std/preprocess.tabular
    in: { data: validate.data }
    with:
      target: temp
      steps:
        - lag: { column: temp, lags: [1, 2, 7], order_by: day, group_by: [station] }
        - window: { column: temp, size: 7, aggs: [mean, std], order_by: day, group_by: [station] }
        - diff: { column: temp, periods: [1], order_by: day, group_by: [station] }
        - split: { test: 0.2, by: day }
        - select: { columns: [temp_lag1, temp_lag2, temp_lag7, temp_mean7, temp_std7, temp_diff1] }
        - impute: { strategy: mean }
```

Calendar features of a timestamp (cyclic hour and weekday, one-hot weekday) for a series, with the raw
timestamp dropped:

```yaml
blocks:
  features:
    use: std/preprocess.tabular
    in: { data: validate.data }
    with:
      target: load
      steps:
        - lag: { column: load, lags: [1, 24], order_by: ts, group_by: [site] }
        - split: { test: 0.2, by: ts }
        - calendar: { column: ts, parts: [hour, weekday], cyclic: true, drop_source: true }
        - select: { columns: [load_lag1, load_lag24, ts_hour_sin, ts_hour_cos, ts_weekday] }
        - encode: { method: one_hot, columns: [ts_weekday] }
```

## Ports

`version: "0.2.0"` <!-- md:changed 0.2.0 --> (was `0.1.0`: the version is part of the cache key, so v0.1 cache entries are recomputed once), `Stage::Preprocess`, block ID `std/preprocess.tabular`:

| Direction | Port | Kind | Format | Condition | Notes |
|---|---|---|---|---|---|
| Input | `data` | `dataset` | `parquet` | required | Input Parquet dataset (`data.parquet`). |
| Output | `train` | `features` | `parquet` | always | Training split (`data.parquet`). Manifest carries `metadata.target` and `io_schema: { features, target }`. |
| Output | `test` | `features` | `parquet` | always | Test split (`data.parquet`). Same manifest metadata and `io_schema`. |
| Output | `validation` | `features` | `parquet` | when `split.validation` is set | Validation split (`data.parquet`), added dynamically via `resolve_ports`. |
| Output | `transform` | `transform` | `json` | always | Fitted pipeline (`transform.json`). Manifest carries `io_schema: { input, output }`. |

## Configuration (`with:`)

Unknown fields anywhere in `with:` or inside any step are rejected (`deny_unknown_fields`), as is
a `${secret:...}` reference anywhere in `with:`.
`validate_config` uses the same parser as `run`, so `mallops validate` catches configuration errors
before execution.

| Field | Type | Default | Description |
|---|---|---|---|
| `target` | non-empty string | required | Target column name. Always preserved by `select`, excluded from default column sets, never transformed, and recorded in `metadata.target`. |
| `steps` | list of step objects | required | Ordered preprocessing steps (`- <step>: { … }`). Must contain **exactly one** `split` step. |

!!! warning "No data leakage: stateful steps must come after `split`"
    Only stateless steps (`select`, `filter`, `calendar`) and time-series steps (`lag`, `window`,
    `diff`) may appear before `split`. Stateful steps (`impute`, `scale`, `encode`) **must** appear after
    `split` — they are always fitted exclusively on the `train` partition and then applied to
    `train`, `test`, and (if configured) `validation`. Placing a stateful step before `split`
    fails validation with `Error::Config`.

!!! warning "Time-series steps need a time-ordered split"
    `lag`, `window` and `diff` must appear **before** `split` (they read the whole history), and
    `split` must then use `by` (no shuffle): with a shuffled split a `train` row would carry a
    `test` target as a feature. Use the time column of the series (`order_by`) as `split.by`.
    Both rules fail validation with `Error::Config`.

!!! note "`calendar` may go before or after `split`"
    `calendar` is row-independent and not fitted, so it has no leakage risk: it is allowed before
    **or** after `split`, and it does **not** require `split.by`. Placed after `split` it is applied
    to every partition. Placed before, the raw timestamp is still among the features: drop it with
    `drop_source` or a later `select` (see [`calendar`](#calendar)).

### Supported column types

Columns present immediately before the first time-series or `calendar` step (or before `split` when
there is none; after the pre-split `select`/`filter` before it) and in the final output must use the
Arrow type subset: `bool`, `int64`, `float64`, `string`, `date32`, `timestamp` (`Timestamp(ms, "UTC")`).
Any other column type fails with `Error::Runtime` (use a `select` step before the first time-series
or `calendar` step, or `split`, to exclude unsupported columns).

<!-- md:since 0.2.0 --> `timestamp` columns pass through unchanged: the default column sets of `impute`, `scale` and
`encode` skip them, and naming one explicitly in `columns:` fails with `Error::Runtime`. `calendar`
reads them and `date32` columns and turns them into numeric features.

!!! warning "Timestamp columns do not reach training"
    `train.smartcore`, `evaluate`, `predict-batch` and `serve` reject `timestamp` columns with an
    explicit error: a raw timestamp is not a feature. Derive features with `calendar` and drop the
    timestamp with `drop_source` or a `select` step before training (it can still be used by an
    earlier `filter`).

## Steps

### `select`

Keeps only the listed feature columns in the declared order. `target` is always preserved (appended
at the end if not already in `columns`).

| Field | Type | Default | Description |
|---|---|---|---|
| `columns` | non-empty list of unique strings | required | Columns to keep. Unknown columns fail at runtime (`Error::Runtime`). |

### `filter`

Keeps rows matching a predicate. Null values never match comparison operators (`eq`, `ne`, `lt`,
`le`, `gt`, `ge`). `filter` is **not** recorded in `transform.json` and is not replayed at serving
time.

| Field | Type | Default | Description |
|---|---|---|---|
| `column` | string | required | Column to test. |
| `op` | `eq` \| `ne` \| `lt` \| `le` \| `gt` \| `ge` \| `is_null` \| `not_null` | required | Comparison or nullness operator. |
| `value` | number \| string \| `bool` | none | Required for comparison operators; forbidden for `is_null` and `not_null`. |

- Supported column types for comparisons: `int64` (accepts integer or float `value`, casting to
  `float64` when `value` is a float), `float64` (numeric), `string` (string), `bool` (`bool`), `timestamp` <!-- md:since 0.2.0 --> (RFC 3339 string, e.g. `"2024-01-01T00:00:00Z"`;
  an offset such as `+02:00` is converted to UTC, a naive value or a date-only value is read as UTC;
  sub-millisecond digits are truncated; an unparsable or non-string value fails with
  `Error::Runtime`). Other types (such as `date32`) fail with `Error::Runtime` on comparisons.
- If a post-split `filter` empties any partition (`train`, `test`, or `validation`), execution fails
  with `Error::Runtime`.

### `split`

Deterministically partitions rows into `train`, `test`, and optional `validation` splits. Must
appear **exactly once** in `steps`. `split` is **not** recorded in `transform.json`.

| Field | Type | Default | Description |
|---|---|---|---|
| `test` | `f64` in `(0, 1)` | required | Fraction of rows assigned to `test` (`floor(n * test)`). |
| `validation` | `f64` in `(0, 1)` | none | Optional fraction assigned to `validation` (`floor(n * validation)`), with `test + validation < 1`. Enables the `validation` output port. |
| `seed` | `u64` | required without `by`, forbidden with `by` | PRNG seed for the Fisher-Yates shuffle. |
| `by` | column name | none | Time-ordered split without shuffle: oldest values of `by` go to `train`, then `validation`, then `test`. |

!!! note "Deterministic split order"
    Without `by`, `split` uses an internal SplitMix64 PRNG and assigns `test` first, then
    `validation` (if set), then `train` (the remainder). Toggling `validation` with the same `seed`
    leaves the `test` partition unchanged. Each partition is sorted by original row index to
    preserve relative row order.

<!-- md:since 0.2.0 -->

!!! note "Time-ordered split (`by`)"
    Partition sizes use the same `floor` fractions. Rows tied on `by` at a boundary all go to the
    **later** partition, so every `train` value is strictly smaller than every `validation` value,
    and every `validation` value is strictly smaller than every `test` value. Row order inside each
    partition is the original one. `by` must be `int64`, `float64`, `date32` or `timestamp` and
    must not contain nulls or non-finite values. If ties leave a partition empty the block fails (the message mentions
    `ties`).

### `lag`

<!-- md:since 0.2.0 -->

Adds the value of `column` `k` rows back in the same series, for each `k` in `lags`.

| Field | Type | Default | Description |
|---|---|---|---|
| `column` | column name | required | Source column, any supported type (the output keeps it). May be the `target`. |
| `lags` | non-empty list of unique integers `>= 1` | required | One output column `<column>_lag<k>` per value. |
| `order_by` | column name | required | Time order of the series (must differ from `column`). |
| `group_by` | non-empty list of unique column names | none | One series per distinct key (must not contain `column` or `order_by`). |

### `window`

<!-- md:since 0.2.0 -->

Adds rolling aggregates of `column` over the `size` rows **before** the current one (`t-size`
… `t-1`): the current row is never used, so a window on the target does not leak it.

| Field | Type | Default | Description |
|---|---|---|---|
| `column` | `int64` or `float64` column | required | Source column. May be the `target`. |
| `size` | integer `>= 1` (`>= 2` with `std`) | required | Number of past rows in the window. |
| `aggs` | non-empty list of unique `mean` \| `min` \| `max` \| `sum` \| `std` | required | One `float64` output column `<column>_<agg><size>` per aggregate. `std` is the **sample** standard deviation (`N - 1`), unlike `scale: standard`, which uses the population one (`N`). |
| `order_by`, `group_by` | | | As in `lag`. |

The output is null while fewer than `size` past rows exist in the series, and when the window
contains a null.

### `diff`

<!-- md:since 0.2.0 -->

Adds differences of `column` ending at the previous row (`t-1`), for each period `p`.

| Field | Type | Default | Description |
|---|---|---|---|
| `column` | `int64` or `float64` column | required | Source column. May be the `target`. |
| `periods` | non-empty list of unique integers `>= 1` | required | One `float64` output column per value. |
| `order` | `1` \| `2` | `1` | `1`: `<column>_diff<p>` = `x[t-1] - x[t-1-p]` (rate). `2`: `<column>_diff<p>_o2` = `x[t-1] - 2·x[t-1-p] + x[t-1-2p]` (acceleration); only the requested order is emitted. |
| `order_by`, `group_by` | | | As in `lag`. |

The output is null without enough history or when a value involved is null.

!!! note "How the time-series steps work"
    - Rows are ordered by `(group_by, order_by)` for the computation only: the row order of the
      batch never changes, results are written back at each row's position. Rows without enough
      history in their series get null (drop or impute them in later steps).
    - A null in `order_by` or `group_by`, two rows with the same `order_by` value in one series
      (often a forgotten `group_by`), or an output name already in the schema fail with
      `Error::Runtime`.
    - The steps are not fitted: they are stored as configured in `transform.json` and replayed on
      any batch. `order_by` and `group_by` stay among the features unless a `select` after `split`
      drops them (a `timestamp` must be dropped before training).
    - A `filter` before a time-series step is not replayed: in training the lags skip the filtered
      rows, at inference they do not. Filter after the time-series steps when possible.

!!! warning "Serving needs history rows"
    At inference the steps need the past rows of each series, not one row: send the history rows
    (with the `target` set when a step reads it) followed by the rows to predict (`target: null`).
    A step whose source is the target fails with an explicit `Error::Runtime` when the target is
    missing from the input. Keeping that history inside `mallops serve` is tracked in
    [#85](https://github.com/bighands2304/mallops/issues/85).

### `calendar`

<!-- md:since 0.2.0 -->

Derives calendar features from a `timestamp` or `date32` column. Not fitted: each row is computed on
its own, in **UTC** (no time zones, no holidays).

| Field | Type | Default | Description |
|---|---|---|---|
| `column` | `timestamp` or `date32` column | required | Source column (not the `target`). |
| `parts` | non-empty list of unique `hour` \| `weekday` \| `day` \| `month` \| `day_of_year` | required | One `int64` output column `<column>_<part>` per part, appended at the end in `parts` order. |
| `cyclic` | `bool` | `false` | Also emits two `float64` columns per part, `<column>_<part>_sin` and `<column>_<part>_cos`. |
| `drop_source` | `bool` | `false` | Removes `column` after deriving it, **for all following steps** (later steps that name it fail at runtime). |

Parts and ranges:

| Part | Range | Cyclic base | Cyclic period |
|---|---|---|---|
| `hour` | 0–23 (`date32`: not allowed) | 0 | 24 |
| `weekday` | 0–6, **Monday = 0** … Sunday = 6 | 0 | 7 |
| `day` | 1–31 | 1 | days in that month (28–31) |
| `month` | 1–12 | 1 | 12 |
| `day_of_year` | 1–366 | 1 | days in that year (365 or 366) |

- Cyclic encoding: with value `v`, `base` and `period` from the table, `<column>_<part>_sin` =
  `sin(2π·(v - base) / period)` and `<column>_<part>_cos` = `cos(2π·(v - base) / period)`. Hour 23
  and hour 0 end up close together (hour 0 is `sin = 0`, `cos = 1`), which the plain integer does
  not offer to distance-based models.
- A null in `column` gives null in every generated column.
- A generated name already present in the schema fails with `Error::Runtime` (no silent overwrite).
- A raw timestamp is not a feature (training rejects it): with `calendar` before `split`, use
  `drop_source: true` or a `select` after `split`. With series steps and `split.by <timestamp>`,
  put `calendar` after `split`, or use `select` to drop the timestamp.
- The generated columns are ordinary `int64` / `float64` columns: later `scale` steps and `encode`
  with explicit `columns` can target them (e.g. one-hot of `<column>_weekday`).
- In `std/predict.forecast` a `calendar` on the series' `order_by` works unchanged: the future rows
  carry the `order_by` value and the replay derives the features. A `calendar` on any other
  timestamp is an exogenous input, which `predict.forecast` rejects.

### `impute`

Replaces null values with statistics or constants fitted on `train`. Must appear after `split`.

| Field | Type | Default | Description |
|---|---|---|---|
| `strategy` | `mean` \| `median` \| `constant` | required | Imputation strategy. |
| `value` | number \| string | none | Fill value. Required when `strategy: constant`; forbidden for `mean` and `median`. |
| `columns` | list of strings | auto | Columns to impute. Defaults to all non-target numeric (`int64`, `float64`) columns, or all non-target `string` columns when `strategy: constant` with a string `value`. |

- Output columns are non-nullable. `int64` columns remain `int64` when filled with an exact integer
  constant, and are promoted to `float64` otherwise (e.g. `mean`, `median`, or float constant).
- Explicitly listing `target` in `columns`, non-finite values (`NaN`, `±inf`), all-null numeric
  columns under `mean`/`median`, or type mismatches fail with `Error::Runtime`.

### `scale`

Applies affine scaling `x' = (x - offset) / scale` fitted on `train`. Must appear after `split`.

| Field | Type | Default | Description |
|---|---|---|---|
| `method` | `standard` \| `minmax` | required | `standard`: z-score using `train` mean and population standard deviation (`N`). `minmax`: `(x - min) / (max - min)` using `train` min and max. |
| `columns` | list of strings | all non-target numeric (`int64`, `float64`) | Columns to scale. |

- Output columns have type `float64` (nulls are preserved).
- When `scale == 0.0` (a constant column on `train`), non-null values map to `0.0`.
- All-null columns, non-finite values (`NaN`, `±inf`), and `f64` range overflows fail with
  `Error::Runtime`.

### `encode`

Encodes `string` columns (or, when listed explicitly in `columns`, `int64` columns <!-- md:since 0.2.0 -->) using
categories discovered on `train` (sorted lexicographically). Must appear after `split`.

| Field | Type | Default | Description |
|---|---|---|---|
| `method` | `ordinal` \| `one_hot` | required | `ordinal`: replaces `<col>` with non-nullable `int64` category indices (`0..k-1`); unseen values and nulls map to `-1`. `one_hot`: replaces `<col>` with one non-nullable `float64` column `<col>=<category>` per category (`1.0` / `0.0`); unseen values and nulls produce all `0.0`. |
| `columns` | list of strings | all non-target `string` columns | Columns to encode. An explicit `int64` column (e.g. `<col>_weekday` from `calendar`) is cast to its decimal string first, so its categories are `"0"`, `"1"`, …, sorted as strings (`"0"`, `"1"`, `"10"`, `"2"`, …): use `one_hot` for hours and days. The default set never includes `int64` columns. |

- Under `one_hot`, if a generated `<col>=<category>` column name collides with an existing column or
  another generated column, execution fails with `Error::Runtime`.
- `one_hot` builds a dense `float64` matrix: fit fails with `Error::Runtime` when training rows × total
  categories exceeds 2^27 cells (about 1 GiB). Use `method: ordinal` or restrict `columns`.

## Fitted transform (`transform.json`)

The `transform` output is a single compact, deterministic JSON file (`v: 1`):

```json
{
  "v": 1,
  "target": "churned",
  "input": [
    { "name": "tenure_months", "type": "int64" },
    { "name": "monthly_charges", "type": "float64" },
    { "name": "support_calls", "type": "int64" },
    { "name": "contract", "type": "string" },
    { "name": "churned", "type": "int64" }
  ],
  "steps": [
    { "select": { "columns": ["tenure_months", "monthly_charges", "support_calls", "contract", "churned"] } },
    { "scale": { "params": { "monthly_charges": { "offset": 65.0, "scale": 20.0 } } } },
    { "one_hot": { "categories": { "contract": ["month", "year"] } } }
  ]
}
```

- `input` captures the schema immediately before the first time-series step or the first `calendar`
  step before `split`, or before `split` when there is none (after the pre-split `select` and `filter` before it), so it never
  contains the generated `_lag` / `_<agg>` / `_diff` / `_<part>` columns but does contain the raw
  timestamp read by `calendar`.
- `steps` replays `lag`, `window`, `diff`, `calendar` (as configured), `select`, `impute`, `scale`, and
  `encode` (`ordinal` / `one_hot`) in order. `filter` and `split` are never replayed. The new
  steps are additive: the format stays `v: 1` and files written by `0.1.0` still load.
- Reloaded by [`std/package`](package.md), [`std/predict.batch`](predict-batch.md), and
  [`mallops serve`](serve.md): at inference time, the `target` column is optional, extra input
  columns are ignored, and missing non-target columns or type mismatches fail with `Error::Runtime`.

## Cache

`CachePolicy::Deterministic { extra_hash: None }`.

- Same input `data` artifact, config (including `split.seed` / `split.by`), node `seed:`, and block version
  (`0.2.0`) hit the cache.
- Output Parquet files are uncompressed (`created_by: "mallops-std"`) and `transform.json` uses
  deterministic field and `BTreeMap` key ordering, so identical inputs always produce identical
  bytes.

## Errors

| Situation | Error |
|---|---|
| Unknown field in `with:` or any step, `${secret:...}` anywhere in `with:`, or empty `target` | `Error::Config` (caught by `mallops validate`) |
| Missing or duplicate `split`, `split.seed` together with `split.by` or missing without it, or `split.test`/`split.validation` outside `(0, 1)` or `test + validation >= 1` | `Error::Config` (caught by `mallops validate`) |
| Stateful step (`impute`, `scale`, `encode`) placed before `split` | `Error::Config` (caught by `mallops validate`) |
| `lag`, `window` or `diff` after `split`, or with a `split` without `by`; empty, zero or duplicate `lags`/`periods`/`aggs`; `size` below 1 (2 with `std`); `order` not 1 or 2; empty `column`/`order_by`; `column` equal to `order_by` or `group_by` (empty, with duplicates, or containing either) | `Error::Config` (caught by `mallops validate`) |
| Empty or duplicate `select.columns`, or invalid `filter.value`/`impute.value` combination | `Error::Config` (caught by `mallops validate`) |
| Unreadable or corrupted input Parquet file | `Error::Runtime` |
| `target` column missing from input dataset | `Error::Runtime` |
| Unsupported Arrow column type (outside `bool`, `int64`, `float64`, `string`, `date32`, `timestamp`) | `Error::Runtime` |
| `split.by` column missing, containing nulls or of another type (e.g. string) | `Error::Runtime` |
| Empty dataset or 0-row partition after `split` or post-split `filter` | `Error::Runtime` |
| Unknown column name in a step, or explicitly naming `target` in `impute`, `scale`, or `encode` | `Error::Runtime` |
| Incompatible column type or value in `filter`, `impute`, `scale`, or `encode` | `Error::Runtime` |
| All-null column in `impute` (`mean`/`median`) or `scale`; non-finite numeric values (`NaN`, `±inf`) or `f64` range overflow | `Error::Runtime` |
| Generated `one_hot` column name (`<col>=<category>`) collides with an existing or generated column | `Error::Runtime` |
| `one_hot` over the size limit at fit (training rows × total categories > 2^27 cells) | `Error::Runtime` |
| `calendar` with empty or duplicate `parts`, empty `column`, or `column` equal to the `target` (`calendar.column must not be empty`, `calendar.parts must not be empty`, `calendar.parts contains duplicate value <p>`, `calendar.column must not be the target`) | `Error::Config` (caught by `mallops validate`) |
| `calendar`: a missing `column` (`calendar: missing column '<c>'`), `hour` on a `date32` column (`calendar: hour needs a timestamp column, '<c>' is date`), a source of another type (`calendar: column '<c>' has unsupported type <T>`), or a generated column already present (`calendar: output column '<c>' already exists`) | `Error::Runtime` |
| `lag`/`window`/`diff`: null in `order_by`/`group_by`, duplicate `order_by` in a series, output column already present, non-numeric or non-finite source for `window`/`diff`, a `window`/`diff` result overflowing `f64`, or target source missing at inference | `Error::Runtime` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |
