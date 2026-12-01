# `std/predict.batch`

Batch inference block inside the DAG. Applies a self-contained [`std/package`](package.md)
(optional fitted preprocessing transform + `Predictor`) to a raw Parquet `dataset` and writes the
predictions as a Parquet `dataset` artifact. Behind the optional `predict-batch` Cargo feature of
`mallops-std` (`predict-batch = ["package", "predictor", "_ingest", "_read_parquet"]`, not in
`default`, no new crate dependency; enabled in `mallops-cli` together with `predict-smartcore` and
`predict-external`).
See [SPEC FR-SRV-5](../SPEC.md#310-model-serving).

How `std/predict.batch` differs from related components:

- **[`std/evaluate`](evaluate.md)** evaluates a `model` against a labelled `features` test split to
  compute aggregate metrics (`metrics.json`) and enforce a quality gate; it requires ground-truth
  labels and does not emit per-row predictions.
- **[`mallops serve`](serve.md)** runs a long-lived HTTP/JSON inference server **outside** the batch
  DAG (`serve:` section of `mallops.yaml`, not a DAG node) for online requests.

```yaml
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data/new_customers.csv

  validate:
    use: std/validate.tabular
    in: { data: raw.dataset }
    with:
      min_rows: 1
      schema:
        - { name: customer_id, type: int64 }
        - { name: age, type: float64 }
        - { name: tenure, type: float64 }

  predictions:
    use: std/predict.batch
    in:
      package: package.package
      data: validate.data
    with:
      keep_columns: [customer_id]
```

## Configuration (`with:`)

Unknown fields are rejected (`deny_unknown_fields`). `validate_config` uses the same parser as
`run`, so `mallops validate` catches configuration errors before execution.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `keep_columns` | list of strings | `[]` | Input columns copied verbatim from the original (pre-transform) `data` dataset into the output Parquet file, in the declared order and with their original Arrow types. |

Validation rules (`validate_config`):

- Unknown fields anywhere in `with:` are rejected (`deny_unknown_fields`).
- Duplicate column names in `keep_columns` are rejected (`Error::Config`).
- Reserved output column names (`prediction`, `probability`) in `keep_columns` are rejected
  (`Error::Config`).
- Strings containing `${secret:` anywhere in the config are rejected (`Error::Config`, as in
  [`std/external`](external.md), [`std/evaluate`](evaluate.md), and
  [`std/validate.tabular`](validate.md)).

## Ports

`version: "0.1.0"`:

- **Block ID:** `std/predict.batch`
- **Inputs:**
  - `package` (required): `kind: package`, `format: dir` (produced by [`std/package`](package.md)).
  - `data` (required): `kind: dataset`, `format: parquet` — raw dataset only (not `features`, so a
    bundled preprocessing transform is never applied twice).
- **Output:**
  - `predictions`: `kind: dataset`, `format: parquet`.

## Execution and input data rules

- **Package loading and trust policy:** `package` is verified and materialized into `package/`
  inside `ctx.workdir()` via [`Package::load`](package.md#loading-packages-mallops_stdpackage)
  (which calls `store.verify` before fetching and validates `package.json`). The predictor is
  resolved via `predictors.get(flavor, true)`: `mallops run` executes trusted pipeline definitions
  ([SPEC §4.1](../SPEC.md#41-trust-model)), so code-executing flavors such as `sklearn-pickle` are
  allowed during batch inference (unlike [`mallops serve`](serve.md), which requires
  `--trust-unsafe-flavors`). Without any `predict-*` feature enabled in `mallops-std`, the block
  still registers but fails at runtime with `Error::Config` (no predictor for flavor).
- **Input dataset and `keep_columns` check:** `data` is fetched into `data/` inside `ctx.workdir()`
  and loaded into memory via the shared `ingest` Parquet reader. Empty datasets (`0` rows) fail with
  `Error::Runtime` because the output `prediction` Arrow type cannot be inferred without rows.
  Missing `keep_columns` are checked against the original (pre-transform) input batch **before**
  loading the predictor or running inference, failing fast with `Error::Config`.
- **Transform and feature columns sent to the predictor:**
  - **Package with a bundled transform (`transform.json`):** replays `FittedTransform::apply_batch`
    on the input `RecordBatch`. Loading a package that bundles a transform fails with
    `Error::Config` if `mallops-std` was compiled without the `preprocess-tabular` feature (matching
    `mallops serve`). Because `FittedTransform` never replays `filter` or `split`, row count and
    order are preserved. Feature columns are then selected from `model.manifest.io_schema.input`
    when declared, otherwise every column of the transformed batch except the transform's `target`.
  - **Package without a transform:** feature columns are selected from
    `model.manifest.io_schema.input` when declared; otherwise every column of the input `data` batch
    except `model.manifest.metadata["target"]` (when present as a string) is sent. **Note:** when
    a model has no `io_schema.input` (such as an opaque [`std/external`](external.md) model) and no
    bundled transform, all other columns — including `keep_columns` — are sent to the predictor.
  - Supported Arrow feature column types are `Int64`, `Float64`, `Boolean`, and `Utf8`. Nulls and
    non-finite `Float64` values (`NaN`, `±inf`) are encoded as JSON `null`; any other Arrow type
    (including `Date32`) fails with `Error::Runtime`.
- **Prediction call:** each row is encoded as `PredictInput::Json` (`{ "<col>": <val>, ... }`) and
  evaluated in a single `LoadedPredictor::predict_batch` call.
  - `outputs.len()` must equal the number of input rows, otherwise `Error::Runtime`.
  - Every output must be a `PredictInput::Json` object containing `prediction` and optional
    `probability`, otherwise `Error::Runtime`.
  - If `probability` is present, it must appear on **every** row as a finite JSON number in
    `[0.0, 1.0]`, otherwise `Error::Runtime`.
- **Blocking work and cancellation:** synchronous Parquet reading, transform application, row
  encoding, output array construction, and Parquet writing run on `tokio::task::spawn_blocking`.
  `ctx.cancel()` is checked at run start, before `predict_batch`, and after `predict_batch`.

## Output (`data.parquet`) and manifest

The output artifact payload is a single uncompressed Parquet file, `data.parquet`
(`created_by: "mallops-std"`), with columns in the following fixed order:

1. **`keep_columns`** (in the exact order declared in `with.keep_columns`): copied directly from the
   original pre-transform input `RecordBatch`, preserving their original Arrow types and values.
2. **`prediction`**: Arrow column whose type is inferred from the predictor's JSON `prediction`
   values across all rows:
   - `Int64` if and only if **every** value is a JSON integer (`is_i64()`);
   - otherwise `Float64` if and only if **every** value is a JSON number (mixed integers and floats
     promote to `Float64` — not an error);
   - `Utf8` if every value is a JSON string;
   - `Boolean` if every value is a JSON boolean;
   - any other combination (such as string + number, `null`, arrays, or objects) fails with
     `Error::Runtime`.
3. **`probability`** (`Float64`, optional): included **only** when the predictor returns
   `probability` on every row.

> **External predictors and `Int64` vs `Float64`:** if an external predictor emits JSON numbers that
> happen to be all whole integers on one run and include a fractional value on another, the inferred
> Arrow type of `prediction` switches between `Int64` and `Float64` across runs. Keep this in mind
> if a downstream [`std/validate.tabular`](validate.md) block asserts a fixed schema on
> `predictions`.

Output manifest fields:

- `kind`: `dataset` — follows the `std/predict.*` predictions convention ([SPEC §6](../SPEC.md#6-artifact-contract)): no separate `predictions` `ArtifactKind` exists in v0.1, so downstream consumers requiring predictions check `metadata.role` at runtime (`Error::Config`), while general dataset blocks such as [`std/validate.tabular`](validate.md) consume it directly.
- `format`: `parquet`
- `flavor`: none (omitted; `flavor` selects a predictor and lives on the parent `package` artifact)
- `metadata`:
  - `role`: `"predictions"`
  - `rows`: number of predicted rows
  - No `flavor`, package ID, timestamps, run IDs, or block-written `parents` (the runtime injects
    `parents` pointing to `package` and `data` on commit).

## Cache

`CachePolicy::Deterministic { extra_hash: None }`.

- Same `package` and `data` inputs, config (`keep_columns`), node `seed:`, and block version hit the
  cache.
- **Predictor environment changes:** the cache key does not capture the external predictor runtime
  environment (for example Python or `scikit-learn` versions for `predict-external`, or predictor
  implementation changes). After changing the predictor environment, bump `BlockSpec.version`, run
  with `--no-cache` (or `cache: false` on the node), or clear the cache so stale predictions are not
  reused.

## Errors

| Situation | Error |
|---|---|
| Unknown field, duplicate entries in `keep_columns`, reserved name (`prediction` or `probability`) in `keep_columns`, `${secret:` in config | `Error::Config` (in `mallops validate`, aggregated into `Error::Validation` under `blocks.<id>.with`) |
| A column listed in `keep_columns` is missing from the original input `data` dataset | `Error::Config` |
| Missing predictor for package `flavor` (including when no `predict-*` feature is enabled) | `Error::Config` |
| Package bundles a transform but `mallops-std` was compiled without `preprocess-tabular` | `Error::Config` |
| `Package::load`: missing package artifact or wrong kind/format | `Error::Config` |
| `Package::load`: store corruption or tampering detected by `store.verify(id)` | `Error::Store` |
| `Package::load`: invalid `package.json`, mismatched metadata, or missing bundled subdir | `Error::Runtime` |
| Empty input dataset (`0` rows), unreadable Parquet file, missing feature column, or unsupported Arrow feature column type | `Error::Runtime` |
| `outputs.len() != rows`, non-object predictor output, missing `prediction`, incompatible mixed `prediction` types (e.g. string + number), or `null`/array/object `prediction` | `Error::Runtime` |
| `probability` present in only some rows, non-numeric, non-finite, or outside `[0.0, 1.0]` | `Error::Runtime` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |

## Known limitations

- **In-memory dataset (v0.1):** the entire input `data` Parquet file is loaded into memory,
  transformed in a single `RecordBatch`, and sent in one `predict_batch` call. Streaming / chunked
  out-of-core batch inference is planned for v0.2
  ([SPEC NFR-8](../SPEC.md#4-non-functional-requirements)).
- **Cancellation during `predict_batch`:** `ctx.cancel()` is checked at run start, before
  `predict_batch`, and after `predict_batch`, but does not interrupt an in-flight `predict_batch`
  call. For [`ExternalPythonPredictor`](predictor.md#externalpythonpredictor), in-flight calls are
  bounded by the worker's per-request timeout (default 30 s).
- **Shared standard `PredictorRegistry` in v0.1:** `register_std` builds a single
  `PredictorRegistry` with `register_std_predictors` and shares it across `std/evaluate.*` and
  `std/predict.batch`; injecting custom predictors from library code is out of scope for v0.1.
