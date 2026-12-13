---
since: 0.2.0
---

# `std/explain.permutation`

<!-- md:feature explain -->

Model-agnostic feature importance block using permutation importance. Measures how much a chosen
evaluation metric degrades when each feature column is randomly shuffled across the test set,
working with any [`Predictor`](predictor.md) flavor (`smartcore-*`, `onnx`, `sklearn-pickle`, …).
Behind the optional `explain` Cargo feature of `mallops-std` (`explain = ["evaluate"]`, not in
`default`, no new crate dependency — enabling it also enables [`std/evaluate`](evaluate.md);
enabled in `mallops-cli`).
See [SPEC FR-EVL-4](../SPEC.md#36-model-evaluation).

```yaml
blocks:
  explain:
    use: std/explain.permutation
    in: { model: model.model, test: features.test }
    with:
      metric: f1
      target: churned
      positive: true
      n_repeats: 5
      seed: 42
```

For regression, wired to the same `model` and `test` outputs as [`std/evaluate.regression`](evaluate.md):

```yaml
blocks:
  explain:
    use: std/explain.permutation
    in: { model: model.model, test: features.test }
    with:
      metric: rmse
      n_repeats: 10
      seed: 0
      features: [age, income, tenure]
```

## Configuration (`with:`)

Unknown fields are rejected (`deny_unknown_fields`). `validate_config` uses the same parser as
`run`, so `mallops validate` catches configuration errors before execution.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `metric` | string | required | Metric used to measure performance degradation. Must be a classification metric (`accuracy`, `precision`, `recall`, `f1`, `roc_auc`) or a regression metric (`rmse`, `mae`, `r2`). Deduces the task (classification or regression) from the metric; clustering metrics are not supported. |
| `target` | non-empty string | none | Target column name in `test`. Falls back to `metadata["target"]` of the `test` input artifact if omitted; if absent in both, or if both are set and differ, the run fails. |
| `positive` | JSON scalar (`int64`, `bool`, or `string`) | none | **Classification only.** Explicit positive class label for binary classification. Rejected on regression metrics (`Error::Config`) and on multiclass (`> 2` classes) classification (`Error::Runtime`). |
| `n_repeats` | integer (`1..=100`) | `5` | Number of independent random permutations per feature. |
| `seed` | `u64` | `0` | Base seed for deterministic per-feature permutations. |
| `features` | non-empty list of strings | all model features | Optional subset of model feature columns to explain. Entries must be unique and present in the model's feature columns. |

Validation rules (`validate_config`):

- Unknown fields anywhere in `with:` are rejected (`deny_unknown_fields`).
- `metric` must be one of the supported classification or regression metrics; unknown or clustering
  metrics are rejected.
- `positive` is rejected when `metric` is a regression metric (`rmse`, `mae`, `r2`).
- `n_repeats` must be in `1..=100` (`0` and values `> 100` are rejected).
- `features`, when provided, must be non-empty and contain no duplicate names.
- Strings containing `${secret:` anywhere in the config are rejected (as in
  [`std/external`](external.md) and [`std/evaluate`](evaluate.md)).

## Ports

`version: "0.1.0"`, `Stage::Evaluate`:

- **Block ID:** `std/explain.permutation`
- **Inputs:**
  - `model` (required): `kind: model`, any `format`, any `flavor` (dispatched at runtime through
    [`PredictorRegistry`](predictor.md#predictorregistry)).
  - `test` (required): `kind: features`, `format: parquet`.
- **Output:**
  - `explanation`: `kind: metrics`, `format: json`.

## Execution and importance semantics

- **Predictor and dataset loading:** shares the same input rules as [`std/evaluate`](evaluate.md#execution-and-input-data-rules):
  `model` is dispatched through `predictors.get(flavor, true)`, the entire `test` Parquet file is
  loaded into memory (`0` rows fails with `Error::Runtime`), feature columns come from
  `model.manifest.io_schema.input` (or all non-target columns of `test` if absent), and supported
  Arrow feature types are `Int64`, `Float64`, `Boolean`, and `Utf8`.
- **Baseline:** runs one `LoadedPredictor::predict_batch` call on the unpermuted `test` rows and
  computes the baseline metric (fixing the binary `positive` class label when applicable). If the
  configured `metric` is not produced by the baseline — for example `roc_auc` when the predictor
  does not emit `probability`, when `y_true` has only one class, or in multiclass classification —
  the block fails with `Error::Config` **before** running any permutations.
- **Per-feature permutations:** for each explained feature (in lexicographic order of the row keys, i.e. the model's input columns; the values do not depend on the order)
  and each repeat `0..n_repeats`:
  - A dedicated `SplitMix64` stream is seeded per feature from the first 8 bytes (little-endian
    `u64`) of `blake3(seed.to_le_bytes() || feature_name.as_bytes())`, so selecting a subset with
    `with.features` yields the exact same scores for those features as explaining all features.
  - The feature's values are shuffled across the test rows with Fisher-Yates while all other
    columns stay untouched.
  - `ctx.cancel()` is checked before every `predict_batch` call so cancellation interrupts long
    loops cleanly.
  - Predictions are scored with the same `positive` class fixed at baseline (a newly appearing
    class that invalidates the baseline task assumptions fails with a clear error).
- **Importance definition (degradation):**
  - Higher-is-better metrics (`accuracy`, `precision`, `recall`, `f1`, `roc_auc`, `r2`):
    `importance = baseline - permuted`.
  - Lower-is-better metrics (`rmse`, `mae`):
    `importance = permuted - baseline`.
  - Positive values indicate that shuffling the feature worsens performance (the model relies on
    it); values near `0` indicate little effect; small negative values can appear on noisy or small
    test sets.
- **Aggregation:** for each feature, `importance_mean` is the arithmetic mean across the
  `n_repeats` trials and `importance_std` is the **population standard deviation (`ddof = 0`)**,
  matching scikit-learn's `permutation_importance`.
- **Computational cost:** total inference cost is **`(1 + F · R)` calls to `predict_batch`**
  (where `F` is the number of explained features and `R = n_repeats`): `1` for the baseline plus
  `F × R` permuted batches.

## Output (`metrics.json`) and manifest

The `explanation` artifact payload is a single file, `metrics.json`, containing a flat JSON object
mapping `"baseline"`, `"<feature>.importance_mean"`, and `"<feature>.importance_std"` to finite
`f64` values with keys sorted lexicographically. Because it uses the same flat `kind: metrics`
layout as [`std/evaluate`](evaluate.md), lineage sinks such as [`MlflowSink`](lineage.md#mlflow)
log the baseline and every feature's importance automatically (MlflowSink drops keys it cannot log, such as those containing `=`, which one-hot columns `<col>=<cat>` produce):

```json
{
  "age.importance_mean": 0.142,
  "age.importance_std": 0.018,
  "baseline": 0.89,
  "income.importance_mean": 0.031,
  "income.importance_std": 0.009,
  "tenure.importance_mean": 0.0,
  "tenure.importance_std": 0.0
}
```

Output manifest fields:

- `kind`: `metrics`
- `format`: `json`
- `metadata`:
  - `role`: `"explanation"`
  - `method`: `"permutation"`
  - `metric`: configured metric name (e.g. `"f1"`, `"rmse"`)
  - `n_repeats`: configured number of repeats
  - `seed`: configured base seed
  - `target`: resolved target column name
  - `rows`: number of evaluated test rows
  - `positive`: the positive class used (binary classification only; the explicit `with.positive` or the one inferred at baseline)
  - `ranking`: array of explained feature names sorted by `importance_mean` descending, with ties
    broken lexicographically by feature name
  - No timestamps, run IDs, or block-written `parents` (the runtime injects `parents` on commit).

## Cache

`CachePolicy::Deterministic { extra_hash: None }`.

- Same inputs (`model`, `test`), config (including `metric`, `n_repeats`, `seed`, `features`),
  node `seed:`, and block version hit the cache and produce the same canonical `ArtifactId`.
- Changing permutation or metric semantics requires bumping `BlockSpec.version`.

## Errors

| Situation | Error |
|---|---|
| Unknown field, unknown or clustering `metric`, empty `target`, non-scalar `positive` (not an integer, boolean or string), `positive` with a regression metric, `n_repeats` outside `1..=100`, empty or duplicate `features`, a name in `with.features` that is not an input column of the model, `${secret:` in config | `Error::Config` (in `mallops validate`, aggregated into `Error::Validation` under `blocks.<id>.with`) |
| Missing predictor for model `flavor` (including when no `predict-*` feature is enabled) | `Error::Config` |
| Configured `metric` not produced on the baseline (e.g. `roc_auc` without probabilities, single-class `y_true`, or multiclass) | `Error::Config` |
| Missing `flavor` in model manifest, missing `target`, `with.target` differing from `metadata["target"]`, missing target/feature column, or a permuted run whose metric or importance cannot be computed (the message names the feature) | `Error::Runtime` |
| Unsupported Arrow column type, `0` rows, invalid target/prediction values, `positive` on multiclass, single class without `with.positive`, or non-finite computed metric | `Error::Runtime` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |

## Known limitations

- **Per-transformed-column importance (one-hot split):** `std/explain.permutation` operates on the
  preprocessed `test` artifact (`kind: features`) consumed by `model`. A categorical column expanded
  by `one_hot` in [`std/preprocess.tabular`](preprocess.md) is therefore split across its dummy
  columns (`<col>=<cat>`), and each dummy column is permuted independently rather than as a single
  original feature. Grouped permutation (`with.groups`) or a `package` + raw-dataset variant is
  planned as a follow-up in v0.3.
- **Inference cost `(1 + F · R) × predict_batch`:** runtime scales linearly with the number of
  features and repeats, which can be noticeable with external Python predictors; restrict
  `with.features` or lower `n_repeats` when working with wide feature tables.
- **Correlated features:** standard permutation importance can understate the importance of
  strongly correlated features (shuffling one leaves its correlated partner intact) and can probe
  the model on unrealistic combinations of feature values.
- **In-memory test set:** like [`std/evaluate`](evaluate.md), the entire `test` Parquet file is
  loaded into memory.
- **Classification and regression only:** clustering metrics are not supported.
