# `std/evaluate` (`std/evaluate.classification`, `std/evaluate.regression`, `std/evaluate.clustering`)

<!-- md:feature evaluate -->

Model evaluation and quality-gate blocks for classification, regression, and clustering. Behind the
optional `evaluate` Cargo feature of `mallops-std` (`evaluate = ["predictor", "_ingest", "_read_parquet", "dep:arrow-select"]`,
not in `default`, no new crate dependency; enabled in `mallops-cli` together with `predict-smartcore`
and `predict-external`).
See [SPEC FR-EVL-1 / FR-EVL-2](../SPEC.md#36-model-evaluation). For model-agnostic feature
importance on the same `model` and `test` inputs, see
[`std/explain.permutation`](explain.md).

```yaml
blocks:
  eval:
    use: std/evaluate.classification
    in: { model: model.model, test: features.test }
    with:
      target: churned
      positive: true
      gate:
        metric: f1
        min: 0.80
        on_fail: skip
```

For regression:

```yaml
blocks:
  eval:
    use: std/evaluate.regression
    in: { model: model.model, test: features.test }
    with:
      gate:
        metric: rmse
        max: 0.25
        on_fail: fail
```

For clustering:

```yaml
blocks:
  eval:
    use: std/evaluate.clustering
    in: { model: clusters.model, test: labeled.test }
    with:
      label: segment
      gate:
        metric: v_measure
        min: 0.70
        on_fail: skip
```

## Configuration (`with:`)

Unknown fields are rejected (`deny_unknown_fields`). `validate_config` uses the same parser as
`run`, so `mallops validate` catches configuration errors before execution.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `target` | non-empty string | none | **Classification and regression only.** Target column name. Falls back to `metadata["target"]` of the `test` input artifact if omitted; if absent in both, or if both are set and differ, the run fails. Rejected on `std/evaluate.clustering`. |
| `label` | non-empty string | required (clustering) | **Clustering only.** Ground-truth label column name in `test` against which predicted cluster IDs are evaluated. Required on `std/evaluate.clustering`; rejected on classification and regression. |
| `positive` | JSON scalar (`int64`, `bool`, or `string`) | none | **Classification only.** Explicit positive class label for binary classification. Rejected on `std/evaluate.regression`, `std/evaluate.clustering`, and multiclass (`> 2` classes) classification. |
| `gate` | object | none | Optional quality gate: `{ metric, min?, max?, baseline?, max_regression?, on_fail? }`. |

### `gate` fields

| Key | Type | Default | Constraints |
|---|---|---|---|
| `metric` | string | required | Must be a metric of the block's task (`accuracy`, `precision`, `recall`, `f1`, `roc_auc` for classification; `rmse`, `mae`, `r2` for regression; `homogeneity`, `completeness`, `v_measure` for clustering). |
| `min` | `f64` | none | Finite inclusive lower bound (`value >= min`). |
| `max` | `f64` | none | Finite inclusive upper bound (`value <= max`). |
| `baseline` <!-- md:since 0.2.0 --> | string | none | Registry model name (validated with the [model name rule](models.md#names)) whose current `production` version the candidate must not regress against. Combinable with `min` / `max`. |
| `max_regression` <!-- md:since 0.2.0 --> | `f64` | `0.0` (when `baseline` is set) | Finite absolute tolerance (`>= 0`) for the `baseline` comparison. Rejected if `baseline` is not set. |
| `on_fail` | `skip` \| `fail` | `skip` | Action when the gate check fails. |

Validation rules (`validate_config`):

- A gate `metric` not belonging to the block's task is rejected.
- `gate` must specify at least one of `min`, `max`, or `baseline` (`gate needs \`min\`, \`max\` and/or \`baseline\``). Specifying `min` and `max` together is allowed (closed interval
  `[min, max]`, endpoints inclusive) as long as `min <= max`, and both remain combinable with `baseline`.
- Non-finite `min` or `max` values (`NaN`, `±inf`) are rejected.
- When `baseline` is set, its value is validated as a [model registry name](models.md#names) at parse/validate time.
- `max_regression` requires `baseline` (`gate \`max_regression\` needs \`baseline\``) and must be finite and `>= 0` (`gate \`max_regression\` must be finite and >= 0`).
- Setting `positive` on `std/evaluate.regression` or `std/evaluate.clustering` is rejected.
- Setting `label` on classification/regression, or omitting `label` / setting `target` on
  `std/evaluate.clustering`, is rejected.
- Strings containing `${secret:` anywhere in the config are rejected (as in
  [`std/external`](external.md)).

## Ports

All three blocks have `version: "0.1.0"` and `Stage::Evaluate`:

- **Block IDs:** `std/evaluate.classification`, `std/evaluate.regression`,
  `std/evaluate.clustering`.
- **Inputs:**
  - `model` (required): `kind: model`, any `format`, any `flavor` (dispatched at runtime through
    [`PredictorRegistry`](predictor.md#predictorregistry)).
  - `test` (required): `kind: features`, `format: parquet`.
- **Output:**
  - `metrics`: `kind: metrics`, `format: json`.

## Execution and input data rules

- **Predictor resolution:** `model` is fetched into `model/` and `test` into `test/` inside
  `ctx.workdir()`. The predictor is resolved via `predictors.get(flavor, true)`: `mallops run`
  executes trusted pipeline definitions ([SPEC §4.1](../SPEC.md#41-trust-model)), so code-executing
  flavors such as `sklearn-pickle` are allowed during evaluation. A missing `flavor` in the model
  manifest is an error. Without any `predict-*` feature enabled in `mallops-std`, the blocks still
  register but fail at runtime with `"no predictor for flavor \`<flavor>\`"`.
- **Target / label resolution:** classification and regression use `with.target` when set,
  otherwise `metadata["target"]` (string) from the `test` input artifact manifest (missing in both
  or differing values fail). `std/evaluate.clustering` always reads the required `with.label`
  column from `test`.
- **Test dataset:** the entire `test` Parquet file is loaded into memory. Empty datasets (`0` rows)
  fail with `Error::Runtime`.
- **Feature columns sent to the predictor:**
  - If `model.manifest.io_schema.input` is a JSON array of column names, exactly those columns are
    sent. Each entry is either a string or an object with a `name` (the `{ "name", "type" }` form
    written by `std/train.smartcore`). A missing column, or an empty array, fails with
    `Error::Runtime`.
  - If `io_schema.input` is absent, every column in the `test` Parquet schema except the
    target/label column is sent. A present but malformed `input` (not an array, or an element
    without a name) fails with `Error::Runtime`.
  - Supported Arrow feature column types are `Int64`, `Float64`, `Boolean`, and `Utf8`. Nulls are
    encoded as JSON `null`; non-finite `Float64` values (`NaN`, `±inf`) are also encoded as JSON
    `null` (leaving handling to the predictor). Any other Arrow type (including `Date32` and `Timestamp`) fails with
    `Error::Runtime`.
- **Prediction call:** each row is encoded as `PredictInput::Json` (`{ "<col>": <val>, ... }`) and
  evaluated in a single `LoadedPredictor::predict_batch` call.
  - `outputs.len()` must equal the number of input rows, otherwise `Error::Runtime`.
  - Every output must be a `PredictInput::Json` object containing `prediction` (and optional
    `probability`), otherwise `Error::Runtime`.
- **Cancellation:** `ctx.cancel()` is checked at run start, after fetching inputs, and after
  `predict_batch`.

## Metrics semantics

Every computed metric must be finite; a non-finite metric (`NaN`, `±inf`, e.g. from floating-point
overflow) fails with `Error::Runtime` regardless of `gate.on_fail`.

### Classification (`std/evaluate.classification`)

- **Target (`y_true`):** Arrow `Int64`, `Boolean`, or `Utf8`. `Float64` and null values are
  `Error::Runtime`.
- **Label typing and class set:** labels are parsed into a typed enum (`int64`, `bool`, or `string`).
  Every predicted `prediction` value and `with.positive` (if configured) must have the same type as
  `y_true`, otherwise `Error::Runtime`. The class set is the sorted set of distinct values in
  `y_true ∪ y_pred` (plus `{with.positive}` when set).
- **Binary (`<= 2` classes):**
  - `positive` is `with.positive` when configured, otherwise the greater class (`classes[1]`,
    matching `smartcore` and scikit-learn). If only one class is present and `with.positive` is
    omitted, the run fails with `Error::Runtime` (cannot infer the positive class).
  - `accuracy`, `precision`, `recall`, `f1` are computed with respect to `positive`; a division by
    zero yields `0.0` (matching scikit-learn's `zero_division=0`).
  - `roc_auc` is computed by Mann-Whitney ranks (average ranks for ties) **only when** all of the
    following hold: the task is binary, **every** output carries a valid `probability`, and `y_true`
    contains both classes. Per the [Predictor contract](predictor.md#input-output-representations),
    `probability` is `P(classes[1])` (the greater class); when `positive` is the smaller class
    (`classes[0]`), `1 - p` is used. If `probability` is absent from all rows or `y_true` contains
    only one class, `roc_auc` is omitted. If `probability` is present in only some rows, or is
    non-numeric, non-finite, or outside `[0.0, 1.0]`, the run fails with `Error::Runtime`.
- **Multiclass (`> 2` classes):**
  - Setting `with.positive` fails with `Error::Runtime`.
  - `accuracy` plus macro-averaged `precision`, `recall`, `f1` (division by zero yields `0.0`).
  - `roc_auc` is omitted. Per-class `probabilities` maps emitted by predictors (e.g. multiclass
    logistic, decision tree, kNN) are ignored by `std/evaluate.classification`.

### Regression (`std/evaluate.regression`)

- **Target (`y_true`):** Arrow `Int64` or `Float64` cast to `f64` (nulls and non-finite values fail
  with `Error::Runtime`).
- **Predictions (`y_pred`):** `prediction` must be a finite JSON number (nulls and non-finite values
  fail with `Error::Runtime`).
- **Metrics:** `rmse`, `mae`, `r2`.
- **Constant `y_true`:** when `y_true` has zero variance, `r2` is `1.0` if all residuals are `0.0`
  and `0.0` otherwise (matching scikit-learn's `force_finite=True`).

### Clustering (`std/evaluate.clustering`)

- **Ground-truth labels (`with.label`):** Arrow `Int64`, `Boolean`, or `Utf8` (`Float64` and null
  values fail with `Error::Runtime`).
- **Predictions (`y_pred`):** `prediction` must be a JSON integer cluster ID (`int64`; nulls,
  non-integers, or other types fail with `Error::Runtime`).
- **Metrics:** `homogeneity`, `completeness`, `v_measure` (in `[0.0, 1.0]`), computed from
  conditional entropies `H(C|K)` and `H(K|C)` where `C` is the ground-truth label distribution and
  `K` is the predicted cluster distribution:
  - `homogeneity = 1 - H(C|K) / H(C)`
  - `completeness = 1 - H(K|C) / H(K)`
  - `v_measure = 2 * homogeneity * completeness / (homogeneity + completeness)`
- **Degenerate cases (matching scikit-learn):**
  - When all ground-truth labels are identical (`H(C) == 0`), `homogeneity` is `1.0`.
  - When all predicted cluster IDs are identical (`H(K) == 0`), `completeness` is `1.0`.
  - When `homogeneity + completeness == 0`, `v_measure` is `0.0`.
  - Note: in `std/train.smartcore` with `kmeans`, keep the ground-truth label column out of the
    training features (or declared as `metadata["target"]`) so it is not used during clustering,
    while keeping it in the `test` dataset for `std/evaluate.clustering`.

## Output (`metrics.json`) and manifest

The output artifact payload is a single file, `metrics.json`, containing a flat JSON object mapping
computed metric names to finite `f64` values with keys sorted lexicographically:

```json
{
  "accuracy": 0.92,
  "f1": 0.89,
  "precision": 0.91,
  "recall": 0.87,
  "roc_auc": 0.95
}
```

Output manifest fields:

- `kind`: `metrics`
- `format`: `json`
- `metadata`:
  - `task`: `"classification"`, `"regression"`, or `"clustering"`
  - `target`: target column name (classification and regression)
  - `label`: ground-truth label column name (clustering)
  - `rows`: number of evaluated rows
  - `positive`: positive class label (present only for binary classification)
  - `gate`: present only when `with.gate` is configured (`{ "metric", "min"?, "max"?, "baseline"?, "max_regression"?, "on_fail", "passed" }`). The production version number and metric value are **not** included here (they appear only in the skip/fail reason), so promoting a model that does not change the verdict does not change the `metrics` `ArtifactId` (or downstream `package` `ArtifactId`).
  - No timestamps, run IDs, or block-written `parents` (the runtime injects `parents` on commit).

## Quality gate semantics

When `with.gate` is configured:

- If the gate's `metric` was not computed at runtime (for example `roc_auc` in multiclass
  classification or when the predictor does not emit probabilities), the block returns
  `Error::Config` regardless of `on_fail`.
- The gate passes iff `value` is not `NaN`, satisfies `min` (`value >= min`) and `max` (`value <= max`) when configured (inclusive endpoints; non-finite metrics also fail before the gate check), and — when `baseline` is configured — does not regress against the current `production` version of that model beyond `max_regression` (default `0.0`):
  - **Baseline comparison** <!-- md:since 0.2.0 -->:
    - Looks up the `production` version of `baseline` in the [model registry](models.md). If the model does not exist or has no `production` version, the baseline check **passes** (any `min`/`max` bounds are still enforced).
    - If a `production` version exists, reads `gate.metric` from the `metrics` parent artifact packaged with that production version (`metrics.json`). If the production package is missing, has no packaged `metrics` artifact, or does not contain `gate.metric`, the block fails with `Error::Runtime` (`production version <N> of \`<name>\` has no metrics/<metric>; promote a version packaged with metrics or remove \`baseline\``).
    - **Direction:** `rmse` and `mae` are lower-is-better (`value <= prod + max_regression`); all other metrics (`accuracy`, `precision`, `recall`, `f1`, `roc_auc`, `r2`, `homogeneity`, `completeness`, `v_measure`) are higher-is-better (`value >= prod - max_regression`). Ties pass; `NaN` fails.
    - On baseline failure, the reason is `gate failed: <metric> = <value> regressed vs production version <N> of \`<name>\` (<prod>, tolerance <tol>)`.
- **Passed:** returns `BlockOutcome::Produced` with `metrics`.
- **Failed with `on_fail: skip` (default):**
  - Returns `BlockOutcome::Skipped { reason, outputs }` (e.g. `"gate failed: f1 = 0.75 < min 0.8"`).
    The `metrics` artifact is still committed to the store so the failed evaluation can be inspected.
  - **Downstream blocking:** the runtime skips downstream nodes that consume `eval.metrics` as a
    **required** input. In addition, [`std/package`](package.md) checks `metadata.gate.passed` on a
    wired `metrics` input even though its `metrics` port is optional, so a package that wires
    `metrics: eval.metrics` (as in [SPEC §5](../SPEC.md#5-pipeline-definition-mallopsyaml)) is
    `Skipped` when the gate failed; a package that omits `metrics` still runs.
  - **`runs/latest.json` and serving:** when any node is `Skipped`, `mallops run` exits `0` but
    leaves `runs/latest.json` unchanged, so `mallops serve` continues serving the previous accepted
    package.
  - **Caching:** `Skipped` nodes are never cached by the runtime, so a failed gate is re-evaluated
    on the next run.
- **Failed with `on_fail: fail`:**
  - Returns `Error::Block { id, source: reason }`. The runtime marks the node `Failed`, cancels all
    descendants, does **not** commit `metrics` (outputs are only committed on `Ok`), leaves
    `runs/latest.json` unchanged, and `mallops run` exits `1`.

## Cache

<!-- md:changed 0.2.0 -->

- **Without `gate.baseline`:** `CachePolicy::Deterministic { extra_hash: None }`.
- **With `gate.baseline`:** `CachePolicy::Deterministic { extra_hash: Some(...) }`, hashing the
  current `production` version number and package ID of `baseline` (or `none` when no production
  version exists). Promoting a different version to `production` changes `extra_hash` and
  invalidates the cache so `std/evaluate.*` re-runs against the new production baseline.
- Same inputs, config, node `seed:`, block version, and `extra_hash` hit the cache when the
  previous run `Succeeded`. `Skipped` and `Failed` runs are never cached.
- Changing metric computation semantics requires bumping `BlockSpec.version`.

## Errors

| Situation | Error |
|---|---|
| Unknown field, invalid gate `metric` for task, none of `min`/`max`/`baseline` set, `min > max`, non-finite `min`/`max`, invalid `baseline` model name, `max_regression` without `baseline`, negative or non-finite `max_regression`, `positive` on regression/clustering, `label` on classification/regression, missing `label` or set `target` on clustering, `${secret:` in config | `Error::Config` (in `mallops validate`, aggregated into `Error::Validation` under `blocks.<id>.with`) |
| Missing predictor for model `flavor` (including when no `predict-*` feature is enabled) | `Error::Config` |
| Gate `metric` not available at runtime (e.g. `roc_auc` omitted) | `Error::Config` |
| Production version of `gate.baseline` has no packaged `metrics` artifact or lacks `gate.metric` | `Error::Runtime` |
| Missing `flavor` in model manifest, missing `target`, `with.target` differing from `metadata["target"]`, or missing target/label/feature column | `Error::Runtime` |
| Unsupported Arrow column type, `0` rows, invalid target/label value (`Float64`/null in classification or clustering, null/non-finite in regression) | `Error::Runtime` |
| `outputs.len() != rows`, non-object predictor output, missing `prediction`, non-integer `prediction` in clustering, type mismatch in labels/`positive`, `positive` set on multiclass, single class without `with.positive` | `Error::Runtime` |
| `probability` present in only some rows, non-numeric, non-finite, or outside `[0.0, 1.0]` | `Error::Runtime` |
| Non-finite computed metric (e.g. overflow in regression) | `Error::Runtime` |
| Gate failed with `on_fail: fail` | `Error::Block` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |

## Known limitations

- **In-memory test set:** the entire `test` Parquet artifact is loaded into memory and sent in a
  single `predict_batch` call.
- **Cancellation during `predict_batch`:** `ctx.cancel()` is checked at run start, after fetching
  inputs, and after `predict_batch`, but does not interrupt an in-flight `predict_batch` call. For
  [`ExternalPythonPredictor`](predictor.md#externalpythonpredictor), in-flight calls are already
  bounded by the worker's per-request timeout (default 30 s).
- **Baseline metric comes from the production version's own test set:** <!-- md:since 0.2.0 -->
  `gate.baseline` reads the metric recorded in the `metrics` artifact packaged with the production
  version — it does **not** re-evaluate the production model on the current run's `test` split.
  Use `max_regression` to absorb expected variance when the test set changes between runs.
- **Shared standard `PredictorRegistry` in v0.1:** `register_std` builds a single
  `PredictorRegistry` with `register_std_predictors` and shares it across the evaluate blocks;
  injecting custom predictors from library code is out of scope for v0.1.
