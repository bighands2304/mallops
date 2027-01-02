# `std/evaluate`

<!-- md:feature evaluate -->

Scores a model on the test set and, optionally, stops the pipeline when it is not good enough (**quality gate**).
Three blocks, one per task:

| Block | Metrics |
|---|---|
| `std/evaluate.classification` | `accuracy`, `precision`, `recall`, `f1`, `roc_auc` |
| `std/evaluate.regression` | `rmse`, `mae`, `r2` |
| `std/evaluate.clustering` | `homogeneity`, `completeness`, `v_measure` |

```yaml
eval:
  use: std/evaluate.classification
  in: { model: model.model, test: features.test }
  with:
    gate: { metric: f1, min: 0.80 }
```

Inputs: `model` (any flavor, see [predictors](predictor.md)) and `test` (features from
[`std/preprocess.tabular`](preprocess.md)). Outputs:

- `metrics`: `metrics.json`, like
  `{"accuracy": 0.92, "f1": 0.89, "precision": 0.91, "recall": 0.87, "roc_auc": 0.95}`.
- `predictions` (<!-- md:since 0.3.0 -->): Parquet `dataset` (`data.parquet`, manifest `role: "predictions"` and
  `rows`) with the rows of `test` in the same order. Column `prediction` has the type of the target for classification
  (`int64`, `bool` or `string`), `float64` for regression and `int64` for clustering. Column `probability` (`float64`)
  is added only when the model returns it; multiclass `probabilities` and `scores` are never included.

To see which features matter, use [`std/explain`](explain.md).

## `with:`

| Field | Blocks | Description |
|---|---|---|
| `target` | classification, regression | column to compare with; default: the target recorded by `std/preprocess.tabular` |
| `label` | clustering (required) | column with the true groups |
| `positive` | classification | positive class for binary metrics; default: the greater class (`1`, `true`, or last in alphabetical order) |
| `gate` | all | [quality gate](#quality-gate) |

## Metrics

**Classification.** With two classes, precision, recall and F1 refer to the positive class; with more classes they are
macro averages. `roc_auc` is computed only for binary tasks when the model gives probabilities and the test set has both
classes; otherwise it is left out. A metric whose denominator is zero is `0`, as in scikit-learn.

**Regression.** `r2` is `1` for a constant target predicted exactly, `0` otherwise.

**Clustering.** Compares predicted clusters with the `label` column (values between 0 and 1). If you train k-means with
[`std/train.smartcore`](train-smartcore.md), keep the label column out of the training features but in the test set.

## Quality gate

```yaml
gate:
  metric: f1           # one of the block's metrics
  min: 0.80            # and/or max (rmse, mae: lower is better)
  on_fail: skip        # skip (default) or fail
```

| Gate result | `on_fail: skip` | `on_fail: fail` |
|---|---|---|
| run exit code | `0` | `1` |
| `metrics` and `predictions` saved | yes, to inspect the failure | no |
| `std/package`, `inference`, or any block needing `metrics` / `predictions` | skipped | not run |
| `mallops serve` | keeps the previous package | keeps the previous package |

The gate fails if the metric is outside `[min, max]`. If the metric was not computed (e.g. `roc_auc` without
probabilities), the block fails with an error. A skipped evaluation is not cached, so it runs again next time.

### Compare with production

<!-- md:since 0.2.0 -->

```yaml
gate:
  metric: f1
  baseline: churn          # model registry name
  max_regression: 0.01     # tolerance, default 0
```

The new model must not be worse than the current `production` version of `churn` in the
[model registry](models.md) by more than `max_regression`. `min` and `max` can be added too.

- No `production` version yet: the comparison passes.
- The production value is read from the metrics packaged with that version, so package with `metrics:`
  (otherwise the block fails). It is the value measured on **its own** test set, so allow some tolerance when the
  test set changes.
- <!-- md:since 0.3.0 --> A [package of the `inference` section](package.md#package-of-the-inference-section) can hold the
  metrics of several evaluations. With two or more, the evaluation reads the entry with its own name, `<block>.metrics`.
  If there is none (for example after you rename the block), it fails and lists the entries: run once without `baseline`.
- Promoting another version re-runs the evaluation (the cache takes the production version into account).

## Notes

- The whole test set is loaded in memory and sent to the model in one call.
- Feature columns: those recorded in the model (`io_schema.input`), otherwise every column except the target.
  Supported types: integer, float, boolean, text; nulls are passed to the model as `null`.
- Pickle models are allowed here (the pipeline is trusted); only `mallops serve` needs `--trust-unsafe-flavors`.
- Configuration mistakes (unknown keys, a metric of another task, `max_regression` without `baseline`, a gate with no
  bound) are reported by `mallops validate`.
