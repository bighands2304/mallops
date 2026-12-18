---
since: 0.2.0
---

# `std/explain.permutation`

<!-- md:feature explain -->

Which features does the model rely on? For each feature, this block shuffles its values in the test set and measures
how much a metric gets worse. Works with any model flavor.

```yaml
explain:
  use: std/explain.permutation
  in: { model: model.model, test: features.test }
  with:
    metric: f1
    n_repeats: 5
    seed: 42
```

Same inputs as [`std/evaluate`](evaluate.md). Output: `explanation`, a metrics artifact.

## `with:`

| Field | Default | Description |
|---|---|---|
| `metric` | required | classification: `accuracy`, `precision`, `recall`, `f1`, `roc_auc`; regression: `rmse`, `mae`, `r2` |
| `target` | from preprocessing | column to predict |
| `positive` | greater class | positive class (binary classification) |
| `n_repeats` | `5` | shuffles per feature (1–100) |
| `seed` | `0` | seed of the shuffles |
| `features` | all | only these features |

## Result

```json
{
  "baseline": 0.89,
  "age.importance_mean": 0.142,
  "age.importance_std": 0.018,
  "income.importance_mean": 0.031,
  "income.importance_std": 0.009,
  "tenure.importance_mean": 0.0,
  "tenure.importance_std": 0.0
}
```

- `baseline` is the metric without shuffling.
- `importance_mean` is how much the metric gets **worse** on average (for `rmse` and `mae`, how much it grows).
  Around 0 means the model does not use the feature; small negative values are noise.
- The manifest metadata has `ranking`: features from most to least important.
- Since the result is a metrics artifact, `mallops runs` and the [MLflow sink](lineage.md#mlflow) show it like any other metric.

## Notes

- **Cost**: `1 + features × n_repeats` prediction calls on the whole test set. Narrow `features` or lower `n_repeats`
  for slow models.
- **One-hot columns** are shuffled one by one (`contract=month`, `contract=year`), not as one original feature.
- **Correlated features** can look less important than they are: shuffling one leaves its twin intact.
- Results are reproducible: the same seed gives the same numbers, also when explaining only some features.
- `roc_auc` needs a binary model that gives probabilities; otherwise the block fails before shuffling.
