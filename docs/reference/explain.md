---
since: 0.2.0
---

# `std/explain`

<!-- md:feature explain -->

Which features does the model rely on? These blocks shuffle the values of a feature and measure how much a metric gets
worse. They work with any model flavor.

```yaml
explain:
  use: std/explain.permutation
  in: { model: model.model, test: features.test }
  with:
    metric: f1
    n_repeats: 5
    seed: 42
```

| Block | Inputs | Scores |
|---|---|---|
| `std/explain.permutation` <!-- md:changed 0.3.0 --> | `model`, `test` (features), as in [`std/evaluate`](evaluate.md) | the columns the model sees, **after** preprocessing |
| `std/explain.package` <!-- md:since 0.3.0 --> | `package` (from [`std/package`](package.md)), `data` (raw dataset) | the original columns, **before** preprocessing |

Use `std/explain.permutation` to study the model on the test set of the pipeline. Use `std/explain.package` when you
want one score per original feature, however many columns preprocessing derives from it (one-hot, lags, windows), and
you have raw data kept out of training.

Both take the same `with:` and write `explanation`, a metrics artifact.

## `with:`

| Field | Default | Description |
|---|---|---|
| `metric` | required | classification: `accuracy`, `precision`, `recall`, `f1`, `roc_auc`; regression: `rmse`, `mae`, `r2` |
| `target` | from preprocessing or the model | column to predict |
| `positive` | greater class | positive class (binary classification) |
| `n_repeats` | `5` | shuffles per feature (1–100) |
| `seed` | `0` | seed of the shuffles |
| `groups` <!-- md:since 0.3.0 --> | none | `{ name: [columns] }`, [shuffled together](#groups) |
| `features` | all | only these features: column or group names |

## Groups
<!-- md:since 0.3.0 -->

The columns of a group are shuffled together, with the same row order, and get one score under the group name. For
example, to score a one-hot encoded `contract` as one feature (quote names that contain `=`):

```yaml
explain:
  use: std/explain.permutation
  in: { model: model.model, test: features.test }
  with:
    metric: f1
    groups:
      contract: ["contract=month", "contract=year"]
```

Columns outside every group are still scored one by one. A group may reuse the name of one of its own columns
(`temp: [temp, temp_lag1]`); `features: [temp]` then selects the group.

These are errors: an empty group or name, a column listed twice or in two groups, an unknown column, the target in
`groups` or `features`, a group named like a column outside it, a `features` entry that is neither a group nor an
ungrouped column, and nothing left to score.

## Raw data with a package
<!-- md:since 0.3.0 -->

```yaml
explain:
  use: std/explain.package
  in: { package: package.package, data: holdout.dataset }
  with:
    metric: f1
```

The block shuffles the raw columns of `data`, applies the preprocessing bundled in the package again, then predicts.
`groups` and `features` refer to raw column names. Columns of `data` that the package does not use are ignored.

- **Use data kept out of training.** [`std/preprocess.tabular`](preprocess.md) does not output a raw test set, so
  ingest a separate file (here the `holdout` block). Scores on training rows are misleading.
- **Filters are not applied again**: `filter` steps of the preprocessing do not remove rows from `data`.
- **The target is never shuffled.** It comes from the preprocessing (or the model); a different `target` in `with:` is
  an error. Features built from past target values, such as its lags, stay fixed and get no score.
- **Series keys are left out.** When a `lag`, `window` or `diff` step has `group_by`, shuffling an `order_by` or
  `group_by` column alone would create duplicate keys, so they are not scored and are listed in the `excluded`
  metadata. To score them, shuffle them together: `groups: { series: [station, day] }`.

## Result

```json
{
  "baseline": 0.89,
  "age.importance_mean": 0.142,
  "age.importance_std": 0.018,
  "contract.importance_mean": 0.031,
  "contract.importance_std": 0.009,
  "tenure.importance_mean": 0.0,
  "tenure.importance_std": 0.0
}
```

- `baseline` is the metric without shuffling.
- `importance_mean` is how much the metric gets **worse** on average (for `rmse` and `mae`, how much it grows).
  Around 0 means the model does not use the feature; small negative values are noise.
- The manifest metadata has `ranking`: features and groups from most to least important.
- Since the result is a metrics artifact, `mallops runs` and the [MLflow sink](lineage.md#mlflow) show it like any other metric.

## Notes

- **Cost**: `1 + features × n_repeats` prediction calls on the whole dataset (a group counts as one feature).
  `std/explain.package` also preprocesses the data each time. Narrow `features` or lower `n_repeats` for slow models.
- **Correlated features** can look less important than they are: shuffling one leaves its twin intact. Put them in a
  group.
- Results are reproducible: the same seed gives the same numbers, also when explaining only some features.
- `roc_auc` needs a binary model that gives probabilities; otherwise the block fails before shuffling.
