# `std/train.smartcore`

<!-- md:feature train-smartcore -->

Trains classic machine-learning models in pure Rust with [smartcore](https://smartcorelib.org/): no Python needed, to
train or to serve.

```yaml
model:
  use: std/train.smartcore
  in: { train: features.train }
  with:
    algorithm: random_forest_classifier
    seed: 42
    hyperparameters: { criterion: gini }
    search:                        # optional: pick the best values by cross-validation
      grid: { n_trees: [50, 100], max_depth: [4, 8] }
      folds: 5
      metric: f1
```

| `with:` | Default | Description |
|---|---|---|
| `algorithm` | required | see the table below |
| `target` | from `std/preprocess.tabular` | column to predict (not for `kmeans`) |
| `seed` | `0` | seed for random algorithms and for the cross-validation folds |
| `hyperparameters` | defaults below | settings of the algorithm |
| `search` | none | [grid search](#grid-search) |

Input: `train` features (Parquet). Output: `model`, a `model.json` whose flavor depends on the algorithm.
Version `0.2.0`.

## Algorithms

| `algorithm` | Task | Hyperparameters (default) |
|---|---|---|
| `logistic_regression` | classification | `alpha` (1.0) |
| `linear_regression` | regression | `solver`: `svd`/`qr` (`svd`) |
| `ridge` | regression | `alpha` (1.0), `solver`: `cholesky`/`svd` (`cholesky`), `normalize` (true) |
| `lasso` | regression | `alpha` (1.0), `normalize` (true), `tol` (1e-4), `max_iter` (1000) |
| `elastic_net` | regression | as `lasso`, plus `l1_ratio` (0.5) |
| `decision_tree_classifier` | classification | `criterion`: `gini`/`entropy`/`classification_error` (`gini`), `max_depth` (none), `min_samples_leaf` (1), `min_samples_split` (2) |
| `decision_tree_regressor` | regression | `max_depth`, `min_samples_leaf`, `min_samples_split` |
| `random_forest_classifier` | classification | as the decision tree, plus `n_trees` (100), `m` (√features) |
| `random_forest_regressor` | regression | as the decision tree, plus `n_trees` (10), `m` (√features) |
| `extra_trees_regressor` | regression | as `random_forest_regressor` |
| `xgboost_regressor` | regression | `n_estimators` (100), `max_depth` (6, max 64), `learning_rate` (0.3), `min_child_weight` (1), `lambda` (1.0), `gamma` (0.0), `base_score` (0.5), `subsample` (1.0) |
| `knn_classifier`, `knn_regressor` | both | `k` (3), `weight`: `uniform`/`distance`, `algorithm`: `cover_tree`/`linear_search` |
| `gaussian_nb` | classification | `priors` (from data) |
| `bernoulli_nb` | classification | `alpha` (1.0), `binarize` (0.0), `priors` |
| `kmeans` | clustering | `k` (**required**, ≥ 2), `max_iter` (100) |

Wrong or unknown hyperparameters are reported by `mallops validate`.
Logistic regression supports two or more classes; its flavor is `smartcore-logistic`, the four linear regressions share
`smartcore-linear`, the others are `smartcore-<algorithm>` with `-` instead of `_`.

Not available: SVM, multinomial and categorical naive Bayes, DBSCAN, agglomerative clustering, LDA, PCA (smartcore
cannot save or reload them reliably). PCA is planned in [#65](https://github.com/bighands2304/mallops/issues/65).

## Grid search

```yaml
search:
  grid: { n_trees: [50, 100], max_depth: [4, 8] }   # every combination (at most 10 000)
  folds: 5                                          # default 5
  metric: f1
```

Each combination is scored by k-fold cross-validation, then the best one is trained on the whole train set.

- `metric`: `accuracy`, `precision`, `recall`, `f1` (classification) or `rmse`, `mae`, `r2` (regression).
- `hyperparameters` gives the base values; the grid overrides them. On ties the first combination wins.
- Not available for `kmeans`.
- Folds are not stratified: with small or unbalanced data a fold can miss a class and fail. Use fewer folds.
- The scores of every combination are saved in the model's metadata (`search.scores`).

## Input data

- Features must be `bool`, `int64` or `float64`, without nulls or NaN: use
  [`std/preprocess.tabular`](preprocess.md) to encode text and fill missing values.
- Classification targets: integer, boolean or text, at least two classes. Regression targets: numbers.
- `kmeans` uses every column except the target recorded by preprocessing: drop label columns before training.
- The whole train set is loaded in memory.
- A message about *linearly dependent* features usually means a `one_hot` encoding plus an intercept: drop one column.

## The model file

`model.json` holds the feature names, the target, the classes and the trained parameters. Linear and logistic models are
plain coefficients:

```json
{
  "v": 1,
  "algorithm": "logistic_regression",
  "features": ["age", "plan_a"],
  "target": "churned",
  "intercept": -2.71,
  "coefficients": [1.11, -0.13],
  "classes": [false, true],
  "threshold": 0.5
}
```

Other algorithms store smartcore's own format with its version (`"framework_version": "0.7"`): a future smartcore
version may require retraining.

!!! warning "kNN and k-means contain training data"
    kNN models store **every training row**, and k-means stores the cluster of every row. Do not ship them if the
    training data is sensitive.

Same data, settings and seed give the same model on the same machine. Results can differ slightly across CPUs or operating systems.
Logistic regression does not report when it fails to converge (at most 1000 iterations).
