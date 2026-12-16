# `std/train.smartcore`

<!-- md:feature train-smartcore -->

Native classic machine-learning training block in Rust backed by [`smartcore`](https://smartcorelib.org/)
`0.7` (pure Rust, Apache-2.0, no BLAS). Behind the optional `train-smartcore` Cargo feature of
`mallops-std` (not in `default`). Block version: `0.2.0`.
See [SPEC FR-TRN-1](../SPEC.md#34-training) and [ADR-0010](../adr/0010-smartcore-model-format.md).

```yaml
blocks:
  model:
    use: std/train.smartcore
    in: { train: features.train }
    with:
      algorithm: random_forest_classifier
      target: churned
      seed: 42
      hyperparameters:
        criterion: gini
      search:
        grid:
          n_trees: [50, 100]
          max_depth: [4, 8]
        folds: 5
        metric: f1
```

For unsupervised clustering (`kmeans`):

```yaml
blocks:
  clusters:
    use: std/train.smartcore
    in: { train: features.train }
    with:
      algorithm: kmeans
      seed: 42
      hyperparameters:
        k: 4
        max_iter: 100
```

## Configuration (`with:`)

Unknown fields are rejected (`deny_unknown_fields`). `validate_config` uses the same parser as
`run`, so `mallops validate` catches configuration errors before execution, including every
`with.search` grid combination.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `algorithm` | string (`snake_case`) | required | Training algorithm (see table below). |
| `target` | non-empty string | none | Target column name for supervised algorithms. Falls back to `metadata["target"]` of the `train` input artifact if omitted; if both are set and differ, the run fails. **Forbidden for `kmeans`.** |
| `seed` | `u64` | `0` (effective) | Seed for randomized fits (trees, forests, extra trees, xgboost, k-means) and `with.search` k-fold shuffling. Recorded in `metadata.seed` only when explicitly set. Distinct from the node-level `seed:` ([SPEC §5](../SPEC.md#5-pipeline-definition-mallopsyaml)). |
| `hyperparameters` | object | `{}` | Algorithm-specific parameters (deserialized after `algorithm`; unknown keys rejected). When `with.search` is set, serves as the base overridden by each grid combination. |
| `search` | object | none | Optional grid search with k-fold cross-validation (`{ grid, folds?, metric }`). Not supported for `kmeans`. |

## Supported algorithms and hyperparameters

| Algorithm | Flavor | Task | Hyperparameters (defaults) |
|---|---|---|---|
| `logistic_regression` | `smartcore-logistic` | classification (binary & multiclass) | `alpha`: `f64` = `1.0` (`>= 0.0`) |
| `linear_regression` | `smartcore-linear` | regression | `solver`: `svd` \| `qr` = `svd` |
| `ridge` | `smartcore-linear` | regression | `alpha`: `f64` = `1.0` (`>= 0.0`), `solver`: `cholesky` \| `svd` = `cholesky`, `normalize`: `bool` = `true` |
| `lasso` | `smartcore-linear` | regression | `alpha`: `f64` = `1.0` (`>= 0.0`), `normalize`: `bool` = `true`, `tol`: `f64` = `1e-4` (`> 0.0`), `max_iter`: `usize` = `1000` (`> 0`) |
| `elastic_net` | `smartcore-linear` | regression | `alpha`: `f64` = `1.0` (`>= 0.0`), `l1_ratio`: `f64` = `0.5` (`[0.0, 1.0]`), `normalize`: `bool` = `true`, `tol`: `f64` = `1e-4` (`> 0.0`), `max_iter`: `usize` = `1000` (`> 0`) |
| `decision_tree_classifier` | `smartcore-decision-tree-classifier` | classification | `criterion`: `gini` \| `entropy` \| `classification_error` = `gini`, `max_depth`: `u16?` = `null`, `min_samples_leaf`: `usize` = `1` (`>= 1`), `min_samples_split`: `usize` = `2` (`>= 2`) |
| `decision_tree_regressor` | `smartcore-decision-tree-regressor` | regression | `max_depth`: `u16?` = `null`, `min_samples_leaf`: `usize` = `1` (`>= 1`), `min_samples_split`: `usize` = `2` (`>= 2`) |
| `random_forest_classifier` | `smartcore-random-forest-classifier` | classification | `criterion`: `gini` \| `entropy` \| `classification_error` = `gini`, `max_depth`: `u16?` = `null`, `min_samples_leaf`: `usize` = `1` (`>= 1`), `min_samples_split`: `usize` = `2` (`>= 2`), `n_trees`: `u16` = `100` (`>= 1`), `m`: `usize?` = `null` (`sqrt(n_features)`, `>= 1`) |
| `random_forest_regressor` | `smartcore-random-forest-regressor` | regression | `max_depth`: `u16?` = `null`, `min_samples_leaf`: `usize` = `1` (`>= 1`), `min_samples_split`: `usize` = `2` (`>= 2`), `n_trees`: `usize` = `10` (`>= 1`), `m`: `usize?` = `null` (`sqrt(n_features)`, `>= 1`) |
| `extra_trees_regressor` | `smartcore-extra-trees-regressor` | regression | `max_depth`: `u16?` = `null`, `min_samples_leaf`: `usize` = `1` (`>= 1`), `min_samples_split`: `usize` = `2` (`>= 2`), `n_trees`: `usize` = `10` (`>= 1`), `m`: `usize?` = `null` (`sqrt(n_features)`, `>= 1`) |
| `xgboost_regressor` | `smartcore-xgboost-regressor` | regression | `n_estimators`: `usize` = `100` (`>= 1`), `max_depth`: `u16` = `6` (`1..=64`: each level nests one JSON object in `model.json`), `learning_rate`: `f64` = `0.3` (`> 0.0`), `min_child_weight`: `usize` = `1`, `lambda`: `f64` = `1.0` (`>= 0.0`), `gamma`: `f64` = `0.0` (`>= 0.0`), `base_score`: `f64` = `0.5` (finite), `subsample`: `f64` = `1.0` (`(0.0, 1.0]`) |
| `knn_classifier` | `smartcore-knn-classifier` | classification | `k`: `usize` = `3` (`>= 1`), `weight`: `uniform` \| `distance` = `uniform`, `algorithm`: `cover_tree` \| `linear_search` = `cover_tree` (Euclidean distance) |
| `knn_regressor` | `smartcore-knn-regressor` | regression | `k`: `usize` = `3` (`>= 1`), `weight`: `uniform` \| `distance` = `uniform`, `algorithm`: `cover_tree` \| `linear_search` = `cover_tree` (Euclidean distance) |
| `gaussian_nb` | `smartcore-gaussian-nb` | classification | `priors`: `Vec<f64>?` = `null` (estimated from data; when set, non-empty, finite `>= 0.0`, summing to `1.0`) |
| `bernoulli_nb` | `smartcore-bernoulli-nb` | classification | `alpha`: `f64` = `1.0` (`>= 0.0`), `binarize`: `f64?` = `0.0` (finite or `null`), `priors`: `Vec<f64>?` = `null` (same constraints as `gaussian_nb`) |
| `kmeans` | `smartcore-kmeans` | clustering | `k`: `usize` (**required**, `>= 2`), `max_iter`: `usize` = `100` (`>= 1`) |

Validation rules:

- Cross-algorithm hyperparameter keys, unknown enum values, out-of-range or non-finite numbers,
  and empty `target` are rejected with `Error::Config`.
- Setting `target` on `kmeans` is rejected (`Error::Config`).
- `seed` is a top-level `with:` field, never a hyperparameter key.
- Strings containing `${secret:` anywhere in the config are rejected (as in
  [`std/external`](external.md)).

## Model selection (`with.search`)

`with.search` performs grid search with k-fold cross-validation using the block's `seed` (default
`0`), then refits the winning configuration on the full training set:

| Key | Type | Default | Constraints |
|---|---|---|---|
| `grid` | map of `string -> array` | required | Non-empty map of hyperparameter names to non-empty candidate value lists, at most 10 000 combinations in total. Each combination overrides `with.hyperparameters` (which must then be an object) and is validated with the algorithm's hyperparameter parser at configuration time (`mallops validate`). |
| `folds` | `usize` | `5` | Number of cross-validation folds (`>= 2`). |
| `metric` | string | required | Classification: `accuracy`, `precision`, `recall`, `f1` (`roc_auc` is excluded because a fold may omit a class). Binary targets score `precision`/`recall`/`f1` for the larger class of the whole target; multiclass targets always use macro averages over the classes observed in each fold. Regression: `rmse`, `mae`, `r2`. `rmse` and `mae` are minimized; all others are maximized. |

- **Order and ties:** grid combinations are generated as the Cartesian product with keys sorted
  lexicographically and candidate values in list order. Ties keep the first combination.
- **Not supported for clustering:** setting `with.search` with `kmeans` fails with `Error::Config`.
- **Folds are not stratified:** a shuffled fold can miss a class or have fewer rows than `k`. A fit
  that fails on a fold stops the search with an `Error::Runtime` prefixed with `search fold i/n:`
  (row counts in the message are the fold's, not the dataset's); use fewer `folds` or more rows.
- **Metadata:** when `with.search` is configured, `metadata.hyperparameters` records the winning
  effective hyperparameters, and `metadata.search` records:
  ```json
  {
    "metric": "f1",
    "folds": 5,
    "best": { "max_depth": 8, "n_trees": 100 },
    "scores": [
      { "params": { "max_depth": 4, "n_trees": 50 }, "mean": 0.84, "std": 0.03 }
    ]
  }
  ```
- **Determinism and caching:** k-fold shuffling and randomized fits use `with.seed` (default `0`),
  and `smartcore`'s `std_rand` feature stays disabled. Re-running an unchanged pipeline with
  `with.search` is served from the runtime cache (`NodeSummary.cached == true`), and two runs with
  the same `seed` on empty stores produce the same `ArtifactId`.

## Ports

- **Input:** `train` (required), `kind: features`, `format: parquet`.
- **Output:** `model`, `kind: model`, `format: json`.
  - The static `BlockSpec` advertises all 13 `smartcore-*` flavors from the table above.
  - `resolve_ports` narrows the output flavor to the single flavor matching `with.algorithm`
    (`ridge`, `lasso`, and `elastic_net` share `smartcore-linear`).

## Input data rules

- **Target resolution (supervised algorithms):** uses `with.target` when set, otherwise
  `metadata["target"]` (string) from the input artifact manifest. Missing in both is an error;
  **present in both with different values is an error**
  (`` with.target `<x>` differs from the input's metadata target `<y>` ``). The target column must
  exist in the Parquet schema.
- **Target exclusion (`kmeans`):** `with.target` is forbidden. If the input artifact manifest
  declares `metadata["target"]`, that column is excluded from the feature matrix if present; any
  other label column not declared as `metadata["target"]` must be dropped before training so it is
  not treated as a feature.
- **Feature columns:** every column other than the excluded target, in the input schema's order.
  Allowed Arrow types are `Boolean`, `Int64`, and `Float64` (cast to `f64`). Any other type fails
  with an error suggesting preprocessing with `encode` or `select`.
- **Values and shape:**
  - Null values fail with an error naming the column.
  - Non-finite values (`NaN`, `±inf`) fail with an error naming the column and row.
  - Empty datasets (`0` rows) or datasets with no feature columns fail.
  - `linear_regression` requires `rows >= features + 1`.
  - `knn_classifier`, `knn_regressor`, and `kmeans` require `rows >= k`.
- **Target types:**
  - Classifiers (`logistic_regression`, `decision_tree_classifier`, `random_forest_classifier`,
    `knn_classifier`, `gaussian_nb`, `bernoulli_nb`): `Int64`, `Boolean`, or `Utf8` (`Float64` is
    rejected). Distinct values are sorted (`Int64` numerically, `false < true` for `Boolean`, byte
    order for `Utf8`) and encoded internally as `u32` class indices (`0..k`). At least **2**
    distinct classes are required.
  - Regressors: `Int64` or `Float64` (cast to `f64`).
- **Post-fit checks and cancellation:** non-finite linear intercepts or coefficients fail after
  fitting. A singular-matrix error from `smartcore` reports
  `"features are linearly dependent (e.g. one_hot with all categories); drop a column"`.
  Cooperative cancellation (`ctx.cancel()`) is checked at run start, after fetching inputs, during
  Parquet reading, before and after search/fitting and between cross-validation fits, and before writing the output; an in-flight
  fit itself is not interruptible.

## Model format (`model.json`)

The output artifact payload is a single file, `model.json`, serialized with fixed field order (no
`HashMap`). Three schemas exist ([ADR-0010](../adr/0010-smartcore-model-format.md)):

### 1. Canonical linear (`v: 1`)

Used by `linear_regression`, `ridge`, `lasso`, `elastic_net` (`smartcore-linear`) and binary
`logistic_regression` (`smartcore-logistic`):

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

- `classes` and `threshold` are included **only** for binary `logistic_regression` and omitted for
  `linear_regression`, `ridge`, `lasso`, and `elastic_net`.
- `classes` keeps the JSON type of the target column (`int64`, `bool`, or `string`), sorted
  ascending.

### 2. Canonical multiclass logistic (`v: 2`)

Used by `logistic_regression` when the target has `k > 2` distinct classes (`smartcore-logistic`):

```json
{
  "v": 2,
  "algorithm": "logistic_regression",
  "features": ["age", "plan_a"],
  "target": "tier",
  "intercepts": [-1.2, 0.4, 0.8],
  "coefficients_by_class": [[0.5, -0.1], [-0.2, 0.3], [-0.3, -0.2]],
  "classes": ["basic", "plus", "pro"]
}
```

- `threshold` is omitted; [`SmartcorePredictor`](predictor.md#smartcorepredictor) computes softmax
  probabilities over `z[c] = intercepts[c] + Σ coefficients_by_class[c][i] * x[i]`.

### 3. Native smartcore wrapper (`v: 2`)

Used by all non-linear algorithms (`decision_tree_*`, `random_forest_*`, `extra_trees_regressor`,
`xgboost_regressor`, `knn_*`, `gaussian_nb`, `bernoulli_nb`, `kmeans`):

```json
{
  "v": 2,
  "algorithm": "random_forest_classifier",
  "features": ["age", "plan_a"],
  "target": "churned",
  "classes": [false, true],
  "framework_version": "0.7",
  "model": { "...": "smartcore serde payload" }
}
```

- `target` is omitted for `kmeans`; `classes` is present only for classifiers.
- `framework_version` is pinned to the compiled `smartcore` minor version (`"0.7"`).
  `SmartcorePredictor` rejects any mismatch; cross-version compatibility is not guaranteed.

!!! warning "Embedded training data"
    `knn_classifier` and `knn_regressor` serialize **all training rows** into `model.json`, and
    `kmeans` serializes per-row training cluster assignments (`_y`). Do not package or ship `kNN`
    or `kmeans` models trained on sensitive data.

## Manifest and `io_schema`

Output manifest fields:

- `kind`: `model`
- `format`: `json`
- `flavor`: matches the algorithm table above (all `smartcore-*` flavors are data-only formats
  with `executes_code = false`, allowed by default in `mallops serve`)
- `metadata`:
  - `algorithm`: `snake_case` algorithm name
  - `hyperparameters`: **effective** hyperparameters including defaults (and winning values when
    `with.search` is used)
  - `target`: target column name (omitted for `kmeans`)
  - `seed`: present only when `with.seed` is explicitly configured
  - `search`: present only when `with.search` is configured (`{ metric, folds, best, scores }`)
  - `framework`: `"smartcore"`
  - `framework_version`: `"0.7"`
  - No timestamps, run IDs, or block-written `parents` (the runtime injects `parents` on commit).

`io_schema` uses the same shape as the `transform` artifact from `std/preprocess.tabular`:

```json
{
  "input": [
    { "name": "age", "type": "int64" },
    { "name": "plan_a", "type": "float64" }
  ],
  "output": [
    { "name": "churned", "type": "bool" }
  ]
}
```

- `input`: feature columns with their **original** input types (`bool`, `int64`, or `float64`), in
  schema order.
- `output`: single entry — original target type (`int64`, `bool`, or `string`) for classifiers,
  `float64` for regressors, and `{ "name": "cluster", "type": "int64" }` for `kmeans`.

## Cache

`CachePolicy::Deterministic { extra_hash: None }`.

- Same inputs, config, node `seed:`, and block version hit the cache and produce the same
  `ArtifactId` on the same machine.
- Changing `with.seed` changes the config hash, manifest metadata, and randomized fits, producing
  a different `ArtifactId`.
- Upgrading `smartcore` or changing the `model.json` format requires bumping `BlockSpec.version`.

## Errors

| Situation | Error |
|---|---|
| Unknown field, invalid `algorithm`/enum, cross-algorithm hyperparameter key, out-of-range/non-finite parameter, empty `target`, `target` set on `kmeans`, missing `k` on `kmeans`, invalid `with.search` (empty grid, more than 10 000 combinations, `folds < 2`, invalid `metric`, an invalid grid combination, a non-object `hyperparameters` base, or `kmeans`), `${secret:` in config | `Error::Config` (in `mallops validate`, aggregated into `Error::Validation` under `blocks.<id>.with`) |
| Missing `target` (supervised), `with.target` differing from input `metadata["target"]`, or `target` absent from schema | `Error::Runtime` naming the target |
| Unsupported feature column type (not `Boolean`, `Int64`, or `Float64`) | `Error::Runtime` suggesting `encode`/`select` in preprocess |
| Null value in features or target | `Error::Runtime` naming the column |
| Non-finite (`NaN`/`±inf`) value | `Error::Runtime` naming the column and row |
| 0 rows, 0 features, `linear_regression` with `rows < features + 1`, or `knn_*`/`kmeans` with `rows < k` | `Error::Runtime` |
| Classifier with `Float64` target or `< 2` classes; regressor with target other than `Int64`/`Float64`; Naive Bayes `priors` length mismatch | `Error::Runtime` |
| Collinear / singular feature matrix | `Error::Runtime` (`"features are linearly dependent (e.g. one_hot with all categories); drop a column"`) |
| Non-finite linear intercept or coefficients after fit, or smartcore fit failure/panic | `Error::Runtime` |
| A fit failing on a `with.search` fold | `Error::Runtime` prefixed with `search fold i/n:` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |

## Known limitations

- **In-memory dense matrix:** the entire training dataset is loaded into memory as a dense `n × d`
  `f64` matrix.
- **Per-machine determinism:** an identical `ArtifactId` is guaranteed on the same machine, not
  bit-for-bit across different CPUs or operating systems.
- **No convergence signal for logistic regression:** LBFGS runs up to 1000 iterations and does not
  report non-convergence.
- **Native version coupling:** native `v: 2` models are coupled to `smartcore` `0.7`
  (`framework_version`); minor upgrades require retraining.
- **Embedded training rows:** `kNN` and `kmeans` payloads grow with the training set and embed
  training data (see warning above).

## Out-of-scope algorithms

The following `smartcore` algorithms are intentionally excluded ([ADR-0010 D4](../adr/0010-smartcore-model-format.md#d4-out-of-scope-algorithms)):

- **SVC / SVR:** `smartcore` 0.7 skips the kernel during deserialization (panics on `predict`), and
  `MultiClassSVC` does not derive `Serialize`.
- **Multinomial / Categorical Naive Bayes:** require unsigned integer feature matrices, whereas
  `std/preprocess.tabular` emits `f64` (and `-1` for unseen ordinal categories).
- **DBSCAN:** `smartcore` 0.7 maps isolated unseen points to cluster `1` instead of noise.
- **Agglomerative clustering:** no `predict` method for unseen points in `smartcore` 0.7.
- **LDA:** supervised decomposition requiring the target column inside preprocessing.
- **PCA / SVD:** deferred to issue `#65` (preprocessing integration and `transform.json` format).
