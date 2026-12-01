# 0010 — Smartcore model format

- Status: Accepted · 2026-12-01
- Partially supersedes: D14-2 / D28-1 (`#14`, `#28`) — canonical-only `model.json` and `predict-smartcore` without a `smartcore` dependency
- Refines: [0004](0004-agnostic-artifacts-and-flavors.md), [0007](0007-core-contracts-revision.md) (D7, D8)

## Context

`std/train.smartcore` (`#14`) initially supported only binary `logistic_regression` and `linear_regression`, serializing weights into a custom canonical `model.json` so `SmartcorePredictor` (`#28`) could run inference without depending on `smartcore` (D14-2, D28-1).

Issue `#54` extends `std/train.smartcore` to multiclass logistic regression, regularized linear models, decision trees, ensembles, kNN, Naive Bayes, and k-means. For non-linear models, `smartcore` 0.7 keeps fitted state private with no public getters (tree/forest/xgboost nodes, k-means centroids, kNN search trees). A custom canonical format is therefore infeasible without reimplementing the algorithms themselves.

We need a model format that preserves the portable canonical format where it works, supports the rest of `smartcore` without reimplementing algorithms, keeps trust and availability guarantees intact, and states clear dependency and scope boundaries.

## Decision

### D1 — Hybrid model format

- **Linear family (canonical `model.json`).**
  - `ridge`, `lasso`, and `elastic_net` write the same `v: 1` linear payload under the shared `smartcore-linear` flavor, distinguished by the `algorithm` field; `SmartcorePredictor` accepts the whole family under `smartcore-linear`.
  - Multiclass `logistic_regression` extends `smartcore-logistic` with schema `v: 2` containing `intercepts` (length `k`) and `coefficients_by_class` (`k × d`), using softmax inference and returning per-class `probabilities` keyed by the string representation of `classes` (`threshold` omitted). Binary `v: 1` payloads remain byte-identical and continue returning `probability` (`P(classes[1])`).
- **All other algorithms (native `smartcore` `serde` in a versioned wrapper).**
  - Decision tree (classifier/regressor), random forest (classifier/regressor), extra trees regressor, xgboost regressor, kNN (classifier/regressor), Gaussian and Bernoulli Naive Bayes, and k-means serialize `smartcore`'s own `serde` payload inside a mallops wrapper:
    ```json
    {
      "v": 2,
      "algorithm": "<algorithm>",
      "features": ["..."],
      "target": "...",
      "classes": ["..."],
      "framework_version": "0.7",
      "model": { "...": "smartcore serde payload" }
    }
    ```
    (`target` and `classes` are omitted when not applicable, e.g. regressors and clustering.)
  - Each native algorithm uses its own flavor `smartcore-<algorithm>` (for example `smartcore-random-forest-classifier`, `smartcore-kmeans`).
  - `framework_version` is pinned to the compiled `smartcore` minor version (`0.7`). `SmartcorePredictor` rejects any mismatch; cross-version compatibility is not guaranteed.
  - Native classifiers encode class labels as `u32` indices inside `smartcore`; the original labels are stored in the wrapper's `classes` field and mapped back on prediction.
  - `train-smartcore` and `predict-smartcore` share concrete type aliases in `smartcore_model.rs` so `PhantomData` generic parameters cannot diverge silently across serialization.
  - `predict-smartcore` now depends on `smartcore` (with its `serde` feature) to deserialize and execute native models.

### D2 — Dependencies and determinism

- Enabling `smartcore`'s `serde` feature pulls in transitive crates `typetag`, `typetag-impl`, `erased-serde`, `inventory`, and `once_cell` (all MIT/Apache-2.0, allowed by `deny.toml`).
- These dependencies live **only** behind optional `mallops-std` features (`train-smartcore`, `predict-smartcore`). [ADR-0007](0007-core-contracts-revision.md) D8 forbids `inventory` in `mallops-core` and for block registration; it does not forbid an optional ML backend in `mallops-std` from transitively depending on it.
- Avoiding `serde` via a custom canonical format is not just extra code — it is infeasible because `smartcore` 0.7 does not expose fitted internal state via public getters.
- `smartcore`'s `std_rand` feature stays disabled so fitting remains deterministic (an omitted `seed` defaults to `0`).

### D3 — Trust, availability, and data sensitivity

- **No code execution.** Deserializing a native `smartcore` JSON payload is data-only and never executes arbitrary code (`typetag` only maps tags to compiled `Kernel` implementations and is unreachable in scope). `executes_code = false` remains accurate under [ADR-0007](0007-core-contracts-revision.md) D7.
- **Availability.** Native `smartcore-*` payloads are trusted for availability only after structural validation; without it, a crafted `model.json` can cause an infinite loop (cyclic tree node indices) or panic (out-of-bounds `split_feature`, missing child) and hang a `mallops serve` worker. `SmartcorePredictor` therefore:
  1. validates tree node arrays on `serde_json::Value` before typed deserialization (every child index `> node_index` and `< nodes.len()`, `split_feature < features.len()`, children either both present or both absent), paired with the `framework_version` pin;
  2. runs native prediction inside `std::panic::catch_unwind`, mapping panics to `Error::Runtime`;
  3. runs native `predict_batch` on `tokio::task::spawn_blocking`.
- **Embedded training data.** `kNN` models serialize all training rows into `model.json` (and `k-means` serializes per-row training cluster assignments). Do **not** package or ship `kNN` or `k-means` models trained on sensitive data.

### D4 — Out-of-scope algorithms

The following `smartcore` algorithms are explicitly cut from `#54`:

- **SVC / SVR:** `smartcore` 0.7 marks `parameters` (which holds the kernel) as `serde(skip)` / `skip_deserializing`, so deserialized models panic on the first `predict`; `MultiClassSVC` does not derive `Serialize`, and no getters exist for support vectors. Blocked on an upstream fix.
- **Multinomial / Categorical Naive Bayes:** require unsigned integer feature matrices (`DenseMatrix<u32|u64>`), whereas `std/preprocess.tabular` outputs `f64` (and uses `-1` for unseen ordinal categories).
- **DBSCAN:** `smartcore` 0.7 assigns `0` to noise and `1..k` to clusters, and maps isolated unseen points with no neighbors to cluster `1` instead of noise.
- **Agglomerative clustering:** `smartcore` 0.7 has no `predict` method for unseen points.
- **LDA:** supervised decomposition requiring the target column inside `preprocess`.
- **PCA / SVD:** deferred to `#65` (separate decision on preprocess integration and `transform.json` format).

## Consequences

- `std/train.smartcore` covers classic tabular ML (linear, trees, ensembles, kNN, Naive Bayes, k-means) in pure Rust while keeping existing binary `v: 1` linear and logistic models loadable unchanged.
- `predict-smartcore` now compiles `smartcore` (`serde`) and its transitive dependencies (`typetag`, `typetag-impl`, `erased-serde`, `inventory`, `once_cell`) in `mallops-std`; `mallops-core` and builds without smartcore features are unaffected.
- Native `model.json` artifacts are coupled to the compiled `smartcore` minor version (`0.7`); minor upgrades require retraining or an explicit migration path.
- Structural validation and `catch_unwind` protect `mallops serve` against malformed native models while preserving `executes_code = false`.
- Reference documentation must warn that `kNN` and `k-means` packages embed training data.
- `std/train.smartcore` bumps `BlockSpec.version` to `0.2.0` to reflect the expanded format and algorithms.
- `SPEC.md`, `ARCHITECTURE.md`, and `docs/reference/` are updated in a separate task under `#54`.
