//! `with.search` of `std/train.smartcore` (#54): grid search over `hyperparameters` with k-fold
//! cross-validation seeded by the block `seed`, then a refit on the full training set.

use std::collections::{BTreeMap, BTreeSet};

use ::smartcore::linalg::basic::arrays::{Array, Array2};
use ::smartcore::model_selection::{BaseKFold, KFold};
use mallops_core::{CancelToken, Error};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{AlgorithmConfig, Target};
use crate::ingest::parse_config;
use crate::metrics::{self, CLASSIFICATION_METRICS, Label, REGRESSION_METRICS};
use crate::smartcore_model::{Algorithm, Task, native::Matrix};

const DEFAULT_FOLDS: usize = 5;

fn default_folds() -> usize {
    DEFAULT_FOLDS
}

/// Largest accepted `search.grid` (product of the value counts), checked before any candidate is
/// built.
const MAX_CANDIDATES: usize = 10_000;

// Validated `with.search`.
/// Grid search with k-fold cross-validation.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct SearchConfig {
    /// Candidate values of each hyperparameter, by name. Every combination is tried (at most
    /// 10000), on top of `hyperparameters`.
    pub(crate) grid: BTreeMap<String, Vec<Value>>,
    /// Number of cross-validation folds (`>= 2`, default `5`).
    #[serde(default = "default_folds")]
    pub(crate) folds: usize,
    /// Metric that picks the best combination: `accuracy`, `precision`, `recall` or `f1` for a
    /// classifier, `rmse`, `mae` or `r2` for a regressor.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("enum" = [classification_metrics(), REGRESSION_METRICS.to_vec()].concat()))
    )]
    pub(crate) metric: String,
    /// Every grid combination merged over `with.hyperparameters` and parsed, in grid order
    /// (filled by [`SearchConfig::parse`]).
    #[serde(skip)]
    pub(crate) candidates: Vec<Candidate>,
}

/// Classification metrics `search` can score. Scoring uses `predict` only: a fold can miss a
/// class, so no `roc_auc`.
fn classification_metrics() -> Vec<&'static str> {
    CLASSIFICATION_METRICS
        .iter()
        .copied()
        .filter(|m| *m != "roc_auc")
        .collect()
}

/// One grid combination: its parameters and the parsed algorithm config.
pub(crate) type Candidate = (BTreeMap<String, Value>, AlgorithmConfig);

impl SearchConfig {
    /// Deserializes and validates `with.search` for `algorithm`, including every grid combination
    /// merged over `hyperparameters`; every error is an [`Error::Config`]. Clustering is not
    /// supported.
    pub(crate) fn parse(
        value: &Value,
        algorithm: Algorithm,
        hyperparameters: Option<&Value>,
    ) -> Result<Self, Error> {
        let mut search: Self = parse_config(value)?;
        let metrics: Vec<&str> = match algorithm.task() {
            Task::Classification => classification_metrics(),
            Task::Regression => REGRESSION_METRICS.to_vec(),
            Task::Clustering => {
                return Err(Error::Config(format!(
                    "`search` is not supported for `{algorithm}`"
                )));
            }
        };
        if search.grid.is_empty() {
            return Err(Error::Config("search.grid must not be empty".into()));
        }
        if let Some((name, _)) = search.grid.iter().find(|(_, values)| values.is_empty()) {
            return Err(Error::Config(format!(
                "search.grid.{name} must list at least one value"
            )));
        }
        if search.folds < 2 {
            return Err(Error::Config(format!(
                "search.folds must be >= 2, got {}",
                search.folds
            )));
        }
        if !metrics.contains(&search.metric.as_str()) {
            return Err(Error::Config(format!(
                "search.metric for `{algorithm}` must be one of {metrics:?}, got `{}`",
                search.metric
            )));
        }
        let combinations = search
            .grid
            .values()
            .try_fold(1usize, |acc, v| acc.checked_mul(v.len()));
        if combinations.is_none_or(|n| n > MAX_CANDIDATES) {
            return Err(Error::Config(format!(
                "search.grid has more than {MAX_CANDIDATES} combinations"
            )));
        }
        search.candidates = candidates(&search.grid, algorithm, hyperparameters)?;
        Ok(search)
    }
}

/// Parses each combination of `grid` (keys sorted, values in order) merged over
/// `hyperparameters` with `super::parse_algorithm`; every error is an [`Error::Config`].
fn candidates(
    grid: &BTreeMap<String, Vec<Value>>,
    algorithm: Algorithm,
    hyperparameters: Option<&Value>,
) -> Result<Vec<Candidate>, Error> {
    // Not unreachable: serde also deserializes the typed hyperparameters from an array.
    let base = match hyperparameters {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => {
            return Err(Error::Config("hyperparameters must be an object".into()));
        }
    };
    cartesian_grid(grid)
        .into_iter()
        .map(|params| {
            let mut merged = base.clone();
            for (k, v) in &params {
                merged.insert(k.clone(), v.clone());
            }
            let cfg = super::parse_algorithm(algorithm, Some(Value::Object(merged))).map_err(
                |e| match e {
                    Error::Config(msg) => {
                        let obj = Value::Object(
                            params.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                        );
                        Error::Config(format!("invalid search.grid combination {obj}: {msg}"))
                    }
                    other => other,
                },
            )?;
            Ok((params, cfg))
        })
        .collect()
}

#[derive(Serialize)]
struct ScoreEntry {
    params: BTreeMap<String, Value>,
    mean: f64,
    std: f64,
}

#[derive(Serialize)]
struct SearchReport<'a> {
    metric: &'a str,
    folds: usize,
    best: BTreeMap<String, Value>,
    scores: Vec<ScoreEntry>,
}

struct Fold {
    x_train: Matrix,
    y_train: Target,
    x_test: Matrix,
    y_test: Target,
}

fn normalize_neg_zero(value: &Value) -> Value {
    match value {
        Value::Number(n) if n.is_f64() && n.as_f64() == Some(0.0) => Value::from(0.0_f64),
        Value::Array(items) => Value::Array(items.iter().map(normalize_neg_zero).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), normalize_neg_zero(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Cartesian product of `grid` in stable order: keys sorted (via `BTreeMap`), values in the order
/// given.
fn cartesian_grid(grid: &BTreeMap<String, Vec<Value>>) -> Vec<BTreeMap<String, Value>> {
    let mut combos = vec![BTreeMap::new()];
    for (key, values) in grid {
        let mut next = Vec::with_capacity(combos.len().saturating_mul(values.len()));
        for combo in &combos {
            for val in values {
                let mut c = combo.clone();
                c.insert(key.clone(), normalize_neg_zero(val));
                next.push(c);
            }
        }
        combos = next;
    }
    combos
}

/// Adds `search fold i/n: ` to the message of a fold fit error.
fn fold_error(e: Error, i: usize, n: usize) -> Error {
    match e {
        Error::Runtime(m) => Error::Runtime(format!("search fold {}/{n}: {m}", i + 1)),
        other => other,
    }
}

fn take_target(y: &Target, idx: &[usize]) -> Target {
    match y {
        Target::Classes(ys) => Target::Classes(idx.iter().map(|&i| ys[i]).collect()),
        Target::Values(ys) => Target::Values(idx.iter().map(|&i| ys[i]).collect()),
        Target::None => Target::None,
    }
}

fn score_fold(
    y_true: &Target,
    y_pred: &[f64],
    metric: &str,
    positive: Option<&Label>,
) -> Result<f64, Error> {
    let values = match y_true {
        Target::Classes(ys) => {
            let truth: Vec<Label> = ys.iter().map(|&c| Label::I64(i64::from(c))).collect();
            // ponytail: every classifier `FittedModel::predict` returns `f64::from(u32)` indices.
            let preds: Vec<Label> = y_pred.iter().map(|&v| Label::I64(v as i64)).collect();
            match positive {
                Some(_) => metrics::classification(&truth, &preds, None, positive)?.values,
                // Multiclass target: always macro over the fold's classes, even when the fold
                // observes only one or two of them.
                None => {
                    let correct = truth.iter().zip(&preds).filter(|(t, p)| t == p).count();
                    let (p, r, f) = metrics::macro_prf(&truth, &preds);
                    BTreeMap::from([
                        ("accuracy".to_owned(), correct as f64 / truth.len() as f64),
                        ("precision".to_owned(), p),
                        ("recall".to_owned(), r),
                        ("f1".to_owned(), f),
                    ])
                }
            }
        }
        Target::Values(ys) => metrics::regression(ys, y_pred)?.values,
        Target::None => {
            return Err(Error::Runtime(
                "internal error: search scoring requires a supervised target".into(),
            ));
        }
    };
    values.get(metric).copied().ok_or_else(|| {
        Error::Runtime(format!(
            "metric `{metric}` is not available for cross-validation scoring"
        ))
    })
}

/// Runs the grid search on `x` / `y`.
///
/// Each of `search.candidates` is scored by k-fold CV (`super::fit_native` +
/// [`FittedModel::predict`](super::FittedModel::predict)); ties keep the first combination.
///
/// Returns the best config (the caller refits it on the full set) and the `search` metadata
/// object `{metric, folds, best, scores: [{params, mean, std}]}`.
pub(crate) fn run(
    search: &SearchConfig,
    x: &Matrix,
    y: &Target,
    seed: u64,
    cancel: &CancelToken,
) -> Result<(AlgorithmConfig, Value), Error> {
    let (nrows, _) = x.shape();
    if nrows < search.folds {
        return Err(Error::Runtime(format!(
            "cannot run {}-fold cross-validation on {nrows} row(s)",
            search.folds
        )));
    }

    // For binary classification fix the positive class from the full target (larger class index,
    // matching `evaluate.classification`) so a fold missing one class still scores cleanly; a
    // multiclass target (`None`) is always scored with macro averages.
    let binary_positive = match y {
        Target::Classes(ys) => {
            let distinct: BTreeSet<u32> = ys.iter().copied().collect();
            if distinct.len() == 2 {
                distinct
                    .into_iter()
                    .next_back()
                    .map(|c| Label::I64(i64::from(c)))
            } else {
                None
            }
        }
        Target::Values(_) | Target::None => None,
    };

    let cv = KFold::default()
        .with_n_splits(search.folds)
        .with_shuffle(true)
        .with_seed(Some(seed));
    let folds: Vec<Fold> = cv
        .split(x)
        .map(|(train_idx, test_idx)| Fold {
            x_train: x.take(&train_idx, 0),
            y_train: take_target(y, &train_idx),
            x_test: x.take(&test_idx, 0),
            y_test: take_target(y, &test_idx),
        })
        .collect();

    let minimize = metrics::LOWER_IS_BETTER.contains(&search.metric.as_str());
    let mut scores = Vec::with_capacity(search.candidates.len());
    let mut best_idx = 0usize;
    let mut best_score = f64::NEG_INFINITY;

    for (idx, (params, cfg)) in search.candidates.iter().enumerate() {
        let mut fold_scores = Vec::with_capacity(folds.len());
        for (i, fold) in folds.iter().enumerate() {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            // Folds are not stratified: name the fold, the data in the message is the fold's.
            let fitted = super::fit_native(cfg, &fold.x_train, &fold.y_train, seed)
                .map_err(|e| fold_error(e, i, search.folds))?;
            let preds = fitted.predict(&fold.x_test)?;
            let score = score_fold(
                &fold.y_test,
                &preds,
                &search.metric,
                binary_positive.as_ref(),
            )?;
            fold_scores.push(score);
        }
        let n = fold_scores.len() as f64;
        let mean = fold_scores.iter().sum::<f64>() / n;
        let variance = fold_scores
            .iter()
            .map(|s| {
                let d = s - mean;
                d * d
            })
            .sum::<f64>()
            / n;
        let std = variance.sqrt();
        if !mean.is_finite() || !std.is_finite() {
            return Err(Error::Runtime(format!(
                "cross-validation metric `{}` produced a non-finite aggregate (mean={mean}, std={std})",
                search.metric
            )));
        }
        // `mean` is finite, so the first combination always wins over -inf; strict inequality:
        // ties keep the first combination.
        let score = if minimize { -mean } else { mean };
        if score > best_score {
            best_score = score;
            best_idx = idx;
        }
        scores.push(ScoreEntry {
            params: params.clone(),
            mean,
            std,
        });
    }

    let (best_params, best_config) = search.candidates[best_idx].clone();
    let report = SearchReport {
        metric: &search.metric,
        folds: search.folds,
        best: best_params,
        scores,
    };
    let report_json = serde_json::to_value(&report)
        .map_err(|e| Error::Runtime(format!("failed to serialize search metadata: {e}")))?;
    Ok((best_config, report_json))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchIterator};
    use mallops_core::{
        ArtifactId, ArtifactKind, ArtifactStore, Block, BlockOutcome, BlockRegistry, BlockSpec,
        BoxFuture, CachePolicy, CancelSource, Context, DraftPayload, Error, Inputs, Manifest,
        MemoryStore, OutputDraft, OutputDrafts, PipelineBuilder, Port, RunSummary, Runtime,
        RuntimeConfig, Stage, Status,
    };
    use serde_json::{Value, json};

    use super::super::tests::{
        read_model_json, run_block, separable_logistic_batch_int64,
        separable_multiclass_batch_string, store_features,
    };
    use super::super::{MODEL, TRAIN, TrainSmartcore};
    use crate::ingest::{DATA_FILE, write_parquet};

    /// `y = 2*x1 - 3*x2`, 20 rows: small `alpha` beats heavy shrinkage (`alpha = 100`).
    fn linear_batch_20() -> RecordBatch {
        let x1: Vec<f64> = (0..20).map(|i| f64::from(i) * 0.5 - 4.0).collect();
        let x2: Vec<f64> = (0..20).map(|i| f64::from((i * 3) % 7) - 3.0).collect();
        let y: Vec<f64> = x1
            .iter()
            .zip(&x2)
            .map(|(&a, &b)| 2.0 * a - 3.0 * b)
            .collect();
        RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2)) as _),
            ("y", Arc::new(Float64Array::from(y)) as _),
        ])
        .unwrap()
    }

    /// 1D band (`y = 1` for `|x| <= 1`, `y = 0` outside), 30 rows: a depth-1 stump cannot separate
    /// the middle band from both tails, while `max_depth >= 2` separates it cleanly.
    fn band_classification_batch() -> RecordBatch {
        let mut x1 = Vec::with_capacity(30);
        let mut x2 = Vec::with_capacity(30);
        let mut y = Vec::with_capacity(30);
        for i in 0..10 {
            x1.push(-5.0 + f64::from(i) * 0.25);
            x2.push(f64::from(i % 3));
            y.push(0i64);
        }
        for i in 0..10 {
            x1.push(-0.45 + f64::from(i) * 0.1);
            x2.push(f64::from(i % 3));
            y.push(1i64);
        }
        for i in 0..10 {
            x1.push(2.75 + f64::from(i) * 0.25);
            x2.push(f64::from(i % 3));
            y.push(0i64);
        }
        RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2)) as _),
            ("y", Arc::new(Int64Array::from(y)) as _),
        ])
        .unwrap()
    }

    /// Uncacheable test source emitting a `Features` Parquet artifact with `metadata.target`.
    struct FeaturesSrc {
        spec: BlockSpec,
        batch: RecordBatch,
        target: &'static str,
    }

    impl Block for FeaturesSrc {
        fn spec(&self) -> &BlockSpec {
            &self.spec
        }

        fn cache_policy<'a>(&'a self, _: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
            Box::pin(async { Ok(CachePolicy::Uncacheable) })
        }

        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            let batch = self.batch.clone();
            let target = self.target;
            Box::pin(async move {
                let path = ctx.workdir().join(DATA_FILE);
                let cancel = CancelSource::new().token();
                let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
                write_parquet(iter, &path, &path, &cancel)?;
                let manifest = Manifest::new(ArtifactKind::Features, "parquet")
                    .with_metadata_entry("target", json!(target));
                Ok(BlockOutcome::Produced(OutputDrafts::new().with(
                    "features",
                    OutputDraft::new(manifest, DraftPayload::File(path)),
                )))
            })
        }
    }

    async fn run_train_pipeline(
        store: &Arc<MemoryStore>,
        batch: RecordBatch,
        target: &'static str,
        train_with: Value,
    ) -> RunSummary {
        let mut reg = BlockRegistry::new();
        reg.register(Arc::new(FeaturesSrc {
            spec: BlockSpec::new("t/features", "1", Stage::Preprocess)
                .with_output(Port::new("features", ArtifactKind::Features).with_format("parquet")),
            batch,
            target,
        }))
        .unwrap();
        reg.register(Arc::new(TrainSmartcore::new())).unwrap();

        let mut b = PipelineBuilder::new("search");
        b.block("feat", "t/features".parse().unwrap());
        b.block("train", "std/train.smartcore".parse().unwrap())
            .input(TRAIN, "feat.features")
            .with(train_with);
        let pipeline = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&pipeline).await.unwrap()
    }

    #[tokio::test]
    async fn search_ridge_selects_best_and_orders_scores() {
        let store = Arc::new(MemoryStore::new());
        let batch = linear_batch_20();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let (_w, drafts) = run_block(
            &store,
            &inputs,
            json!({
                "algorithm": "ridge",
                "seed": 11,
                "hyperparameters": { "normalize": false },
                "search": {
                    "grid": {
                        "solver": ["svd", "cholesky"],
                        "alpha": [100.0, 1e-4]
                    },
                    "folds": 4,
                    "metric": "rmse"
                }
            }),
        )
        .await
        .unwrap();

        let draft = drafts.get(MODEL).unwrap();
        let search = draft.manifest.metadata.get("search").unwrap();
        assert_eq!(search["metric"], json!("rmse"));
        assert_eq!(search["folds"], json!(4));

        // Keys sorted (`alpha` < `solver`), values in the order given.
        let scores = search["scores"].as_array().unwrap();
        let got_params: Vec<&Value> = scores.iter().map(|s| &s["params"]).collect();
        assert_eq!(
            got_params,
            vec![
                &json!({ "alpha": 100.0, "solver": "svd" }),
                &json!({ "alpha": 100.0, "solver": "cholesky" }),
                &json!({ "alpha": 1e-4, "solver": "svd" }),
                &json!({ "alpha": 1e-4, "solver": "cholesky" }),
            ]
        );
        for s in scores {
            let mean = s["mean"].as_f64().unwrap();
            let std = s["std"].as_f64().unwrap();
            assert!(mean.is_finite() && mean >= 0.0, "{s}");
            assert!(std.is_finite() && std >= 0.0, "{s}");
        }

        // `rmse` is minimized: `alpha = 1e-4` beats `alpha = 100.0` by orders of magnitude.
        assert_eq!(search["best"]["alpha"], json!(1e-4));
        assert!(scores[2]["mean"].as_f64().unwrap() < scores[0]["mean"].as_f64().unwrap());

        // Best config overrides `alpha` / `solver` while preserving `normalize: false`.
        let hp = draft.manifest.metadata.get("hyperparameters").unwrap();
        assert_eq!(hp["alpha"], json!(1e-4));
        assert_eq!(hp["normalize"], json!(false));
        assert_eq!(hp["solver"], search["best"]["solver"]);

        // Refit on the full training set recovers y = 2*x1 - 3*x2 closely (normalize=false -> intercept 0).
        let model = read_model_json(draft);
        assert_eq!(model["intercept"].as_f64().unwrap(), 0.0);
        assert!((model["coefficients"][0].as_f64().unwrap() - 2.0).abs() < 1e-2);
        assert!((model["coefficients"][1].as_f64().unwrap() - (-3.0)).abs() < 1e-2);
    }

    #[tokio::test]
    async fn search_logistic_binary_and_multiclass() {
        let store = Arc::new(MemoryStore::new());
        let batch = separable_logistic_batch_int64();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let (_w, drafts) = run_block(
            &store,
            &inputs,
            json!({
                "algorithm": "logistic_regression",
                "seed": 7,
                "search": {
                    "grid": { "alpha": [0.1, 1.0, 10.0] },
                    "folds": 4,
                    "metric": "f1"
                }
            }),
        )
        .await
        .unwrap();

        let draft = drafts.get(MODEL).unwrap();
        let search = draft.manifest.metadata.get("search").unwrap();
        assert_eq!(search["metric"], json!("f1"));
        assert_eq!(search["folds"], json!(4));
        let scores = search["scores"].as_array().unwrap();
        assert_eq!(scores.len(), 3);
        assert_eq!(scores[0]["params"], json!({ "alpha": 0.1 }));
        assert_eq!(scores[1]["params"], json!({ "alpha": 1.0 }));
        assert_eq!(scores[2]["params"], json!({ "alpha": 10.0 }));
        // Winner matches the first score achieving the maximum mean (ties keep first).
        let max_mean = scores
            .iter()
            .map(|s| s["mean"].as_f64().unwrap())
            .fold(f64::NEG_INFINITY, f64::max);
        let first_best = scores
            .iter()
            .find(|s| s["mean"].as_f64().unwrap() == max_mean)
            .unwrap();
        assert_eq!(search["best"], first_best["params"]);
        assert_eq!(
            draft.manifest.metadata["hyperparameters"]["alpha"],
            search["best"]["alpha"]
        );

        // Multiclass logistic with `with.search` (macro-averaged `f1`).
        let mc_batch = separable_multiclass_batch_string();
        let mc_inputs = store_features(&store, &mc_batch, Some("y")).await;
        let (_w2, mc_drafts) = run_block(
            &store,
            &mc_inputs,
            json!({
                "algorithm": "logistic_regression",
                "seed": 3,
                "search": {
                    "grid": { "alpha": [0.1, 1.0] },
                    "folds": 3,
                    "metric": "f1"
                }
            }),
        )
        .await
        .unwrap();
        let mc_search = &mc_drafts.get(MODEL).unwrap().manifest.metadata["search"];
        assert_eq!(mc_search["scores"].as_array().unwrap().len(), 2);
        assert!(mc_search["scores"][0]["mean"].as_f64().unwrap() > 0.8);
    }

    #[tokio::test]
    async fn search_decision_tree_picks_better_depth_and_breaks_ties_first() {
        let store = Arc::new(MemoryStore::new());
        let batch = band_classification_batch();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let (_w, drafts) = run_block(
            &store,
            &inputs,
            json!({
                "algorithm": "decision_tree_classifier",
                "seed": 42,
                "search": {
                    "grid": { "max_depth": [1, 3, 5] },
                    "folds": 5,
                    "metric": "accuracy"
                }
            }),
        )
        .await
        .unwrap();

        let draft = drafts.get(MODEL).unwrap();
        let search = &draft.manifest.metadata["search"];
        let scores = search["scores"].as_array().unwrap();
        assert_eq!(scores.len(), 3);
        let acc_d1 = scores[0]["mean"].as_f64().unwrap();
        let acc_d3 = scores[1]["mean"].as_f64().unwrap();
        let acc_d5 = scores[2]["mean"].as_f64().unwrap();
        assert!(
            acc_d3 > acc_d1,
            "depth 3 ({acc_d3}) must beat depth 1 ({acc_d1}) on 1D band data"
        );
        // Depth 3 and depth 5 tie on this clean band -> tie keeps the first (`max_depth: 3`).
        assert_eq!(acc_d3, acc_d5);
        assert_eq!(search["best"], json!({ "max_depth": 3 }));
        assert_eq!(
            draft.manifest.metadata["hyperparameters"]["max_depth"],
            json!(3)
        );
    }

    #[tokio::test]
    async fn search_random_forest_is_deterministic_across_empty_stores() {
        let cfg = json!({
            "algorithm": "random_forest_classifier",
            "seed": 42,
            "search": {
                "grid": {
                    "max_depth": [1, 3],
                    "n_trees": [5, 10]
                },
                "folds": 3,
                "metric": "accuracy"
            }
        });

        let mut model_ids: Vec<ArtifactId> = Vec::new();
        for _ in 0..2 {
            let store = Arc::new(MemoryStore::new());
            let summary =
                run_train_pipeline(&store, band_classification_batch(), "y", cfg.clone()).await;
            assert!(summary.is_success(), "{summary:?}");
            let id = summary.nodes["train"].outputs[MODEL];
            let artifact = store.get(&id).await.unwrap().unwrap();
            assert_eq!(
                artifact.manifest().metadata["search"]["scores"]
                    .as_array()
                    .unwrap()
                    .len(),
                4
            );
            model_ids.push(id);
        }
        assert_eq!(
            model_ids[0], model_ids[1],
            "same seed on two empty stores must produce the same model ArtifactId"
        );
    }

    /// AC4 (#54): re-running an unchanged pipeline with a grid search serves the train node from
    /// cache (`NodeSummary.cached`).
    #[tokio::test]
    async fn search_pipeline_rerun_is_served_from_cache() {
        let store = Arc::new(MemoryStore::new());
        let with = json!({
            "algorithm": "random_forest_classifier",
            "seed": 42,
            "search": {
                "grid": { "max_depth": [1, 3], "n_trees": [5] },
                "folds": 3,
                "metric": "accuracy"
            }
        });

        let first =
            run_train_pipeline(&store, band_classification_batch(), "y", with.clone()).await;
        assert!(first.is_success(), "{first:?}");
        assert!(!first.nodes["train"].cached);

        let second = run_train_pipeline(&store, band_classification_batch(), "y", with).await;
        assert_eq!(second.nodes["train"].status, Status::Succeeded);
        assert!(second.nodes["train"].cached);
        assert_eq!(
            first.nodes["train"].outputs[MODEL],
            second.nodes["train"].outputs[MODEL]
        );

        // Changing `seed` (part of the config) invalidates the cache key.
        let third = run_train_pipeline(
            &store,
            band_classification_batch(),
            "y",
            json!({
                "algorithm": "random_forest_classifier",
                "seed": 99,
                "search": {
                    "grid": { "max_depth": [1, 3], "n_trees": [5] },
                    "folds": 3,
                    "metric": "accuracy"
                }
            }),
        )
        .await;
        assert!(third.is_success(), "{third:?}");
        assert!(!third.nodes["train"].cached);
    }

    #[test]
    fn grid_limit_is_exact_and_overflow_is_rejected() {
        use crate::smartcore_model::Algorithm::Ridge;
        let parse = |grid: Value| {
            super::SearchConfig::parse(&json!({"grid": grid, "metric": "rmse"}), Ridge, None)
        };
        let vals = |n: usize| (1..=n).map(|i| json!(i as f64)).collect::<Vec<_>>();
        assert!(parse(json!({"alpha": vals(10_000)})).is_ok());
        for grid in [
            json!({"alpha": vals(10_001)}),
            // 2^64 wraps to 0 with wrapping_mul: the limit check must not see that.
            Value::Object(
                (0..64)
                    .map(|i| (format!("k{i}"), Value::from(vals(2))))
                    .collect(),
            ),
        ] {
            let err = parse(grid).unwrap_err();
            assert!(
                matches!(&err, Error::Config(m) if m.contains("10000 combinations")),
                "{err}"
            );
        }
    }

    #[test]
    fn run_stops_before_the_first_fit_when_cancelled() {
        use super::super::Target;
        use ::smartcore::linalg::basic::matrix::DenseMatrix;

        let cfg = json!({"grid": {"alpha": [0.1, 1.0]}, "metric": "rmse"});
        let search =
            super::SearchConfig::parse(&cfg, crate::smartcore_model::Algorithm::Ridge, None)
                .unwrap();
        let rows: Vec<Vec<f64>> = (0..10).map(|i| vec![f64::from(i)]).collect();
        let x = DenseMatrix::from_2d_vec(&rows).unwrap();
        let y = Target::Values((0..10).map(f64::from).collect());
        let source = CancelSource::new();
        source.cancel();
        let err = super::run(&search, &x, &y, 1, &source.token()).unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err}");
    }

    #[test]
    fn score_fold_multiclass_target_is_macro_on_a_two_class_fold() {
        use super::super::Target;
        use super::score_fold;

        // A fold of a 3-class target that observes only classes 0 and 1.
        let truth = Target::Classes(vec![0, 0, 1, 1]);
        let preds = [0.0, 1.0, 1.0, 1.0];
        // class 0: p = 1, r = 0.5, f1 = 2/3; class 1: p = 2/3, r = 1, f1 = 0.8.
        let f1 = score_fold(&truth, &preds, "f1", None).unwrap();
        assert!((f1 - (2.0 / 3.0 + 0.8) / 2.0).abs() < 1e-12, "{f1}");
        let precision = score_fold(&truth, &preds, "precision", None).unwrap();
        assert!(
            (precision - (1.0 + 2.0 / 3.0) / 2.0).abs() < 1e-12,
            "{precision}"
        );
        assert_eq!(score_fold(&truth, &preds, "accuracy", None).unwrap(), 0.75);
        // A fold observing a single class still scores.
        let one = Target::Classes(vec![2, 2]);
        assert_eq!(score_fold(&one, &[2.0, 2.0], "f1", None).unwrap(), 1.0);
    }

    /// B2 (#54): with 18 rows and 9 folds every fold sees at most 2 of the 3 classes.
    #[tokio::test]
    async fn search_multiclass_with_small_folds_scores_macro() {
        let store = Arc::new(MemoryStore::new());
        let batch = separable_multiclass_batch_string();
        let inputs = store_features(&store, &batch, Some("y")).await;
        for metric in ["accuracy", "f1"] {
            let (_w, drafts) = run_block(
                &store,
                &inputs,
                json!({
                    "algorithm": "decision_tree_classifier",
                    "search": { "grid": { "max_depth": [3] }, "folds": 9, "metric": metric }
                }),
            )
            .await
            .unwrap();
            let search = &drafts.get(MODEL).unwrap().manifest.metadata["search"];
            let mean = search["scores"][0]["mean"].as_f64().unwrap();
            assert!((0.0..=1.0).contains(&mean), "{metric}: {search}");
        }
    }

    #[tokio::test]
    async fn search_invalid_grid_values_and_too_few_rows() {
        let store = Arc::new(MemoryStore::new());
        let batch = separable_logistic_batch_int64();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let invalid = [
            json!({
                "algorithm": "logistic_regression",
                "search": { "grid": { "alpha": [0.1, -1.0] }, "folds": 3, "metric": "f1" }
            }),
            json!({
                "algorithm": "logistic_regression",
                "search": { "grid": { "unknown_hp": [1.0] }, "folds": 3, "metric": "f1" }
            }),
            json!({
                "algorithm": "decision_tree_classifier",
                "search": { "grid": { "max_depth": ["deep"] }, "folds": 3, "metric": "accuracy" }
            }),
        ];
        for cfg in invalid.into_iter().chain([json!({
            // A non-object base cannot be merged with the grid.
            "algorithm": "logistic_regression",
            "hyperparameters": [0.5],
            "search": { "grid": { "alpha": [0.1] }, "folds": 3, "metric": "f1" }
        })]) {
            // Grid values are checked by `mallops validate`, before any data is read.
            let err = TrainSmartcore::new().validate_config(&cfg).unwrap_err();
            assert!(
                matches!(err, Error::Config(_)),
                "expected Error::Config for {cfg}, got {err:?}"
            );
            let err = run_block(&store, &inputs, cfg.clone()).await.unwrap_err();
            assert!(
                matches!(err, Error::Config(_)),
                "expected Error::Config for {cfg}, got {err:?}"
            );
        }

        // A fold fit error names the fold: 15 training rows per fold < k = 17 <= 20 rows.
        let err = run_block(
            &store,
            &inputs,
            json!({
                "algorithm": "knn_classifier",
                "hyperparameters": { "k": 17 },
                "search": { "grid": { "weight": ["uniform"] }, "folds": 4, "metric": "accuracy" }
            }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.starts_with("search fold 1/4: ") && m.ends_with("has 15")),
            "{err:?}"
        );

        // Fewer rows than folds -> Error::Runtime.
        let tiny = batch.slice(8, 4); // two rows of each class
        let tiny_inputs = store_features(&store, &tiny, Some("y")).await;
        let err = run_block(
            &store,
            &tiny_inputs,
            json!({
                "algorithm": "decision_tree_classifier",
                "search": { "grid": { "max_depth": [1, 2] }, "folds": 5, "metric": "accuracy" }
            }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("5-fold") && m.contains("4 row")),
            "{err:?}"
        );
    }
}
