//! Tree family of `std/train.smartcore` (smartcore `serde`, #54): `decision_tree_classifier`,
//! `decision_tree_regressor`, `random_forest_classifier`, `random_forest_regressor`,
//! `extra_trees_regressor`, `xgboost_regressor`. Models are the [`native`] types `Dtc`, `Dtr`,
//! `Rfc`, `Rfr`, `Etr`, `Xgr`.
//!
//! [`native`]: crate::smartcore_model::native

use ::smartcore::ensemble::extra_trees_regressor::ExtraTreesRegressorParameters;
use ::smartcore::ensemble::random_forest_classifier::RandomForestClassifierParameters;
use ::smartcore::ensemble::random_forest_regressor::RandomForestRegressorParameters;
use ::smartcore::tree::decision_tree_classifier::{
    DecisionTreeClassifierParameters, SplitCriterion,
};
use ::smartcore::tree::decision_tree_regressor::DecisionTreeRegressorParameters;
use ::smartcore::xgboost::XGRegressorParameters;
use mallops_core::Error;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{FittedModel, Target, map_smartcore_err, parse, predict_err};
use crate::smartcore_model::{
    Algorithm,
    native::{Dtc, Dtr, Etr, Matrix, Rfc, Rfr, Xgr},
};

/// Split quality measure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum Criterion {
    /// Gini index.
    #[default]
    Gini,
    /// Information entropy.
    Entropy,
    /// Misclassification rate.
    ClassificationError,
}

impl From<Criterion> for SplitCriterion {
    fn from(c: Criterion) -> Self {
        match c {
            Criterion::Gini => Self::Gini,
            Criterion::Entropy => Self::Entropy,
            Criterion::ClassificationError => Self::ClassificationError,
        }
    }
}

/// Hyperparameters for a decision tree classifier.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub(crate) struct DecisionTreeClassifierHp {
    /// Split quality measure (`gini`, `entropy` or `classification_error`, default `gini`).
    pub(crate) criterion: Criterion,
    /// Maximum tree depth (default: unlimited).
    pub(crate) max_depth: Option<u16>,
    /// Minimum rows in a leaf (`>= 1`, default `1`).
    pub(crate) min_samples_leaf: usize,
    /// Minimum rows needed to split a node (`>= 2`, default `2`).
    pub(crate) min_samples_split: usize,
}

impl Default for DecisionTreeClassifierHp {
    fn default() -> Self {
        Self {
            criterion: Criterion::Gini,
            max_depth: None,
            min_samples_leaf: 1,
            min_samples_split: 2,
        }
    }
}

/// Hyperparameters for a decision tree regressor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub(crate) struct DecisionTreeRegressorHp {
    /// Maximum tree depth (default: unlimited).
    pub(crate) max_depth: Option<u16>,
    /// Minimum rows in a leaf (`>= 1`, default `1`).
    pub(crate) min_samples_leaf: usize,
    /// Minimum rows needed to split a node (`>= 2`, default `2`).
    pub(crate) min_samples_split: usize,
}

impl Default for DecisionTreeRegressorHp {
    fn default() -> Self {
        Self {
            max_depth: None,
            min_samples_leaf: 1,
            min_samples_split: 2,
        }
    }
}

/// Hyperparameters for a random forest classifier.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RandomForestClassifierHp {
    /// Split quality measure (`gini`, `entropy` or `classification_error`, default `gini`).
    pub(crate) criterion: Criterion,
    /// Maximum tree depth (default: unlimited).
    pub(crate) max_depth: Option<u16>,
    /// Minimum rows in a leaf (`>= 1`, default `1`).
    pub(crate) min_samples_leaf: usize,
    /// Minimum rows needed to split a node (`>= 2`, default `2`).
    pub(crate) min_samples_split: usize,
    /// Number of trees (`>= 1`, default `100`).
    pub(crate) n_trees: u16,
    /// Features tried at each split (`>= 1`, default: square root of the feature count).
    pub(crate) m: Option<usize>,
}

impl Default for RandomForestClassifierHp {
    fn default() -> Self {
        Self {
            criterion: Criterion::Gini,
            max_depth: None,
            min_samples_leaf: 1,
            min_samples_split: 2,
            n_trees: 100,
            m: None,
        }
    }
}

/// Hyperparameters for a random forest or extra trees regressor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ForestRegressorHp {
    /// Maximum tree depth (default: unlimited).
    pub(crate) max_depth: Option<u16>,
    /// Minimum rows in a leaf (`>= 1`, default `1`).
    pub(crate) min_samples_leaf: usize,
    /// Minimum rows needed to split a node (`>= 2`, default `2`).
    pub(crate) min_samples_split: usize,
    /// Number of trees (`>= 1`, default `10`).
    pub(crate) n_trees: usize,
    /// Features tried at each split (`>= 1`, default: square root of the feature count).
    pub(crate) m: Option<usize>,
}

impl Default for ForestRegressorHp {
    fn default() -> Self {
        Self {
            max_depth: None,
            min_samples_leaf: 1,
            min_samples_split: 2,
            n_trees: 10,
            m: None,
        }
    }
}

/// Hyperparameters for a gradient boosted trees regressor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub(crate) struct XgboostHp {
    /// Number of boosting rounds (`>= 1`, default `100`).
    pub(crate) n_estimators: usize,
    /// Maximum tree depth (`1` to `64`, default `6`).
    pub(crate) max_depth: u16,
    /// Weight of each new tree (`> 0.0`, default `0.3`).
    pub(crate) learning_rate: f64,
    /// Minimum weight needed in a child node (default `1`).
    pub(crate) min_child_weight: usize,
    /// L2 regularization of the leaf values (`>= 0.0`, default `1.0`).
    pub(crate) lambda: f64,
    /// Minimum gain needed to split a node (`>= 0.0`, default `0.0`).
    pub(crate) gamma: f64,
    /// Initial prediction of every row (default `0.5`).
    pub(crate) base_score: f64,
    /// Fraction of the rows sampled for each tree (`> 0.0`, `<= 1.0`, default `1.0`).
    pub(crate) subsample: f64,
}

impl Default for XgboostHp {
    fn default() -> Self {
        Self {
            n_estimators: 100,
            max_depth: 6,
            learning_rate: 0.3,
            min_child_weight: 1,
            lambda: 1.0,
            gamma: 0.0,
            base_score: 0.5,
            subsample: 1.0,
        }
    }
}

/// Largest `xgboost_regressor` `max_depth`.
const MAX_XGBOOST_DEPTH: u16 = 64;

/// Typed `with.hyperparameters` of a tree algorithm (`deny_unknown_fields`), serialized as the
/// `hyperparameters` metadata of the model. The seed is the block `seed`, never a hyperparameter.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum Hyperparameters {
    DecisionTreeClassifier(DecisionTreeClassifierHp),
    DecisionTreeRegressor(DecisionTreeRegressorHp),
    RandomForestClassifier(RandomForestClassifierHp),
    /// Shared by `random_forest_regressor` and `extra_trees_regressor`.
    ForestRegressor(ForestRegressorHp),
    Xgboost(XgboostHp),
}

fn at_least(name: &str, value: usize, min: usize) -> Result<(), Error> {
    if value < min {
        return Err(Error::Config(format!(
            "hyperparameters.{name} must be >= {min}, got {value}"
        )));
    }
    Ok(())
}

fn check_tree(leaf: usize, split: usize) -> Result<(), Error> {
    at_least("min_samples_leaf", leaf, 1)?;
    at_least("min_samples_split", split, 2)
}

fn check_m(m: Option<usize>) -> Result<(), Error> {
    at_least("m", m.unwrap_or(1), 1)
}

fn check_f64(name: &str, value: f64, ok: bool, rule: &str) -> Result<(), Error> {
    if !value.is_finite() || !ok {
        return Err(Error::Config(format!(
            "hyperparameters.{name} must be {rule}, got {value}"
        )));
    }
    Ok(())
}

/// Parses and validates `with.hyperparameters` of `algorithm` (`None` = defaults). Every error is
/// an [`Error::Config`]; `with.search` calls it for each grid combination.
pub(crate) fn parse_hyperparameters(
    algorithm: Algorithm,
    hyperparameters: Option<Value>,
) -> Result<Hyperparameters, Error> {
    Ok(match algorithm {
        Algorithm::DecisionTreeClassifier => {
            let hp: DecisionTreeClassifierHp = parse(hyperparameters)?;
            check_tree(hp.min_samples_leaf, hp.min_samples_split)?;
            Hyperparameters::DecisionTreeClassifier(hp)
        }
        Algorithm::DecisionTreeRegressor => {
            let hp: DecisionTreeRegressorHp = parse(hyperparameters)?;
            check_tree(hp.min_samples_leaf, hp.min_samples_split)?;
            Hyperparameters::DecisionTreeRegressor(hp)
        }
        Algorithm::RandomForestClassifier => {
            let hp: RandomForestClassifierHp = parse(hyperparameters)?;
            check_tree(hp.min_samples_leaf, hp.min_samples_split)?;
            at_least("n_trees", usize::from(hp.n_trees), 1)?;
            check_m(hp.m)?;
            Hyperparameters::RandomForestClassifier(hp)
        }
        Algorithm::RandomForestRegressor | Algorithm::ExtraTreesRegressor => {
            let hp: ForestRegressorHp = parse(hyperparameters)?;
            check_tree(hp.min_samples_leaf, hp.min_samples_split)?;
            at_least("n_trees", hp.n_trees, 1)?;
            check_m(hp.m)?;
            Hyperparameters::ForestRegressor(hp)
        }
        Algorithm::XgboostRegressor => {
            let hp: XgboostHp = parse(hyperparameters)?;
            at_least("n_estimators", hp.n_estimators, 1)?;
            at_least("max_depth", usize::from(hp.max_depth), 1)?;
            // Each level nests one JSON object: deeper trees would exceed serde_json's recursion
            // limit (128) when the predictor loads `model.json`.
            if hp.max_depth > MAX_XGBOOST_DEPTH {
                return Err(Error::Config(format!(
                    "hyperparameters.max_depth must be <= {MAX_XGBOOST_DEPTH}, got {}",
                    hp.max_depth
                )));
            }
            check_f64(
                "learning_rate",
                hp.learning_rate,
                hp.learning_rate > 0.0,
                "a finite number > 0",
            )?;
            check_f64(
                "lambda",
                hp.lambda,
                hp.lambda >= 0.0,
                "a finite number >= 0",
            )?;
            check_f64("gamma", hp.gamma, hp.gamma >= 0.0, "a finite number >= 0")?;
            check_f64("base_score", hp.base_score, true, "a finite number")?;
            check_f64(
                "subsample",
                hp.subsample,
                hp.subsample > 0.0 && hp.subsample <= 1.0,
                "a finite number in (0, 1]",
            )?;
            Hyperparameters::Xgboost(hp)
        }
        other => {
            return Err(Error::Runtime(format!(
                "internal error: `{other}` is not a tree algorithm"
            )));
        }
    })
}

/// A fitted tree model.
enum Model {
    Dtc(Dtc),
    Dtr(Dtr),
    Rfc(Rfc),
    Rfr(Rfr),
    Etr(Etr),
    Xgr(Xgr),
}

impl FittedModel for Model {
    fn predict(&self, x: &Matrix) -> Result<Vec<f64>, Error> {
        let classes = |y: Vec<u32>| y.into_iter().map(f64::from).collect();
        match self {
            Self::Dtc(m) => m.predict(x).map(classes),
            Self::Rfc(m) => m.predict(x).map(classes),
            Self::Dtr(m) => m.predict(x),
            Self::Rfr(m) => m.predict(x),
            Self::Etr(m) => m.predict(x),
            Self::Xgr(m) => m.predict(x),
        }
        .map_err(predict_err)
    }

    fn to_json(&self) -> Result<Value, Error> {
        match self {
            Self::Dtc(m) => serde_json::to_value(m),
            Self::Dtr(m) => serde_json::to_value(m),
            Self::Rfc(m) => serde_json::to_value(m),
            Self::Rfr(m) => serde_json::to_value(m),
            Self::Etr(m) => serde_json::to_value(m),
            Self::Xgr(m) => serde_json::to_value(m),
        }
        .map_err(|e| Error::Runtime(format!("failed to serialize model: {e}")))
    }
}

/// Fits `algorithm` on `x` and `y` ([`Target::Classes`] for classifiers, [`Target::Values`] for
/// regressors); `seed` seeds every random choice (the block `seed`, `0` when unset).
pub(crate) fn fit(
    algorithm: Algorithm,
    hyperparameters: &Hyperparameters,
    x: &Matrix,
    y: &Target,
    seed: u64,
) -> Result<Box<dyn FittedModel>, Error> {
    let model = match (hyperparameters, y) {
        (Hyperparameters::DecisionTreeClassifier(hp), Target::Classes(y)) => {
            let mut p = DecisionTreeClassifierParameters::default()
                .with_criterion(hp.criterion.into())
                .with_min_samples_leaf(hp.min_samples_leaf)
                .with_min_samples_split(hp.min_samples_split);
            p.max_depth = hp.max_depth;
            p.seed = Some(seed);
            Model::Dtc(Dtc::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        (Hyperparameters::DecisionTreeRegressor(hp), Target::Values(y)) => {
            let mut p = DecisionTreeRegressorParameters::default()
                .with_min_samples_leaf(hp.min_samples_leaf)
                .with_min_samples_split(hp.min_samples_split);
            p.max_depth = hp.max_depth;
            p.seed = Some(seed);
            Model::Dtr(Dtr::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        (Hyperparameters::RandomForestClassifier(hp), Target::Classes(y)) => {
            let mut p = RandomForestClassifierParameters::default()
                .with_criterion(hp.criterion.into())
                .with_min_samples_leaf(hp.min_samples_leaf)
                .with_min_samples_split(hp.min_samples_split)
                .with_n_trees(hp.n_trees)
                .with_seed(seed);
            p.max_depth = hp.max_depth;
            p.m = hp.m;
            Model::Rfc(Rfc::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        (Hyperparameters::ForestRegressor(hp), Target::Values(y)) => match algorithm {
            Algorithm::ExtraTreesRegressor => {
                let mut p = ExtraTreesRegressorParameters::default()
                    .with_min_samples_leaf(hp.min_samples_leaf)
                    .with_min_samples_split(hp.min_samples_split)
                    .with_n_trees(hp.n_trees)
                    .with_seed(seed);
                p.max_depth = hp.max_depth;
                p.m = hp.m;
                Model::Etr(Etr::fit(x, y, p).map_err(map_smartcore_err)?)
            }
            _ => {
                let mut p = RandomForestRegressorParameters::default()
                    .with_min_samples_leaf(hp.min_samples_leaf)
                    .with_min_samples_split(hp.min_samples_split)
                    .with_n_trees(hp.n_trees)
                    .with_seed(seed);
                p.max_depth = hp.max_depth;
                p.m = hp.m;
                Model::Rfr(Rfr::fit(x, y, p).map_err(map_smartcore_err)?)
            }
        },
        (Hyperparameters::Xgboost(hp), Target::Values(y)) => {
            let p = XGRegressorParameters::default()
                .with_n_estimators(hp.n_estimators)
                .with_max_depth(hp.max_depth)
                .with_learning_rate(hp.learning_rate)
                .with_min_child_weight(hp.min_child_weight)
                .with_lambda(hp.lambda)
                .with_gamma(hp.gamma)
                .with_base_score(hp.base_score)
                .with_subsample(hp.subsample)
                .with_seed(seed);
            Model::Xgr(Xgr::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        _ => {
            return Err(Error::Runtime(format!(
                "internal error: `{algorithm}` got mismatched hyperparameters or target"
            )));
        }
    };
    Ok(Box::new(model))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray};
    use mallops_core::{DraftPayload, MemoryStore};
    use serde_json::json;

    use super::super::MODEL;
    use super::super::tests::{
        read_model_json, run_block, separable_logistic_batch_int64, store_features,
    };
    use super::*;
    use crate::train::smartcore::TrainSmartcoreConfig;

    /// `y = 2*x1 + x2`, 24 rows, continuous.
    pub(crate) fn regression_batch() -> RecordBatch {
        let x1: Vec<f64> = (0..24).map(|i| f64::from(i) * 0.5 - 6.0).collect();
        let x2: Vec<f64> = (0..24).map(|i| f64::from(i % 5)).collect();
        let y: Vec<f64> = x1.iter().zip(&x2).map(|(a, b)| 2.0 * a + b).collect();
        RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2)) as _),
            ("y", Arc::new(Float64Array::from(y)) as _),
        ])
        .unwrap()
    }

    /// Three string classes ordered along `x1`.
    pub(crate) fn three_class_batch() -> RecordBatch {
        let x1: Vec<f64> = (0..30).map(|i| f64::from(i) - 15.0).collect();
        let x2: Vec<f64> = (0..30).map(|i| f64::from(i % 3)).collect();
        let y: Vec<&str> = (0..30)
            .map(|i| match i / 10 {
                0 => "low",
                1 => "mid",
                _ => "high",
            })
            .collect();
        RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2)) as _),
            ("y", Arc::new(StringArray::from(y)) as _),
        ])
        .unwrap()
    }

    const ALL: [&str; 6] = [
        "decision_tree_classifier",
        "decision_tree_regressor",
        "random_forest_classifier",
        "random_forest_regressor",
        "extra_trees_regressor",
        "xgboost_regressor",
    ];

    fn batch_for(algorithm: &str) -> RecordBatch {
        if algorithm.ends_with("classifier") {
            separable_logistic_batch_int64()
        } else {
            regression_batch()
        }
    }

    #[test]
    fn trees_hyperparameters_defaults_and_validation() {
        for a in ALL {
            let cfg = TrainSmartcoreConfig::parse(&json!({ "algorithm": a })).unwrap();
            let hp = cfg.algorithm.hyperparameters_json().unwrap();
            assert!(hp.is_object(), "{a}: {hp}");
        }
        let hp = parse_hyperparameters(Algorithm::XgboostRegressor, None).unwrap();
        assert_eq!(hp, Hyperparameters::Xgboost(XgboostHp::default()));
        let deepest = json!({ "max_depth": MAX_XGBOOST_DEPTH });
        parse_hyperparameters(Algorithm::XgboostRegressor, Some(deepest)).unwrap();

        let bad = [
            ("decision_tree_classifier", json!({ "seed": 1 })),
            ("decision_tree_classifier", json!({ "criterion": "nope" })),
            ("decision_tree_regressor", json!({ "min_samples_leaf": 0 })),
            ("random_forest_classifier", json!({ "n_trees": 0 })),
            ("random_forest_regressor", json!({ "m": 0 })),
            ("extra_trees_regressor", json!({ "min_samples_split": 1 })),
            ("xgboost_regressor", json!({ "learning_rate": 0.0 })),
            ("xgboost_regressor", json!({ "subsample": 1.5 })),
            ("xgboost_regressor", json!({ "n_trees": 3 })),
            ("xgboost_regressor", json!({ "max_depth": 65 })),
        ];
        for (a, hp) in bad {
            let err =
                TrainSmartcoreConfig::parse(&json!({ "algorithm": a, "hyperparameters": hp }))
                    .unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{a} {hp}: {err:?}");
        }
    }

    #[tokio::test]
    async fn trees_fit_deterministic_for_same_seed() {
        for a in ALL {
            let mut models = Vec::new();
            for _ in 0..2 {
                let store = Arc::new(MemoryStore::new());
                let inputs = store_features(&store, &batch_for(a), Some("y")).await;
                let (_w, drafts) = run_block(
                    &store,
                    &inputs,
                    json!({
                        "algorithm": a,
                        "seed": 7,
                        "hyperparameters": { "max_depth": 3 }
                    }),
                )
                .await
                .unwrap_or_else(|e| panic!("{a}: {e}"));
                let draft = drafts.get(MODEL).unwrap();
                let DraftPayload::File(path) = &draft.payload else {
                    panic!("expected file");
                };
                models.push(std::fs::read(path).unwrap());
            }
            assert_eq!(models[0], models[1], "{a}: same seed, different model.json");
        }
    }

    #[tokio::test]
    async fn trees_fit_writes_native_wrapper_with_classes() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_features(&store, &three_class_batch(), Some("y")).await;
        let (_w, drafts) = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "random_forest_classifier", "hyperparameters": { "n_trees": 5 } }),
        )
        .await
        .unwrap();
        let draft = drafts.get(MODEL).unwrap();
        let model = read_model_json(draft);
        assert_eq!(model["v"], 2);
        assert_eq!(model["classes"], json!(["high", "low", "mid"]));
        assert_eq!(model["framework_version"], "0.7");
        assert_eq!(draft.manifest.metadata["hyperparameters"]["n_trees"], 5);
    }

    #[tokio::test]
    async fn trees_fit_rejects_single_class_target() {
        let store = Arc::new(MemoryStore::new());
        let batch = RecordBatch::try_from_iter([
            (
                "x1",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])) as ArrayRef,
            ),
            ("y", Arc::new(StringArray::from(vec!["a", "a", "a"])) as _),
        ])
        .unwrap();
        let inputs = store_features(&store, &batch, Some("y")).await;
        let err = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "decision_tree_classifier" }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");
    }
}
