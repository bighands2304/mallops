//! Smartcore model payload shared by `train.smartcore` and the smartcore predictor.
//!
//! Two payload shapes live in `model.json` (ADR-0010):
//! - the linear family keeps our canonical [`ModelPayload`] (`v: 1`; multiclass logistic will use
//!   [`MulticlassLogisticPayload`], `v: 2`) under the flavors `smartcore-logistic` and
//!   `smartcore-linear`;
//! - every other algorithm stores smartcore's own `serde` serialization inside [`NativeModel`]
//!   (`v: 2`) under the flavor `smartcore-<algorithm>`, deserialized as the concrete types of
//!   [`native`].

use std::fmt;

use serde::{Deserialize, Serialize};

/// File name of the JSON model payload inside the output artifact.
pub(crate) const MODEL_FILE: &str = "model.json";
/// Pinned smartcore minor version, written as `framework_version`; the predictor rejects others.
pub(crate) const FRAMEWORK_VERSION: &str = "0.7";
/// Schema version of the canonical linear `model.json` ([`ModelPayload`]).
pub(crate) const MODEL_SCHEMA_VERSION: u32 = 1;
/// Schema version of [`MulticlassLogisticPayload`] and [`NativeModel`].
pub(crate) const MODEL_SCHEMA_VERSION_2: u32 = 2;

/// Logistic regression (binary v1, multiclass v2).
pub(crate) const FLAVOR_LOGISTIC: &str = "smartcore-logistic";
/// Linear regression, ridge, lasso and elastic net (same canonical payload).
pub(crate) const FLAVOR_LINEAR: &str = "smartcore-linear";
/// Native `DecisionTreeClassifier`.
pub(crate) const FLAVOR_DECISION_TREE_CLASSIFIER: &str = "smartcore-decision-tree-classifier";
/// Native `DecisionTreeRegressor`.
pub(crate) const FLAVOR_DECISION_TREE_REGRESSOR: &str = "smartcore-decision-tree-regressor";
/// Native `RandomForestClassifier`.
pub(crate) const FLAVOR_RANDOM_FOREST_CLASSIFIER: &str = "smartcore-random-forest-classifier";
/// Native `RandomForestRegressor`.
pub(crate) const FLAVOR_RANDOM_FOREST_REGRESSOR: &str = "smartcore-random-forest-regressor";
/// Native `ExtraTreesRegressor`.
pub(crate) const FLAVOR_EXTRA_TREES_REGRESSOR: &str = "smartcore-extra-trees-regressor";
/// Native `XGRegressor`.
pub(crate) const FLAVOR_XGBOOST_REGRESSOR: &str = "smartcore-xgboost-regressor";
/// Native `KNNClassifier`.
pub(crate) const FLAVOR_KNN_CLASSIFIER: &str = "smartcore-knn-classifier";
/// Native `KNNRegressor`.
pub(crate) const FLAVOR_KNN_REGRESSOR: &str = "smartcore-knn-regressor";
/// Native `GaussianNB`.
pub(crate) const FLAVOR_GAUSSIAN_NB: &str = "smartcore-gaussian-nb";
/// Native `BernoulliNB`.
pub(crate) const FLAVOR_BERNOULLI_NB: &str = "smartcore-bernoulli-nb";
/// Native `KMeans`.
pub(crate) const FLAVOR_KMEANS: &str = "smartcore-kmeans";

/// Every flavor `std/train.smartcore` can produce and `SmartcorePredictor` declares.
pub(crate) const ALL_FLAVORS: &[&str] = &[
    FLAVOR_LOGISTIC,
    FLAVOR_LINEAR,
    FLAVOR_DECISION_TREE_CLASSIFIER,
    FLAVOR_DECISION_TREE_REGRESSOR,
    FLAVOR_RANDOM_FOREST_CLASSIFIER,
    FLAVOR_RANDOM_FOREST_REGRESSOR,
    FLAVOR_EXTRA_TREES_REGRESSOR,
    FLAVOR_XGBOOST_REGRESSOR,
    FLAVOR_KNN_CLASSIFIER,
    FLAVOR_KNN_REGRESSOR,
    FLAVOR_GAUSSIAN_NB,
    FLAVOR_BERNOULLI_NB,
    FLAVOR_KMEANS,
];

/// Algorithm supported by `std/train.smartcore` and the smartcore predictor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Algorithm {
    LogisticRegression,
    LinearRegression,
    Ridge,
    Lasso,
    ElasticNet,
    DecisionTreeClassifier,
    DecisionTreeRegressor,
    RandomForestClassifier,
    RandomForestRegressor,
    ExtraTreesRegressor,
    XgboostRegressor,
    KnnClassifier,
    KnnRegressor,
    GaussianNb,
    BernoulliNb,
    Kmeans,
}

/// What an algorithm learns, which fixes its target and its prediction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Task {
    /// Target required; native models predict a class index into `classes`.
    Classification,
    /// Target required (int64 or float64); predicts a float.
    Regression,
    /// No target; predicts a cluster id.
    Clustering,
}

impl Algorithm {
    /// The artifact flavor of models of this algorithm.
    pub(crate) const fn flavor(self) -> &'static str {
        match self {
            Self::LogisticRegression => FLAVOR_LOGISTIC,
            Self::LinearRegression | Self::Ridge | Self::Lasso | Self::ElasticNet => FLAVOR_LINEAR,
            Self::DecisionTreeClassifier => FLAVOR_DECISION_TREE_CLASSIFIER,
            Self::DecisionTreeRegressor => FLAVOR_DECISION_TREE_REGRESSOR,
            Self::RandomForestClassifier => FLAVOR_RANDOM_FOREST_CLASSIFIER,
            Self::RandomForestRegressor => FLAVOR_RANDOM_FOREST_REGRESSOR,
            Self::ExtraTreesRegressor => FLAVOR_EXTRA_TREES_REGRESSOR,
            Self::XgboostRegressor => FLAVOR_XGBOOST_REGRESSOR,
            Self::KnnClassifier => FLAVOR_KNN_CLASSIFIER,
            Self::KnnRegressor => FLAVOR_KNN_REGRESSOR,
            Self::GaussianNb => FLAVOR_GAUSSIAN_NB,
            Self::BernoulliNb => FLAVOR_BERNOULLI_NB,
            Self::Kmeans => FLAVOR_KMEANS,
        }
    }

    /// The task of this algorithm.
    pub(crate) const fn task(self) -> Task {
        match self {
            Self::LogisticRegression
            | Self::DecisionTreeClassifier
            | Self::RandomForestClassifier
            | Self::KnnClassifier
            | Self::GaussianNb
            | Self::BernoulliNb => Task::Classification,
            Self::LinearRegression
            | Self::Ridge
            | Self::Lasso
            | Self::ElasticNet
            | Self::DecisionTreeRegressor
            | Self::RandomForestRegressor
            | Self::ExtraTreesRegressor
            | Self::XgboostRegressor
            | Self::KnnRegressor => Task::Regression,
            Self::Kmeans => Task::Clustering,
        }
    }
}

/// The `snake_case` name used in `with.algorithm` and in `model.json`.
impl fmt::Display for Algorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // ponytail: reuse the serde name instead of a second name table.
        match serde_json::to_value(self) {
            Ok(serde_json::Value::String(name)) => f.write_str(&name),
            _ => Err(fmt::Error),
        }
    }
}

/// Typed classes serialized into `model.json`, sorted; a class index points into it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum ModelClasses {
    Int64(Vec<i64>),
    Bool(Vec<bool>),
    String(Vec<String>),
}

impl ModelClasses {
    /// Number of classes.
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Int64(v) => v.len(),
            Self::Bool(v) => v.len(),
            Self::String(v) => v.len(),
        }
    }
}

/// Canonical linear payload written to `model.json`, `v: 1` (fixed field order).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelPayload {
    pub(crate) v: u32,
    pub(crate) algorithm: Algorithm,
    pub(crate) features: Vec<String>,
    pub(crate) target: String,
    pub(crate) intercept: f64,
    pub(crate) coefficients: Vec<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) classes: Option<ModelClasses>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) threshold: Option<f64>,
}

/// Multiclass logistic regression (`k > 2` classes), `v: 2` under `smartcore-logistic`; the
/// prediction is the softmax over `intercepts[c] + coefficients_by_class[c] · x`.
#[allow(dead_code)] // written and read by the linear family (#54, task 54.1)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MulticlassLogisticPayload {
    pub(crate) v: u32,
    pub(crate) algorithm: Algorithm,
    pub(crate) features: Vec<String>,
    pub(crate) target: String,
    /// One intercept per class (`k`).
    pub(crate) intercepts: Vec<f64>,
    /// `k × d`: one coefficient row per class, one column per feature.
    pub(crate) coefficients_by_class: Vec<Vec<f64>>,
    pub(crate) classes: ModelClasses,
}

/// Versioned wrapper of a smartcore-serialized model, `v: 2` (fixed field order).
///
/// `target` is absent for clustering; `classes` is present only for classifiers, whose smartcore
/// model is trained on class indices (`u32`) into it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeModel {
    pub(crate) v: u32,
    pub(crate) algorithm: Algorithm,
    pub(crate) features: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) classes: Option<ModelClasses>,
    /// Must equal [`FRAMEWORK_VERSION`].
    pub(crate) framework_version: String,
    /// smartcore's `serde` serialization of one of the [`native`] types.
    pub(crate) model: serde_json::Value,
}

/// Concrete smartcore types of the native models, shared by train and predictor so both sides
/// (de)serialize the same type: serde does not encode the type parameters, so a mismatch would
/// still compile. Features are always `DenseMatrix<f64>`; classifiers use `u32` class indices.
#[allow(dead_code)] // used by the family modules as they land (#54, tasks 54.2a-c)
pub(crate) mod native {
    use smartcore::cluster::kmeans::KMeans;
    use smartcore::ensemble::extra_trees_regressor::ExtraTreesRegressor;
    use smartcore::ensemble::random_forest_classifier::RandomForestClassifier;
    use smartcore::ensemble::random_forest_regressor::RandomForestRegressor;
    use smartcore::linalg::basic::matrix::DenseMatrix;
    use smartcore::metrics::distance::euclidian::Euclidian;
    use smartcore::naive_bayes::bernoulli::BernoulliNB;
    use smartcore::naive_bayes::gaussian::GaussianNB;
    use smartcore::neighbors::knn_classifier::KNNClassifier;
    use smartcore::neighbors::knn_regressor::KNNRegressor;
    use smartcore::tree::decision_tree_classifier::DecisionTreeClassifier;
    use smartcore::tree::decision_tree_regressor::DecisionTreeRegressor;
    use smartcore::xgboost::XGRegressor;

    /// Feature matrix of every native model.
    pub(crate) type Matrix = DenseMatrix<f64>;
    /// `decision_tree_classifier`.
    pub(crate) type Dtc = DecisionTreeClassifier<f64, u32, Matrix, Vec<u32>>;
    /// `decision_tree_regressor`.
    pub(crate) type Dtr = DecisionTreeRegressor<f64, f64, Matrix, Vec<f64>>;
    /// `random_forest_classifier`.
    pub(crate) type Rfc = RandomForestClassifier<f64, u32, Matrix, Vec<u32>>;
    /// `random_forest_regressor`.
    pub(crate) type Rfr = RandomForestRegressor<f64, f64, Matrix, Vec<f64>>;
    /// `extra_trees_regressor`.
    pub(crate) type Etr = ExtraTreesRegressor<f64, f64, Matrix, Vec<f64>>;
    /// `xgboost_regressor`.
    pub(crate) type Xgr = XGRegressor<f64, f64, Matrix, Vec<f64>>;
    /// `knn_classifier` (Euclidean distance).
    pub(crate) type Knnc = KNNClassifier<f64, u32, Matrix, Vec<u32>, Euclidian<f64>>;
    /// `knn_regressor` (Euclidean distance).
    pub(crate) type Knnr = KNNRegressor<f64, f64, Matrix, Vec<f64>, Euclidian<f64>>;
    /// `gaussian_nb`.
    pub(crate) type Gnb = GaussianNB<f64, u32, Matrix, Vec<u32>>;
    /// `bernoulli_nb`.
    pub(crate) type Bnb = BernoulliNB<f64, u32, Matrix, Vec<u32>>;
    /// `kmeans` (cluster id `u32`).
    pub(crate) type Km = KMeans<f64, u32, Matrix, Vec<u32>>;
}

/// The error of an algorithm whose family has not landed yet (#54).
pub(crate) fn not_implemented(algorithm: Algorithm) -> mallops_core::Error {
    mallops_core::Error::Config(format!("algorithm `{algorithm}` not implemented yet"))
}
