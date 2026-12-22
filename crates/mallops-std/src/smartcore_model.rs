//! Smartcore model payload shared by `train.smartcore` and the smartcore predictor.
//!
//! Two payload shapes live in `model.json` (ADR-0010):
//! - the linear family keeps our canonical [`ModelPayload`] (`v: 1`; multiclass logistic uses
//!   [`MulticlassLogisticPayload`], `v: 2`) under the flavors `smartcore-logistic` and
//!   `smartcore-linear`;
//! - every other algorithm stores smartcore's own `serde` serialization inside [`NativeModel`]
//!   (`v: 2`) under the flavor `smartcore-<algorithm>`, deserialized as the concrete types of
//!   [`native`].

use std::fmt;

use mallops_core::Error;
use serde::{Deserialize, Serialize};

/// File name of the JSON model payload inside the output artifact.
pub(crate) const MODEL_FILE: &str = "model.json";
/// Pinned smartcore minor version, written as `framework_version`; the predictor rejects others.
pub(crate) const FRAMEWORK_VERSION: &str = "0.7";
/// Schema version of the canonical linear `model.json` ([`ModelPayload`]).
pub(crate) const MODEL_SCHEMA_VERSION: u32 = 1;
/// Schema version of [`MulticlassLogisticPayload`] and [`NativeModel`].
pub(crate) const MODEL_SCHEMA_VERSION_2: u32 = 2;

/// `intercept + coefficients · row`.
fn dot(intercept: f64, coefficients: &[f64], row: &[f64]) -> f64 {
    coefficients
        .iter()
        .zip(row)
        .fold(intercept, |z, (c, x)| z + c * x)
}

/// Linear-regression prediction for one row, shared by the CV scoring of `train.smartcore` and
/// the predictor so both apply the same rule.
pub(crate) fn linear_value(
    intercept: f64,
    coefficients: &[f64],
    row: &[f64],
) -> Result<f64, Error> {
    let y = dot(intercept, coefficients, row);
    if y.is_finite() {
        Ok(y)
    } else {
        Err(Error::Runtime(
            "prediction produced non-finite value".into(),
        ))
    }
}

/// Binary logistic probability of the positive class for one row.
pub(crate) fn logistic_probability(
    intercept: f64,
    coefficients: &[f64],
    row: &[f64],
) -> Result<f64, Error> {
    let p = 1.0 / (1.0 + (-dot(intercept, coefficients, row)).exp());
    if p.is_finite() {
        Ok(p)
    } else {
        Err(Error::Runtime(
            "prediction produced non-finite probability".into(),
        ))
    }
}

/// Multiclass logistic logits for one row and the index of the largest (the first on ties).
pub(crate) fn logistic_logits(
    intercepts: &[f64],
    coefficients_by_class: &[Vec<f64>],
    row: &[f64],
) -> Result<(Vec<f64>, usize), Error> {
    let mut logits = Vec::with_capacity(intercepts.len());
    let (mut best, mut max_z) = (0, f64::NEG_INFINITY);
    for (c, (&b, coefs)) in intercepts.iter().zip(coefficients_by_class).enumerate() {
        let z = dot(b, coefs, row);
        if !z.is_finite() {
            return Err(Error::Runtime(
                "prediction produced non-finite logit".into(),
            ));
        }
        if z > max_z {
            max_z = z;
            best = c;
        }
        logits.push(z);
    }
    Ok((logits, best))
}

/// Logistic regression (binary v1, multiclass v2).
pub(crate) const FLAVOR_LOGISTIC: &str = "smartcore-logistic";
/// Linear regression, ridge, lasso and elastic net (same canonical payload).
pub(crate) const FLAVOR_LINEAR: &str = "smartcore-linear";
/// Native `KMeans`.
pub(crate) const FLAVOR_KMEANS: &str = "smartcore-kmeans";

/// Every flavor `std/train.smartcore` can produce and `SmartcorePredictor` declares.
pub(crate) const ALL_FLAVORS: &[&str] = &[
    FLAVOR_LOGISTIC,
    FLAVOR_LINEAR,
    "smartcore-decision-tree-classifier",
    "smartcore-decision-tree-regressor",
    "smartcore-random-forest-classifier",
    "smartcore-random-forest-regressor",
    "smartcore-extra-trees-regressor",
    "smartcore-xgboost-regressor",
    "smartcore-knn-classifier",
    "smartcore-knn-regressor",
    "smartcore-gaussian-nb",
    "smartcore-bernoulli-nb",
    FLAVOR_KMEANS,
];

/// Algorithm supported by `std/train.smartcore` and the smartcore predictor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            Self::DecisionTreeClassifier => "smartcore-decision-tree-classifier",
            Self::DecisionTreeRegressor => "smartcore-decision-tree-regressor",
            Self::RandomForestClassifier => "smartcore-random-forest-classifier",
            Self::RandomForestRegressor => "smartcore-random-forest-regressor",
            Self::ExtraTreesRegressor => "smartcore-extra-trees-regressor",
            Self::XgboostRegressor => "smartcore-xgboost-regressor",
            Self::KnnClassifier => "smartcore-knn-classifier",
            Self::KnnRegressor => "smartcore-knn-regressor",
            Self::GaussianNb => "smartcore-gaussian-nb",
            Self::BernoulliNb => "smartcore-bernoulli-nb",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_flavors_matches_algorithm_flavors() {
        use Algorithm::*;
        let all = [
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
        ];
        // No wildcard: a new variant fails to compile here until it is listed above.
        for a in all {
            match a {
                LogisticRegression
                | LinearRegression
                | Ridge
                | Lasso
                | ElasticNet
                | DecisionTreeClassifier
                | DecisionTreeRegressor
                | RandomForestClassifier
                | RandomForestRegressor
                | ExtraTreesRegressor
                | XgboostRegressor
                | KnnClassifier
                | KnnRegressor
                | GaussianNb
                | BernoulliNb
                | Kmeans => {}
            }
            assert!(ALL_FLAVORS.contains(&a.flavor()), "{a:?}");
        }
        for f in ALL_FLAVORS {
            assert!(all.iter().any(|a| a.flavor() == *f), "{f}");
        }
    }

    #[test]
    fn shared_linear_rules() {
        assert_eq!(linear_value(1.0, &[2.0, 3.0], &[1.0, 1.0]).unwrap(), 6.0);
        assert!(linear_value(f64::INFINITY, &[], &[]).is_err());
        assert_eq!(logistic_probability(0.0, &[1.0], &[0.0]).unwrap(), 0.5);
        // Argmax keeps the first of equal logits and rejects a non-finite one.
        let (logits, best) = logistic_logits(&[1.0, 1.0], &[vec![0.0], vec![0.0]], &[5.0]).unwrap();
        assert_eq!((logits, best), (vec![1.0, 1.0], 0));
        assert!(logistic_logits(&[f64::NAN], &[vec![0.0]], &[0.0]).is_err());
    }
}
