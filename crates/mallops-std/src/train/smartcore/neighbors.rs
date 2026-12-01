//! kNN and naive Bayes family of `std/train.smartcore` (smartcore `serde`, #54):
//! `knn_classifier`, `knn_regressor`, `gaussian_nb`, `bernoulli_nb`. Models are the [`native`]
//! types `Knnc`, `Knnr`, `Gnb`, `Bnb`.
//!
//! [`native`]: crate::smartcore_model::native

use ::smartcore::algorithm::neighbour::KNNAlgorithmName;
use ::smartcore::linalg::basic::arrays::Array;
use ::smartcore::naive_bayes::bernoulli::BernoulliNBParameters;
use ::smartcore::naive_bayes::gaussian::GaussianNBParameters;
use ::smartcore::neighbors::KNNWeightFunction;
use ::smartcore::neighbors::knn_classifier::KNNClassifierParameters;
use ::smartcore::neighbors::knn_regressor::KNNRegressorParameters;
use mallops_core::Error;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{FittedModel, Target, map_smartcore_err};
use crate::ingest::parse_config;
use crate::smartcore_model::{
    Algorithm,
    native::{Bnb, Gnb, Knnc, Knnr, Matrix},
};

/// Neighbor weighting function of `knn_classifier` and `knn_regressor` (`weight`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum KnnWeight {
    /// Every neighbor has equal weight (default).
    #[default]
    Uniform,
    /// Closer neighbors have weight `1 / distance`.
    Distance,
}

impl From<KnnWeight> for KNNWeightFunction {
    fn from(w: KnnWeight) -> Self {
        match w {
            KnnWeight::Uniform => Self::Uniform,
            KnnWeight::Distance => Self::Distance,
        }
    }
}

/// Search backend of `knn_classifier` and `knn_regressor` (`algorithm`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum KnnAlgorithm {
    /// Cover tree index (default).
    #[default]
    CoverTree,
    /// Brute-force linear scan.
    LinearSearch,
}

impl From<KnnAlgorithm> for KNNAlgorithmName {
    fn from(a: KnnAlgorithm) -> Self {
        match a {
            KnnAlgorithm::CoverTree => Self::CoverTree,
            KnnAlgorithm::LinearSearch => Self::LinearSearch,
        }
    }
}

/// `knn_classifier` and `knn_regressor` hyperparameters (Euclidean distance). Defaults: `k: 3`,
/// `weight: uniform`, `algorithm: cover_tree`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct KnnHp {
    pub(crate) k: usize,
    pub(crate) weight: KnnWeight,
    pub(crate) algorithm: KnnAlgorithm,
}

impl Default for KnnHp {
    fn default() -> Self {
        Self {
            k: 3,
            weight: KnnWeight::Uniform,
            algorithm: KnnAlgorithm::CoverTree,
        }
    }
}

/// `gaussian_nb` hyperparameters. Defaults: `priors: null` (estimated from the training data).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct GaussianNbHp {
    pub(crate) priors: Option<Vec<f64>>,
}

/// `bernoulli_nb` hyperparameters. Defaults: `alpha: 1.0`, `binarize: 0.0`, `priors: null`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct BernoulliNbHp {
    pub(crate) alpha: f64,
    pub(crate) binarize: Option<f64>,
    pub(crate) priors: Option<Vec<f64>>,
}

impl Default for BernoulliNbHp {
    fn default() -> Self {
        Self {
            alpha: 1.0,
            binarize: Some(0.0),
            priors: None,
        }
    }
}

/// Typed `with.hyperparameters` of a kNN / naive Bayes algorithm (`deny_unknown_fields`),
/// serialized as the `hyperparameters` metadata of the model.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum Hyperparameters {
    /// Shared by `knn_classifier` and `knn_regressor`.
    Knn(KnnHp),
    GaussianNb(GaussianNbHp),
    BernoulliNb(BernoulliNbHp),
}

fn parse<T: Default + serde::de::DeserializeOwned>(hp: Option<Value>) -> Result<T, Error> {
    hp.map_or_else(|| Ok(T::default()), |v| parse_config(&v))
}

fn check_priors(priors: &mut Option<Vec<f64>>) -> Result<(), Error> {
    let Some(values) = priors.as_mut() else {
        return Ok(());
    };
    if values.is_empty() {
        return Err(Error::Config(
            "hyperparameters.priors must not be empty".into(),
        ));
    }
    let mut sum = 0.0_f64;
    for p in values.iter_mut() {
        if !p.is_finite() || *p < 0.0 {
            return Err(Error::Config(format!(
                "hyperparameters.priors entries must be finite numbers >= 0, got {p}"
            )));
        }
        if *p == 0.0 {
            *p = 0.0;
        }
        sum += *p;
    }
    if (sum - 1.0).abs() > 1e-5 {
        return Err(Error::Config(format!(
            "hyperparameters.priors must sum to 1, got {sum}"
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
        Algorithm::KnnClassifier | Algorithm::KnnRegressor => {
            let hp: KnnHp = parse(hyperparameters)?;
            if hp.k == 0 {
                return Err(Error::Config(
                    "hyperparameters.k must be >= 1, got 0".into(),
                ));
            }
            Hyperparameters::Knn(hp)
        }
        Algorithm::GaussianNb => {
            let mut hp: GaussianNbHp = parse(hyperparameters)?;
            check_priors(&mut hp.priors)?;
            Hyperparameters::GaussianNb(hp)
        }
        Algorithm::BernoulliNb => {
            let mut hp: BernoulliNbHp = parse(hyperparameters)?;
            if !hp.alpha.is_finite() || hp.alpha < 0.0 {
                return Err(Error::Config(format!(
                    "hyperparameters.alpha must be a finite number >= 0, got {}",
                    hp.alpha
                )));
            }
            if hp.alpha == 0.0 {
                hp.alpha = 0.0;
            }
            if let Some(b) = hp.binarize.as_mut() {
                if !b.is_finite() {
                    return Err(Error::Config(format!(
                        "hyperparameters.binarize must be a finite number, got {b}"
                    )));
                }
                if *b == 0.0 {
                    *b = 0.0;
                }
            }
            check_priors(&mut hp.priors)?;
            Hyperparameters::BernoulliNb(hp)
        }
        other => {
            return Err(Error::Runtime(format!(
                "internal error: `{other}` is not a neighbors or naive Bayes algorithm"
            )));
        }
    })
}

/// A fitted kNN or naive Bayes model.
enum Model {
    Knnc(Knnc),
    Knnr(Knnr),
    Gnb(Gnb),
    Bnb(Bnb),
}

fn predict_err(e: ::smartcore::error::Failed) -> Error {
    Error::Runtime(format!("smartcore predict failed: {e}"))
}

impl FittedModel for Model {
    fn predict(&self, x: &Matrix) -> Result<Vec<f64>, Error> {
        let classes = |y: Vec<u32>| y.into_iter().map(f64::from).collect();
        match self {
            Self::Knnc(m) => m.predict(x).map(classes),
            Self::Knnr(m) => m.predict(x),
            Self::Gnb(m) => m.predict(x).map(classes),
            Self::Bnb(m) => m.predict(x).map(classes),
        }
        .map_err(predict_err)
    }

    fn to_json(&self) -> Result<Value, Error> {
        match self {
            Self::Knnc(m) => serde_json::to_value(m),
            Self::Knnr(m) => serde_json::to_value(m),
            Self::Gnb(m) => serde_json::to_value(m),
            Self::Bnb(m) => serde_json::to_value(m),
        }
        .map_err(|e| Error::Runtime(format!("failed to serialize model: {e}")))
    }
}

/// Fits `algorithm` on `x` and `y` ([`Target::Classes`] for classifiers, [`Target::Values`] for
/// regressors); `seed` is unused (all algorithms in this family are deterministic).
pub(crate) fn fit(
    algorithm: Algorithm,
    hyperparameters: &Hyperparameters,
    x: &Matrix,
    y: &Target,
    _seed: u64,
) -> Result<Box<dyn FittedModel>, Error> {
    let (rows, _) = x.shape();
    let model = match (algorithm, hyperparameters, y) {
        (Algorithm::KnnClassifier, Hyperparameters::Knn(hp), Target::Classes(y)) => {
            if hp.k > rows {
                return Err(Error::Runtime(format!(
                    "knn_classifier needs at least k = {} rows, the dataset has {rows}",
                    hp.k
                )));
            }
            let p = KNNClassifierParameters::default()
                .with_k(hp.k)
                .with_weight(hp.weight.into())
                .with_algorithm(hp.algorithm.into());
            Model::Knnc(Knnc::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        (Algorithm::KnnRegressor, Hyperparameters::Knn(hp), Target::Values(y)) => {
            if hp.k > rows {
                return Err(Error::Runtime(format!(
                    "knn_regressor needs at least k = {} rows, the dataset has {rows}",
                    hp.k
                )));
            }
            let p = KNNRegressorParameters::default()
                .with_k(hp.k)
                .with_weight(hp.weight.into())
                .with_algorithm(hp.algorithm.into());
            Model::Knnr(Knnr::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        (Algorithm::GaussianNb, Hyperparameters::GaussianNb(hp), Target::Classes(y)) => {
            let p = GaussianNBParameters {
                priors: hp.priors.clone(),
            };
            Model::Gnb(Gnb::fit(x, y, p).map_err(map_smartcore_err)?)
        }
        (Algorithm::BernoulliNb, Hyperparameters::BernoulliNb(hp), Target::Classes(y)) => {
            let mut p = BernoulliNBParameters::<f64>::default().with_alpha(hp.alpha);
            p.priors = hp.priors.clone();
            p.binarize = hp.binarize;
            Model::Bnb(Bnb::fit(x, y, p).map_err(map_smartcore_err)?)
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

    const ALL: [&str; 4] = [
        "knn_classifier",
        "knn_regressor",
        "gaussian_nb",
        "bernoulli_nb",
    ];

    /// `y = 2*x1 + x2`, 24 rows, continuous.
    fn regression_batch() -> RecordBatch {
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
    fn three_class_batch() -> RecordBatch {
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

    fn batch_for(algorithm: &str) -> RecordBatch {
        if algorithm == "knn_regressor" {
            regression_batch()
        } else {
            separable_logistic_batch_int64()
        }
    }

    #[test]
    fn neighbors_hyperparameters_defaults_and_validation() {
        for a in ALL {
            let cfg = TrainSmartcoreConfig::parse(&json!({ "algorithm": a })).unwrap();
            let hp = cfg.algorithm.hyperparameters_json().unwrap();
            assert!(hp.is_object(), "{a}: {hp}");
        }
        assert_eq!(
            parse_hyperparameters(Algorithm::KnnClassifier, None).unwrap(),
            Hyperparameters::Knn(KnnHp::default())
        );
        assert_eq!(
            parse_hyperparameters(Algorithm::GaussianNb, None).unwrap(),
            Hyperparameters::GaussianNb(GaussianNbHp::default())
        );
        assert_eq!(
            parse_hyperparameters(Algorithm::BernoulliNb, None).unwrap(),
            Hyperparameters::BernoulliNb(BernoulliNbHp::default())
        );
        // Valid explicit options.
        assert_eq!(
            parse_hyperparameters(
                Algorithm::KnnRegressor,
                Some(json!({ "k": 5, "weight": "distance", "algorithm": "linear_search" })),
            )
            .unwrap(),
            Hyperparameters::Knn(KnnHp {
                k: 5,
                weight: KnnWeight::Distance,
                algorithm: KnnAlgorithm::LinearSearch,
            })
        );
        assert_eq!(
            parse_hyperparameters(
                Algorithm::BernoulliNb,
                Some(json!({ "alpha": 0.5, "binarize": null, "priors": [0.3, 0.7] })),
            )
            .unwrap(),
            Hyperparameters::BernoulliNb(BernoulliNbHp {
                alpha: 0.5,
                binarize: None,
                priors: Some(vec![0.3, 0.7]),
            })
        );

        let bad = [
            ("knn_classifier", json!({ "k": 0 })),
            ("knn_classifier", json!({ "weight": "invalid" })),
            ("knn_classifier", json!({ "algorithm": "kd_tree" })),
            ("knn_classifier", json!({ "unknown": 1 })),
            ("knn_regressor", json!({ "k": 0 })),
            ("knn_regressor", json!({ "extra": true })),
            ("gaussian_nb", json!({ "priors": [] })),
            ("gaussian_nb", json!({ "priors": [-0.1, 1.1] })),
            ("gaussian_nb", json!({ "priors": [0.2, 0.2] })),
            ("gaussian_nb", json!({ "alpha": 1.0 })),
            ("bernoulli_nb", json!({ "alpha": -0.5 })),
            ("bernoulli_nb", json!({ "priors": [] })),
            ("bernoulli_nb", json!({ "priors": [0.4, 0.4] })),
            ("bernoulli_nb", json!({ "unknown_field": 2 })),
        ];
        for (a, hp) in bad {
            let err =
                TrainSmartcoreConfig::parse(&json!({ "algorithm": a, "hyperparameters": hp }))
                    .unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{a} {hp}: {err:?}");
        }
    }

    #[tokio::test]
    async fn neighbors_fit_deterministic() {
        for a in ALL {
            let mut models = Vec::new();
            for _ in 0..2 {
                let store = Arc::new(MemoryStore::new());
                let inputs = store_features(&store, &batch_for(a), Some("y")).await;
                let (_w, drafts) = run_block(&store, &inputs, json!({ "algorithm": a }))
                    .await
                    .unwrap_or_else(|e| panic!("{a}: {e}"));
                let draft = drafts.get(MODEL).unwrap();
                let DraftPayload::File(path) = &draft.payload else {
                    panic!("expected file");
                };
                models.push(std::fs::read(path).unwrap());
            }
            assert_eq!(models[0], models[1], "{a}: different model.json");
        }
    }

    #[tokio::test]
    async fn neighbors_fit_writes_native_wrapper_with_classes() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_features(&store, &three_class_batch(), Some("y")).await;
        let (_w, drafts) = run_block(
            &store,
            &inputs,
            json!({
                "algorithm": "knn_classifier",
                "hyperparameters": { "k": 5, "weight": "distance", "algorithm": "linear_search" }
            }),
        )
        .await
        .unwrap();
        let draft = drafts.get(MODEL).unwrap();
        let model = read_model_json(draft);
        assert_eq!(model["v"], 2);
        assert_eq!(model["classes"], json!(["high", "low", "mid"]));
        assert_eq!(model["framework_version"], "0.7");
        assert_eq!(draft.manifest.metadata["hyperparameters"]["k"], 5);
        assert_eq!(
            draft.manifest.metadata["hyperparameters"]["weight"],
            "distance"
        );
        assert_eq!(
            draft.manifest.metadata["hyperparameters"]["algorithm"],
            "linear_search"
        );
    }

    #[tokio::test]
    async fn neighbors_fit_rejects_k_greater_than_rows() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_features(&store, &regression_batch(), Some("y")).await;
        let err = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "knn_regressor", "hyperparameters": { "k": 100 } }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");
    }

    #[tokio::test]
    async fn neighbors_fit_rejects_mismatched_priors_len() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_features(&store, &three_class_batch(), Some("y")).await;
        for a in ["gaussian_nb", "bernoulli_nb"] {
            let err = run_block(
                &store,
                &inputs,
                json!({ "algorithm": a, "hyperparameters": { "priors": [0.5, 0.5] } }),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, Error::Runtime(_)), "{a}: {err:?}");
        }
    }
}
