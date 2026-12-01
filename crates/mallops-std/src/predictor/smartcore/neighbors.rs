//! kNN and naive Bayes family (`knn_classifier`, `knn_regressor`, `gaussian_nb`, `bernoulli_nb`):
//! validates the payload structure before deserializing and predicts the [`native`] types `Knnc`,
//! `Knnr`, `Gnb`, `Bnb`.
//!
//! A crafted `model.json` must not crash a serving worker (ADR-0010 D3): required `Option` fields,
//! matrix dimensions, neighbor counts and tree/class indices are checked on the raw JSON first,
//! and predictions run inside `catch_unwind`.
//!
//! [`native`]: crate::smartcore_model::native

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use ::smartcore::linalg::basic::matrix::DenseMatrix;
use mallops_core::{BoxFuture, Error};
use serde::de::DeserializeOwned;
use serde_json::{Map, Number, Value};

use super::super::{LoadedPredictor, PredictInput};
use super::{bad, class_values, feature_row};
use crate::smartcore_model::{
    Algorithm, NativeModel,
    native::{Bnb, Gnb, Knnc, Knnr, Matrix},
};

/// `v[key]`, which must be present and not `null`.
fn field<'a>(v: &'a Value, key: &str) -> Result<&'a Value, Error> {
    match v.get(key) {
        None | Some(Value::Null) => Err(bad(format!("model is missing `{key}`"))),
        Some(f) => Ok(f),
    }
}

fn non_empty_array<'a>(v: &'a Value, key: &str) -> Result<&'a Vec<Value>, Error> {
    match field(v, key)?.as_array() {
        Some(a) if !a.is_empty() => Ok(a),
        _ => Err(bad(format!("model `{key}` must be a non-empty array"))),
    }
}

fn usize_value(v: &Value, what: &str) -> Result<usize, Error> {
    v.as_u64()
        .and_then(|i| usize::try_from(i).ok())
        .ok_or_else(|| bad(format!("{what} must be an unsigned integer")))
}

fn check_finite_array(v: &Value, len: usize, what: &str) -> Result<(), Error> {
    let ok = v.as_array().is_some_and(|a| {
        a.len() == len && a.iter().all(|x| x.as_f64().is_some_and(f64::is_finite))
    });
    if !ok {
        return Err(bad(format!("{what} must hold {len} finite numbers")));
    }
    Ok(())
}

fn check_finite_matrix(v: &Value, rows: usize, cols: usize, what: &str) -> Result<(), Error> {
    let Some(arr) = v.as_array().filter(|a| a.len() == rows) else {
        return Err(bad(format!("{what} must have {rows} rows")));
    };
    for row in arr {
        check_finite_array(row, cols, what)?;
    }
    Ok(())
}

/// Checks a serialized `CoverTree` node recursively: every `idx` must index `data`.
fn check_cover_node(node: &Value, n_samples: usize) -> Result<(), Error> {
    let idx = usize_value(field(node, "idx")?, "cover tree node `idx`")?;
    if idx >= n_samples {
        return Err(bad(format!(
            "cover tree node `idx` {idx} is out of bounds for {n_samples} samples"
        )));
    }
    let children = field(node, "children")?
        .as_array()
        .ok_or_else(|| bad("cover tree node `children` must be an array"))?;
    for child in children {
        check_cover_node(child, n_samples)?;
    }
    Ok(())
}

/// Checks a serialized `KNNAlgorithm` (`LinearSearch` or `CoverTree`) and returns the number of
/// training samples `data.len()`.
fn check_knn_algorithm(alg: &Value, n_features: usize) -> Result<usize, Error> {
    let obj = alg
        .as_object()
        .ok_or_else(|| bad("knn `knn_algorithm` must be an object"))?;
    let (variant, inner) = if let Some(inner) = obj.get("LinearSearch") {
        ("LinearSearch", inner)
    } else if let Some(inner) = obj.get("CoverTree") {
        ("CoverTree", inner)
    } else {
        return Err(bad(
            "knn `knn_algorithm` must be `LinearSearch` or `CoverTree`",
        ));
    };
    let data = non_empty_array(inner, "data")?;
    for row in data {
        check_finite_array(row, n_features, "knn `data` row")?;
    }
    if variant == "CoverTree" {
        check_cover_node(field(inner, "root")?, data.len())?;
    }
    Ok(data.len())
}

fn check_knn_k(model: &Value, n_samples: usize) -> Result<(), Error> {
    let k = usize_value(field(model, "k")?, "knn `k`")?;
    if k == 0 || k > n_samples {
        return Err(bad(format!("knn `k` must be in 1..={n_samples}, got {k}")));
    }
    Ok(())
}

fn check_class_labels(labels: &Value, n_classes: usize, what: &str) -> Result<usize, Error> {
    let arr = labels
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or_else(|| bad(format!("{what} must be a non-empty array")))?;
    for v in arr {
        let c = usize_value(v, what)?;
        if c >= n_classes {
            return Err(bad(format!(
                "{what} contains class index {c} >= {n_classes}"
            )));
        }
    }
    Ok(arr.len())
}

/// Structural validation of `model` (smartcore's serde form of `algorithm`).
fn validate(
    algorithm: Algorithm,
    model: &Value,
    n_features: usize,
    n_classes: Option<usize>,
) -> Result<(), Error> {
    match algorithm {
        Algorithm::KnnClassifier => {
            let n_classes = n_classes.ok_or_else(|| bad("knn_classifier is missing `classes`"))?;
            let n_model_classes =
                check_class_labels(field(model, "classes")?, n_classes, "knn `classes`")?;
            if n_model_classes != n_classes {
                return Err(bad(format!(
                    "knn `classes` has {n_model_classes} entries, expected {n_classes}"
                )));
            }
            field(model, "weight")?;
            let n_samples = check_knn_algorithm(field(model, "knn_algorithm")?, n_features)?;
            check_knn_k(model, n_samples)?;
            let y = field(model, "y")?
                .as_array()
                .filter(|a| a.len() == n_samples)
                .ok_or_else(|| bad(format!("knn `y` must have {n_samples} entries")))?;
            for entry in y {
                let idx = usize_value(entry, "knn `y` entry")?;
                if idx >= n_model_classes {
                    return Err(bad(format!(
                        "knn `y` entry {idx} is out of bounds for {n_model_classes} classes"
                    )));
                }
            }
            Ok(())
        }
        Algorithm::KnnRegressor => {
            field(model, "weight")?;
            let n_samples = check_knn_algorithm(field(model, "knn_algorithm")?, n_features)?;
            check_knn_k(model, n_samples)?;
            check_finite_array(field(model, "y")?, n_samples, "knn `y`")
        }
        Algorithm::GaussianNb => {
            let n_classes = n_classes.ok_or_else(|| bad("gaussian_nb is missing `classes`"))?;
            let dist = field(field(model, "inner")?, "distribution")?;
            let n_c = check_class_labels(
                field(dist, "class_labels")?,
                n_classes,
                "gaussian_nb `class_labels`",
            )?;
            let counts = field(dist, "class_count")?
                .as_array()
                .filter(|a| a.len() == n_c);
            if counts.is_none() {
                return Err(bad(format!(
                    "gaussian_nb `class_count` must have {n_c} entries"
                )));
            }
            check_finite_array(
                field(dist, "class_priors")?,
                n_c,
                "gaussian_nb `class_priors`",
            )?;
            check_finite_matrix(
                field(dist, "theta")?,
                n_c,
                n_features,
                "gaussian_nb `theta`",
            )?;
            check_finite_matrix(field(dist, "var")?, n_c, n_features, "gaussian_nb `var`")
        }
        Algorithm::BernoulliNb => {
            let n_classes = n_classes.ok_or_else(|| bad("bernoulli_nb is missing `classes`"))?;
            let dist = field(field(model, "inner")?, "distribution")?;
            let n_c = check_class_labels(
                field(dist, "class_labels")?,
                n_classes,
                "bernoulli_nb `class_labels`",
            )?;
            let counts = field(dist, "class_count")?
                .as_array()
                .filter(|a| a.len() == n_c);
            if counts.is_none() {
                return Err(bad(format!(
                    "bernoulli_nb `class_count` must have {n_c} entries"
                )));
            }
            let dist_features =
                usize_value(field(dist, "n_features")?, "bernoulli_nb `n_features`")?;
            if dist_features != n_features {
                return Err(bad(format!(
                    "bernoulli_nb `n_features` is {dist_features}, expected {n_features}"
                )));
            }
            check_finite_array(
                field(dist, "class_priors")?,
                n_c,
                "bernoulli_nb `class_priors`",
            )?;
            check_finite_matrix(
                field(dist, "feature_log_prob")?,
                n_c,
                n_features,
                "bernoulli_nb `feature_log_prob`",
            )?;
            let fc = field(dist, "feature_count")?
                .as_array()
                .filter(|a| a.len() == n_c)
                .ok_or_else(|| bad(format!("bernoulli_nb `feature_count` must have {n_c} rows")))?;
            for row in fc {
                let ok = row.as_array().is_some_and(|r| r.len() == n_features);
                if !ok {
                    return Err(bad(format!(
                        "bernoulli_nb `feature_count` rows must have {n_features} entries"
                    )));
                }
            }
            Ok(())
        }
        other => Err(bad(format!(
            "`{other}` is not a neighbors or naive Bayes algorithm"
        ))),
    }
}

fn from_value<T: DeserializeOwned>(model: Value) -> Result<T, Error> {
    serde_json::from_value(model).map_err(|e| bad(format!("invalid smartcore model: {e}")))
}

enum Model {
    Knnc(Knnc),
    Knnr(Knnr),
    Gnb(Gnb),
    Bnb(Bnb),
}

/// Raw smartcore output for a batch: class indices (classifiers) or values (regressor), plus
/// class probabilities for `knn_classifier`.
struct Raw {
    values: Vec<f64>,
    probabilities: Option<Vec<Vec<f64>>>,
}

fn failed(e: ::smartcore::error::Failed) -> Error {
    bad(format!("smartcore predict failed: {e}"))
}

impl Model {
    fn predict(&self, x: &Matrix) -> Result<Raw, Error> {
        let classes = |y: Vec<u32>| y.into_iter().map(f64::from).collect::<Vec<_>>();
        let values = match self {
            Self::Knnc(m) => m.predict(x).map(classes),
            Self::Knnr(m) => m.predict(x),
            Self::Gnb(m) => m.predict(x).map(classes),
            Self::Bnb(m) => m.predict(x).map(classes),
        }
        .map_err(failed)?;
        let probabilities = match self {
            Self::Knnc(m) => Some(m.predict_proba(x).map_err(failed)?),
            Self::Knnr(_) | Self::Gnb(_) | Self::Bnb(_) => None,
        };
        Ok(Raw {
            values,
            probabilities,
        })
    }
}

struct Loaded {
    features: Vec<String>,
    /// `Some` for classifiers: the class of each smartcore class index.
    classes: Option<Vec<Value>>,
    model: Arc<Model>,
}

/// The `probabilities` key of a class: its string form.
fn class_key(class: &Value) -> String {
    class
        .as_str()
        .map_or_else(|| class.to_string(), str::to_owned)
}

fn number(v: f64) -> Result<Value, Error> {
    Number::from_f64(v)
        .map(Value::Number)
        .ok_or_else(|| bad("prediction produced a non-finite value"))
}

impl Loaded {
    /// Builds the `{"prediction": …}` objects of `raw`, one per row.
    fn outputs(&self, raw: Raw) -> Result<Vec<PredictInput>, Error> {
        let mut out = Vec::with_capacity(raw.values.len());
        for (i, v) in raw.values.iter().enumerate() {
            let mut obj = Map::new();
            match &self.classes {
                Some(classes) => {
                    // ponytail: class indices are small non-negative integers stored as f64.
                    let class = classes
                        .get(*v as usize)
                        .ok_or_else(|| bad("model predicted a class outside `classes`"))?;
                    obj.insert("prediction".into(), class.clone());
                    if let Some(p) = raw.probabilities.as_ref().map(|p| &p[i]) {
                        if p.len() != classes.len() {
                            return Err(bad("model probabilities do not match `classes`"));
                        }
                        let mut by_class = Map::new();
                        for (c, p) in classes.iter().zip(p) {
                            by_class.insert(class_key(c), number(*p)?);
                        }
                        obj.insert("probabilities".into(), Value::Object(by_class));
                    }
                }
                None => {
                    obj.insert("prediction".into(), number(*v)?);
                }
            }
            out.push(PredictInput::Json(Value::Object(obj)));
        }
        Ok(out)
    }
}

/// Predicts `rows` (row-major, `n_features` columns) with `model`, turning panics into errors.
fn predict_rows(model: &Model, rows: Vec<f64>, n_features: usize) -> Result<Raw, Error> {
    let n = rows.len() / n_features;
    let x = DenseMatrix::new(n, n_features, rows, false)
        .map_err(|e| bad(format!("failed to build the feature matrix: {e}")))?;
    catch_unwind(AssertUnwindSafe(|| model.predict(&x)))
        .map_err(|_| bad("smartcore panicked while predicting: malformed model"))?
}

impl LoadedPredictor for Loaded {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        Box::pin(async move {
            let rows = feature_row(&self.features, input)?;
            let raw = predict_rows(&self.model, rows, self.features.len())?;
            self.outputs(raw)?
                .pop()
                .ok_or_else(|| bad("model returned no prediction"))
        })
    }

    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
        Box::pin(async move {
            if inputs.is_empty() {
                return Ok(Vec::new());
            }
            let mut rows = Vec::with_capacity(inputs.len() * self.features.len());
            for input in inputs {
                rows.extend(feature_row(&self.features, input)?);
            }
            let model = Arc::clone(&self.model);
            let n_features = self.features.len();
            let raw = tokio::task::spawn_blocking(move || predict_rows(&model, rows, n_features))
                .await
                .map_err(|e| bad(format!("blocking task failed: {e}")))??;
            self.outputs(raw)
        })
    }
}

/// Loads `model`, already validated by the dispatch (schema version, `framework_version`,
/// flavor ↔ algorithm, `features`, `target` and `classes` presence). Every problem with
/// `model.model` is an [`Error::Runtime`]; predictions are `{"prediction": …}` objects
/// (classifiers: the class from `classes`, with its original JSON type; `knn_classifier` also
/// returns `"probabilities"`, keyed by the string form of each class).
pub(super) fn load(model: NativeModel) -> Result<Box<dyn LoadedPredictor>, Error> {
    let n_classes = model
        .classes
        .as_ref()
        .map(crate::smartcore_model::ModelClasses::len);
    validate(
        model.algorithm,
        &model.model,
        model.features.len(),
        n_classes,
    )?;
    let raw = model.model;
    let typed = match model.algorithm {
        Algorithm::KnnClassifier => Model::Knnc(from_value(raw)?),
        Algorithm::KnnRegressor => Model::Knnr(from_value(raw)?),
        Algorithm::GaussianNb => Model::Gnb(from_value(raw)?),
        Algorithm::BernoulliNb => Model::Bnb(from_value(raw)?),
        other => {
            return Err(bad(format!(
                "`{other}` is not a neighbors or naive Bayes algorithm"
            )));
        }
    };
    Ok(Box::new(Loaded {
        features: model.features,
        classes: model.classes.map(class_values),
        model: Arc::new(typed),
    }))
}

#[cfg(all(test, feature = "train-smartcore"))]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray};
    use mallops_core::{Artifact, ArtifactId, DraftPayload, MemoryStore};
    use serde_json::json;

    use super::*;
    use crate::predictor::{Predictor, SmartcorePredictor, conformance};
    use crate::smartcore_model::MODEL_FILE;
    use crate::train::smartcore::MODEL;
    use crate::train::smartcore::tests::{
        run_block, separable_logistic_batch_int64, store_features,
    };

    /// `y = 2*x1 + x2`, 24 rows.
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

    const ROWS: [[f64; 2]; 3] = [[-5.0, 1.0], [0.0, 2.0], [4.0, 3.0]];

    /// A fitted model: its artifact, the directory holding `model.json` and the parsed wrapper.
    struct Fitted {
        _workdir: tempfile::TempDir,
        artifact: Artifact,
        dir: std::path::PathBuf,
        wrapper: Value,
    }

    async fn fit(config: Value, batch: &RecordBatch) -> Fitted {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_features(&store, batch, Some("y")).await;
        let (workdir, drafts) = run_block(&store, &inputs, config).await.unwrap();
        let draft = drafts.get(MODEL).unwrap();
        let DraftPayload::File(path) = &draft.payload else {
            panic!("expected DraftPayload::File");
        };
        let wrapper = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        Fitted {
            artifact: Artifact::new(ArtifactId::from_bytes([1; 32]), draft.manifest.clone()),
            dir: path.parent().unwrap().to_path_buf(),
            wrapper,
            _workdir: workdir,
        }
    }

    fn matrix() -> Matrix {
        let flat = ROWS.iter().flatten().copied().collect();
        DenseMatrix::new(ROWS.len(), 2, flat, false).unwrap()
    }

    fn inputs() -> Vec<PredictInput> {
        ROWS.iter()
            .map(|[x1, x2]| PredictInput::Json(json!({ "x1": x1, "x2": x2 })))
            .collect()
    }

    /// Expected outputs of a classifier, from smartcore's own class indices.
    fn class_out(classes: &Value, idx: &[u32], proba: Option<&[Vec<f64>]>) -> Vec<PredictInput> {
        let classes = classes.as_array().unwrap();
        idx.iter()
            .enumerate()
            .map(|(i, &c)| {
                let mut obj = json!({ "prediction": classes[c as usize] });
                if let Some(p) = proba {
                    let by_class: Map<String, Value> = classes
                        .iter()
                        .zip(&p[i])
                        .map(|(k, &v)| (class_key(k), json!(v)))
                        .collect();
                    obj["probabilities"] = Value::Object(by_class);
                }
                PredictInput::Json(obj)
            })
            .collect()
    }

    fn reg_out(values: &[f64]) -> Vec<PredictInput> {
        values
            .iter()
            .map(|v| PredictInput::Json(json!({ "prediction": v })))
            .collect()
    }

    async fn check(f: &Fitted, expected: Vec<PredictInput>) {
        let cases: Vec<_> = inputs().into_iter().zip(expected).collect();
        let predictor = SmartcorePredictor::new();
        assert!(!predictor.executes_code());
        let malformed = PredictInput::Json(json!({ "x1": 1.0 }));
        conformance::check(&predictor, &f.artifact, &f.dir, &cases, malformed)
            .await
            .unwrap();
    }

    fn typed<T: DeserializeOwned>(f: &Fitted) -> T {
        serde_json::from_value(f.wrapper["model"].clone()).unwrap()
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_knn_classifier() {
        let f = fit(
            json!({ "algorithm": "knn_classifier" }),
            &separable_logistic_batch_int64(),
        )
        .await;
        let m: Knnc = typed(&f);
        let x = matrix();
        let idx = m.predict(&x).unwrap();
        let proba = m.predict_proba(&x).unwrap();
        check(&f, class_out(&f.wrapper["classes"], &idx, Some(&proba))).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_knn_regressor() {
        let f = fit(
            json!({
                "algorithm": "knn_regressor",
                "hyperparameters": { "k": 3, "weight": "distance", "algorithm": "linear_search" }
            }),
            &regression_batch(),
        )
        .await;
        let m: Knnr = typed(&f);
        check(&f, reg_out(&m.predict(&matrix()).unwrap())).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_gaussian_nb() {
        let f = fit(
            json!({ "algorithm": "gaussian_nb" }),
            &separable_logistic_batch_int64(),
        )
        .await;
        let m: Gnb = typed(&f);
        let idx = m.predict(&matrix()).unwrap();
        // Naive Bayes exposes no probabilities: only `prediction`.
        check(&f, class_out(&f.wrapper["classes"], &idx, None)).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_bernoulli_nb() {
        let f = fit(
            json!({ "algorithm": "bernoulli_nb" }),
            &separable_logistic_batch_int64(),
        )
        .await;
        let m: Bnb = typed(&f);
        let idx = m.predict(&matrix()).unwrap();
        // Naive Bayes exposes no probabilities: only `prediction`.
        check(&f, class_out(&f.wrapper["classes"], &idx, None)).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_neighbors_maps_string_classes_and_probabilities() {
        let f = fit(
            json!({
                "algorithm": "knn_classifier",
                "hyperparameters": { "k": 3, "weight": "uniform", "algorithm": "linear_search" }
            }),
            &three_class_batch(),
        )
        .await;
        let loaded = SmartcorePredictor::new()
            .load(&f.artifact, &f.dir)
            .await
            .unwrap();
        let out = loaded
            .predict(PredictInput::Json(json!({ "x1": -14.0, "x2": 0.0 })))
            .await
            .unwrap();
        let PredictInput::Json(out) = out else {
            panic!("expected JSON");
        };
        assert_eq!(out["prediction"], "low");
        assert_eq!(out["probabilities"]["low"], 1.0);
        assert_eq!(out["probabilities"]["high"], 0.0);
    }

    /// Writes `wrapper` as the `model.json` of `f` and loads it.
    async fn load_wrapper(f: &Fitted, wrapper: &Value) -> Result<Box<dyn LoadedPredictor>, Error> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(MODEL_FILE),
            serde_json::to_vec(wrapper).unwrap(),
        )
        .unwrap();
        SmartcorePredictor::new()
            .load(&f.artifact, dir.path())
            .await
    }

    /// Fits `config`, sets `pointer` to `value` in the wrapper and expects `load` to fail.
    async fn assert_rejected(config: Value, batch: &RecordBatch, pointer: &str, value: Value) {
        let f = fit(config.clone(), batch).await;
        let mut wrapper = f.wrapper.clone();
        *wrapper
            .pointer_mut(pointer)
            .unwrap_or_else(|| panic!("no {pointer} in {config}")) = value;
        let r = load_wrapper(&f, &wrapper).await;
        assert!(
            matches!(r, Err(Error::Runtime(_))),
            "{config} {pointer}: expected Runtime error, got {:?}",
            r.err()
        );
    }

    #[tokio::test]
    async fn smartcore_predictor_neighbors_reject_malformed_payload() {
        let cls = separable_logistic_batch_int64();
        let reg = regression_batch();

        let knnc = || json!({ "algorithm": "knn_classifier" });
        // k = 0 or k > n_samples.
        assert_rejected(knnc(), &cls, "/model/k", json!(0)).await;
        assert_rejected(knnc(), &cls, "/model/k", json!(10_000)).await;
        // Missing required Option field.
        assert_rejected(knnc(), &cls, "/model/classes", Value::Null).await;
        // y entry out of bounds for classes.
        assert_rejected(knnc(), &cls, "/model/y/0", json!(99)).await;
        // CoverTree root idx out of bounds.
        assert_rejected(
            knnc(),
            &cls,
            "/model/knn_algorithm/CoverTree/root/idx",
            json!(10_000),
        )
        .await;
        // Wrong feature dimension in data row.
        assert_rejected(
            knnc(),
            &cls,
            "/model/knn_algorithm/CoverTree/data/0",
            json!([1.0]),
        )
        .await;

        let knnr = || {
            json!({
                "algorithm": "knn_regressor",
                "hyperparameters": { "algorithm": "linear_search" }
            })
        };
        assert_rejected(knnr(), &reg, "/model/k", json!(0)).await;
        assert_rejected(knnr(), &reg, "/model/y", json!([1.0])).await;
        assert_rejected(
            knnr(),
            &reg,
            "/model/knn_algorithm/LinearSearch/data/0",
            json!([1.0, 2.0, 3.0]),
        )
        .await;

        let gnb = || json!({ "algorithm": "gaussian_nb" });
        assert_rejected(gnb(), &cls, "/model/inner", Value::Null).await;
        assert_rejected(
            gnb(),
            &cls,
            "/model/inner/distribution/class_priors",
            json!([1.0]),
        )
        .await;
        assert_rejected(
            gnb(),
            &cls,
            "/model/inner/distribution/theta/0",
            json!([0.0]),
        )
        .await;
        assert_rejected(gnb(), &cls, "/model/inner/distribution/var", json!([])).await;

        let bnb = || json!({ "algorithm": "bernoulli_nb" });
        assert_rejected(bnb(), &cls, "/model/inner", Value::Null).await;
        assert_rejected(
            bnb(),
            &cls,
            "/model/inner/distribution/n_features",
            json!(99),
        )
        .await;
        assert_rejected(
            bnb(),
            &cls,
            "/model/inner/distribution/feature_log_prob/0",
            json!([-0.5]),
        )
        .await;
        assert_rejected(
            bnb(),
            &cls,
            "/model/inner/distribution/class_labels/0",
            json!(99),
        )
        .await;
    }
}
