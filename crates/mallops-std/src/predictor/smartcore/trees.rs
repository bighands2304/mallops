//! Tree family (`decision_tree_*`, `random_forest_*`, `extra_trees_regressor`,
//! `xgboost_regressor`): validates the tree structure before deserializing and predicts the
//! [`native`] types `Dtc`, `Dtr`, `Rfc`, `Rfr`, `Etr`, `Xgr`.
//!
//! A crafted `model.json` must not hang or crash a serving worker (ADR-0010 D3): every node
//! array is checked on the raw JSON first (children after their parent and in range, so
//! traversal always terminates; split features in range; both children or none), and predictions
//! run inside `catch_unwind`.
//!
//! [`native`]: crate::smartcore_model::native

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use ::smartcore::linalg::basic::arrays::Array;
use ::smartcore::linalg::basic::matrix::DenseMatrix;
use mallops_core::{BoxFuture, Error};
use serde::de::DeserializeOwned;
use serde_json::{Map, Number, Value};

use super::super::{LoadedPredictor, PredictInput};
use super::{class_values, feature_row};
use crate::smartcore_model::{
    Algorithm, NativeModel,
    native::{Dtc, Dtr, Etr, Matrix, Rfc, Rfr, Xgr},
};

fn bad(msg: impl Into<String>) -> Error {
    Error::Runtime(msg.into())
}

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

fn index(node: &Value, key: &str) -> Result<Option<usize>, Error> {
    match node.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .and_then(|i| usize::try_from(i).ok())
            .map(Some)
            .ok_or_else(|| bad(format!("tree node `{key}` must be an unsigned integer"))),
    }
}

fn check_feature(node: &Value, key: &str, n_features: usize) -> Result<(), Error> {
    match index(node, key)? {
        Some(f) if f < n_features => Ok(()),
        _ => Err(bad(format!(
            "tree node `{key}` must be < the {n_features} model features"
        ))),
    }
}

/// Checks a flat node array (`true_child` / `false_child` indices).
fn check_nodes(nodes: &Value, n_features: usize) -> Result<(), Error> {
    let nodes = nodes
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or_else(|| bad("tree `nodes` must be a non-empty array"))?;
    for (i, node) in nodes.iter().enumerate() {
        match (index(node, "true_child")?, index(node, "false_child")?) {
            (None, None) => {}
            (Some(t), Some(f)) => {
                // Children come after their parent: no cycle, so traversal terminates.
                if [t, f].iter().any(|&c| c <= i || c >= nodes.len()) {
                    return Err(bad(format!(
                        "tree node {i} has a child outside ({i}, {})",
                        nodes.len()
                    )));
                }
                check_feature(node, "split_feature", n_features)?;
            }
            _ => return Err(bad(format!("tree node {i} has only one child"))),
        }
    }
    Ok(())
}

/// Checks a nested xgboost tree (`left` / `right` boxes).
fn check_nested(node: &Value, n_features: usize) -> Result<(), Error> {
    let child = |key: &str| match node.get(key) {
        None | Some(Value::Null) => None,
        Some(c) => Some(c),
    };
    match (child("left"), child("right")) {
        (None, None) => Ok(()),
        (Some(l), Some(r)) => {
            check_feature(node, "split_feature_idx", n_features)?;
            check_nested(l, n_features)?;
            check_nested(r, n_features)
        }
        _ => Err(bad("xgboost tree node has only one child")),
    }
}

/// Structural validation of `model` (smartcore's serde form of `algorithm`).
fn validate(algorithm: Algorithm, model: &Value, n_features: usize) -> Result<(), Error> {
    match algorithm {
        Algorithm::DecisionTreeClassifier => check_nodes(field(model, "nodes")?, n_features),
        Algorithm::DecisionTreeRegressor => {
            check_nodes(field(field(model, "tree_regressor")?, "nodes")?, n_features)
        }
        Algorithm::RandomForestClassifier => non_empty_array(model, "trees")?
            .iter()
            .try_for_each(|t| check_nodes(field(t, "nodes")?, n_features)),
        Algorithm::RandomForestRegressor | Algorithm::ExtraTreesRegressor => {
            non_empty_array(field(model, "forest_regressor")?, "trees")?
                .iter()
                .try_for_each(|t| check_nodes(field(t, "nodes")?, n_features))
        }
        Algorithm::XgboostRegressor => non_empty_array(model, "regressors")?
            .iter()
            .try_for_each(|t| check_nested(t, n_features)),
        other => Err(bad(format!("`{other}` is not a tree algorithm"))),
    }
}

fn from_value<T: DeserializeOwned>(model: Value) -> Result<T, Error> {
    serde_json::from_value(model).map_err(|e| bad(format!("invalid smartcore model: {e}")))
}

enum Model {
    Dtc(Dtc),
    Dtr(Dtr),
    Rfc(Rfc),
    Rfr(Rfr),
    Etr(Etr),
    Xgr(Xgr),
}

/// Raw smartcore output for a batch: class indices (classifiers) or values (regressors), plus
/// the class probabilities of the decision tree classifier.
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
            Self::Dtc(m) => m.predict(x).map(classes),
            Self::Rfc(m) => m.predict(x).map(classes),
            Self::Dtr(m) => m.predict(x),
            Self::Rfr(m) => m.predict(x),
            Self::Etr(m) => m.predict(x),
            Self::Xgr(m) => m.predict(x),
        }
        .map_err(failed)?;
        let probabilities = match self {
            Self::Dtc(m) => {
                let p = m.predict_proba(x).map_err(failed)?;
                let (rows, cols) = p.shape();
                Some(
                    (0..rows)
                        .map(|i| (0..cols).map(|j| *p.get((i, j))).collect())
                        .collect(),
                )
            }
            _ => None,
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
/// (classifiers: the class from `classes`, with its original JSON type;
/// `decision_tree_classifier` also returns `"probabilities"`, keyed by the string form of each
/// class).
pub(super) fn load(model: NativeModel) -> Result<Box<dyn LoadedPredictor>, Error> {
    validate(model.algorithm, &model.model, model.features.len())?;
    let raw = model.model;
    let typed = match model.algorithm {
        Algorithm::DecisionTreeClassifier => Model::Dtc(from_value(raw)?),
        Algorithm::DecisionTreeRegressor => Model::Dtr(from_value(raw)?),
        Algorithm::RandomForestClassifier => Model::Rfc(from_value(raw)?),
        Algorithm::RandomForestRegressor => Model::Rfr(from_value(raw)?),
        Algorithm::ExtraTreesRegressor => Model::Etr(from_value(raw)?),
        Algorithm::XgboostRegressor => Model::Xgr(from_value(raw)?),
        other => return Err(bad(format!("`{other}` is not a tree algorithm"))),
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
    fn class_out(
        classes: &Value,
        idx: &[u32],
        proba: Option<&DenseMatrix<f64>>,
    ) -> Vec<PredictInput> {
        let classes = classes.as_array().unwrap();
        idx.iter()
            .enumerate()
            .map(|(i, &c)| {
                let mut obj = json!({ "prediction": classes[c as usize] });
                if let Some(p) = proba {
                    let by_class: Map<String, Value> = classes
                        .iter()
                        .enumerate()
                        .map(|(j, k)| (class_key(k), json!(*p.get((i, j)))))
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
    async fn smartcore_predictor_conformance_decision_tree_classifier() {
        let f = fit(
            json!({ "algorithm": "decision_tree_classifier" }),
            &separable_logistic_batch_int64(),
        )
        .await;
        let m: Dtc = typed(&f);
        let x = matrix();
        let idx = m.predict(&x).unwrap();
        let proba = m.predict_proba(&x).unwrap();
        check(&f, class_out(&f.wrapper["classes"], &idx, Some(&proba))).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_decision_tree_regressor() {
        let f = fit(
            json!({ "algorithm": "decision_tree_regressor" }),
            &regression_batch(),
        )
        .await;
        let m: Dtr = typed(&f);
        check(&f, reg_out(&m.predict(&matrix()).unwrap())).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_random_forest_classifier() {
        let f = fit(
            json!({ "algorithm": "random_forest_classifier", "seed": 3,
                    "hyperparameters": { "n_trees": 7 } }),
            &separable_logistic_batch_int64(),
        )
        .await;
        let m: Rfc = typed(&f);
        let idx = m.predict(&matrix()).unwrap();
        // The forest exposes no probabilities: only `prediction`.
        check(&f, class_out(&f.wrapper["classes"], &idx, None)).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_random_forest_regressor() {
        let f = fit(
            json!({ "algorithm": "random_forest_regressor", "seed": 3 }),
            &regression_batch(),
        )
        .await;
        let m: Rfr = typed(&f);
        check(&f, reg_out(&m.predict(&matrix()).unwrap())).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_extra_trees_regressor() {
        let f = fit(
            json!({ "algorithm": "extra_trees_regressor", "seed": 3 }),
            &regression_batch(),
        )
        .await;
        let m: Etr = typed(&f);
        check(&f, reg_out(&m.predict(&matrix()).unwrap())).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_conformance_xgboost_regressor() {
        let f = fit(
            json!({ "algorithm": "xgboost_regressor", "hyperparameters": { "n_estimators": 20 } }),
            &regression_batch(),
        )
        .await;
        let m: Xgr = typed(&f);
        check(&f, reg_out(&m.predict(&matrix()).unwrap())).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_trees_maps_string_classes() {
        let f = fit(
            json!({ "algorithm": "decision_tree_classifier" }),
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
    async fn smartcore_predictor_trees_reject_malformed_structure() {
        let cls = separable_logistic_batch_int64();
        let reg = regression_batch();
        let dtc = || json!({ "algorithm": "decision_tree_classifier" });
        // Cycle: the root's true child is the root.
        assert_rejected(dtc(), &cls, "/model/nodes/0/true_child", json!(0)).await;
        // Child past the end of the array.
        assert_rejected(dtc(), &cls, "/model/nodes/0/false_child", json!(10_000)).await;
        // Split feature outside the model features.
        assert_rejected(dtc(), &cls, "/model/nodes/0/split_feature", json!(99)).await;
        // Only one child.
        assert_rejected(dtc(), &cls, "/model/nodes/0/false_child", Value::Null).await;
        assert_rejected(
            json!({ "algorithm": "decision_tree_regressor" }),
            &reg,
            "/model/tree_regressor/nodes/0/true_child",
            json!(0),
        )
        .await;
        assert_rejected(
            json!({ "algorithm": "random_forest_classifier", "hyperparameters": { "n_trees": 3 } }),
            &cls,
            "/model/trees/1/nodes/0/true_child",
            json!(0),
        )
        .await;
        for a in ["random_forest_regressor", "extra_trees_regressor"] {
            assert_rejected(
                json!({ "algorithm": a }),
                &reg,
                "/model/forest_regressor/trees/0/nodes/0/true_child",
                json!(0),
            )
            .await;
        }
        let xgb = || json!({ "algorithm": "xgboost_regressor", "hyperparameters": { "n_estimators": 3 } });
        assert_rejected(
            xgb(),
            &reg,
            "/model/regressors/0/split_feature_idx",
            json!(99),
        )
        .await;
        assert_rejected(xgb(), &reg, "/model/regressors/0/right", Value::Null).await;
        // A model missing its trees.
        assert_rejected(xgb(), &reg, "/model/regressors", json!([])).await;
    }

    #[tokio::test]
    async fn smartcore_predictor_trees_turn_panics_into_errors() {
        let f = fit(
            json!({ "algorithm": "decision_tree_classifier" }),
            &separable_logistic_batch_int64(),
        )
        .await;
        // The structure is valid, but a leaf points at a class that does not exist: smartcore
        // would index out of bounds.
        let mut wrapper = f.wrapper.clone();
        let nodes = wrapper["model"]["nodes"].as_array_mut().unwrap();
        for node in nodes.iter_mut().filter(|n| n["true_child"].is_null()) {
            node["output"] = json!(99);
        }
        let loaded = load_wrapper(&f, &wrapper).await.unwrap();
        let (a, b) = (
            loaded.predict(inputs()[0].clone()).await,
            loaded.predict_batch(inputs()).await,
        );
        assert!(matches!(a, Err(Error::Runtime(_))), "{a:?}");
        assert!(matches!(b, Err(Error::Runtime(_))), "{b:?}");
    }
}
