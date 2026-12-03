//! Predictor for the smartcore flavors produced by `std/train.smartcore`.
//!
//! The linear family (`smartcore-logistic`, `smartcore-linear`) is the canonical `model.json`,
//! evaluated here with its documented inference rule. Every other flavor is a `NativeModel`
//! wrapper: this file validates it and hands it to its family module (`trees`, `neighbors`,
//! `cluster`), whose `load(NativeModel) -> Result<Box<dyn LoadedPredictor>, Error>` validates the
//! structure of the smartcore model, deserializes it (`smartcore_model::native` types) and wraps
//! it in the shared `LoadedNative`, which builds the feature matrix, predicts inside
//! `catch_unwind` and shapes the outputs.
//!
//! # Input / output shape
//!
//! - **Input:** [`PredictInput::Json`] containing a JSON object whose keys match the model's
//!   `features` list **exactly** (missing or extra keys are rejected). Each value must be a
//!   finite JSON number or a boolean (`true` = `1.0`, `false` = `0.0`). [`PredictInput::Bytes`]
//!   and non-object JSON values are rejected with [`Error::Runtime`].
//! - **Output (`smartcore-logistic`):**
//!   - binary (`v: 1`): [`PredictInput::Json`] object
//!     `{"prediction": <class>, "probability": <f64>}`, where
//!     `p = 1 / (1 + exp(-(intercept + Σ coefficients[i] * x[i])))`, and `prediction` is
//!     `classes[1]` (with its original JSON type: integer, boolean, or string) when
//!     `p >= threshold`, otherwise `classes[0]`.
//!   - multiclass (`v: 2`): [`PredictInput::Json`] object
//!     `{"prediction": <class>, "probabilities": {<class string>: <f64>, ...}}`, computed via
//!     softmax over `z[c] = intercepts[c] + Σ coefficients_by_class[c][i] * x[i]`.
//! - **Output (`smartcore-linear`):** [`PredictInput::Json`] object `{"prediction": <f64>}`,
//!   where `y = intercept + Σ coefficients[i] * x[i]` (covers `linear_regression`, `ridge`,
//!   `lasso`, and `elastic_net`).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;

use ::smartcore::error::Failed;
use ::smartcore::linalg::basic::matrix::DenseMatrix;
use mallops_core::{Artifact, ArtifactKind, BoxFuture, Error};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Number, Value, json};

use crate::smartcore_model::{
    ALL_FLAVORS, Algorithm, FLAVOR_LINEAR, FLAVOR_LOGISTIC, FRAMEWORK_VERSION, MODEL_FILE,
    MODEL_SCHEMA_VERSION, MODEL_SCHEMA_VERSION_2, ModelClasses, ModelPayload,
    MulticlassLogisticPayload, NativeModel, Task, native::Matrix,
};

use super::{LoadedPredictor, PredictInput, Predictor};

mod cluster;
mod neighbors;
mod trees;

/// Serves the smartcore models of `std/train.smartcore` in-process (every flavor it produces).
///
/// # Input / output shape
///
/// - **Input:** [`PredictInput::Json`] object with exactly the keys listed in `model.json`'s
///   `features` array; values must be finite numbers or booleans (`true` = `1.0`, `false` = `0.0`).
/// - **Output, classifiers:** `{"prediction": <class>}` preserving the original JSON type of
///   `classes`; with class probabilities (logistic regression, decision tree, kNN) a binary model
///   adds `"probability": P(classes[1])` and a multiclass one adds
///   `"probabilities": {<class string>: <f64>, ...}`.
/// - **Output, regressors:** `{"prediction": <f64>}`.
/// - **Output (`smartcore-kmeans`):** `{"prediction": <cluster id>}` (integer).
///
/// See `docs/reference/predictor.md` for the per-flavor table.
#[derive(Debug, Default)]
pub struct SmartcorePredictor;

impl SmartcorePredictor {
    /// Creates the predictor.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Predictor for SmartcorePredictor {
    fn flavors(&self) -> &[&str] {
        ALL_FLAVORS
    }

    fn executes_code(&self) -> bool {
        false
    }

    fn load<'a>(
        &'a self,
        artifact: &'a Artifact,
        payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
        Box::pin(async move {
            let manifest = artifact.manifest();
            if manifest.kind != ArtifactKind::Model {
                return Err(Error::Config(format!(
                    "expected a model artifact, got `{}`",
                    manifest.kind
                )));
            }
            if manifest.format != "json" {
                return Err(Error::Config(format!(
                    "expected model format `json`, got `{}`",
                    manifest.format
                )));
            }
            let flavor = manifest.flavor.as_deref().ok_or_else(|| {
                Error::Config("model artifact manifest is missing `flavor`".into())
            })?;
            if !self.flavors().contains(&flavor) {
                return Err(Error::Config(format!(
                    "unsupported smartcore flavor `{flavor}`"
                )));
            }

            let model_path = payload_dir.join(MODEL_FILE);
            let bytes = std::fs::read(&model_path)
                .map_err(|e| Error::Runtime(format!("{}: {e}", model_path.display())))?;
            if flavor != FLAVOR_LOGISTIC && flavor != FLAVOR_LINEAR {
                let model: NativeModel = serde_json::from_slice(&bytes)
                    .map_err(|e| Error::Runtime(format!("invalid {MODEL_FILE}: {e}")))?;
                return load_native(flavor, model);
            }
            let loaded = if flavor == FLAVOR_LOGISTIC {
                #[derive(Deserialize)]
                struct SchemaVersion {
                    v: u32,
                }
                let version: SchemaVersion = serde_json::from_slice(&bytes)
                    .map_err(|e| Error::Runtime(format!("invalid {MODEL_FILE}: {e}")))?;
                match version.v {
                    MODEL_SCHEMA_VERSION => {
                        let payload: ModelPayload = serde_json::from_slice(&bytes)
                            .map_err(|e| Error::Runtime(format!("invalid {MODEL_FILE}: {e}")))?;
                        LoadedSmartcore::from_payload(flavor, payload)?
                    }
                    MODEL_SCHEMA_VERSION_2 => {
                        let payload: MulticlassLogisticPayload = serde_json::from_slice(&bytes)
                            .map_err(|e| Error::Runtime(format!("invalid {MODEL_FILE}: {e}")))?;
                        LoadedSmartcore::from_multiclass_logistic(payload)?
                    }
                    v => {
                        return Err(bad(format!(
                            "unsupported model schema version {v}, expected {MODEL_SCHEMA_VERSION} or {MODEL_SCHEMA_VERSION_2}"
                        )));
                    }
                }
            } else {
                let payload: ModelPayload = serde_json::from_slice(&bytes)
                    .map_err(|e| Error::Runtime(format!("invalid {MODEL_FILE}: {e}")))?;
                LoadedSmartcore::from_payload(flavor, payload)?
            };
            Ok(Box::new(loaded) as Box<dyn LoadedPredictor>)
        })
    }
}

enum LoadedKind {
    LogisticBinary {
        intercept: f64,
        coefficients: Vec<f64>,
        classes: [Value; 2],
        threshold: f64,
    },
    LogisticMulticlass {
        intercepts: Vec<f64>,
        coefficients_by_class: Vec<Vec<f64>>,
        classes: Vec<Value>,
        class_keys: Vec<String>,
    },
    Linear {
        intercept: f64,
        coefficients: Vec<f64>,
    },
}

struct LoadedSmartcore {
    features: Vec<String>,
    kind: LoadedKind,
}

fn bad(msg: impl Into<String>) -> Error {
    Error::Runtime(msg.into())
}

/// The classes as JSON values, with their original type; a class index points into it.
pub(super) fn class_values(classes: ModelClasses) -> Vec<Value> {
    match classes {
        ModelClasses::Int64(v) => v.into_iter().map(Value::from).collect(),
        ModelClasses::Bool(v) => v.into_iter().map(Value::from).collect(),
        ModelClasses::String(v) => v.into_iter().map(Value::from).collect(),
    }
}

/// Reads one prediction input as a feature row in `features` order: a JSON object with exactly
/// those keys, each a finite number or a boolean (`true` = `1.0`); anything else is an
/// [`Error::Runtime`].
pub(super) fn feature_row(features: &[String], input: PredictInput) -> Result<Vec<f64>, Error> {
    let map = match input {
        PredictInput::Json(Value::Object(map)) => map,
        PredictInput::Json(_) => {
            return Err(Error::Runtime(
                "smartcore predictor expects a JSON object of feature values".into(),
            ));
        }
        _ => {
            return Err(Error::Runtime(
                "smartcore predictor expects JSON input".into(),
            ));
        }
    };
    let row = features
        .iter()
        .map(|name| {
            let raw = map
                .get(name)
                .ok_or_else(|| Error::Runtime(format!("missing feature `{name}`")))?;
            raw.as_f64()
                .or_else(|| raw.as_bool().map(f64::from))
                .filter(|v| v.is_finite())
                .ok_or_else(|| {
                    bad(format!(
                        "feature `{name}` must be a finite number or boolean"
                    ))
                })
        })
        .collect::<Result<Vec<f64>, Error>>()?;
    if map.len() != features.len() {
        let extra = map
            .keys()
            .find(|k| !features.iter().any(|f| f == *k))
            .map_or("<unknown>", String::as_str);
        return Err(Error::Runtime(format!("unexpected feature `{extra}`")));
    }
    Ok(row)
}

fn check_features(features: &[String]) -> Result<(), Error> {
    if features.is_empty() {
        return Err(bad("model `features` list must not be empty"));
    }
    if let Some((_, f)) = features
        .iter()
        .enumerate()
        .find(|(i, f)| features[..*i].contains(f))
    {
        return Err(bad(format!("duplicate feature `{f}` in model payload")));
    }
    Ok(())
}

/// Validates the [`NativeModel`] wrapper of `flavor` and loads it with its family module.
fn load_native(flavor: &str, model: NativeModel) -> Result<Box<dyn LoadedPredictor>, Error> {
    if model.v != MODEL_SCHEMA_VERSION_2 {
        return Err(bad(format!(
            "unsupported model schema version {}, expected {MODEL_SCHEMA_VERSION_2}",
            model.v
        )));
    }
    if model.framework_version != FRAMEWORK_VERSION {
        return Err(bad(format!(
            "model was trained with smartcore {}, this build serves {FRAMEWORK_VERSION}",
            model.framework_version
        )));
    }
    if model.algorithm.flavor() != flavor {
        return Err(bad(format!(
            "manifest flavor `{flavor}` does not match model algorithm `{}`",
            model.algorithm
        )));
    }
    check_features(&model.features)?;
    let clustering = model.algorithm.task() == Task::Clustering;
    match &model.target {
        Some(t) if t.is_empty() => return Err(bad("model `target` must not be empty")),
        Some(_) if clustering => return Err(bad("clustering model must not specify `target`")),
        None if !clustering => return Err(bad("model is missing `target`")),
        _ => {}
    }
    match (&model.classes, model.algorithm.task()) {
        (Some(c), Task::Classification) if c.len() == 0 => {
            return Err(bad("model `classes` must not be empty"));
        }
        (Some(_), Task::Classification) | (None, Task::Regression | Task::Clustering) => {}
        (None, Task::Classification) => return Err(bad("classifier model is missing `classes`")),
        (Some(_), _) => return Err(bad("only classifier models specify `classes`")),
    }
    match model.algorithm {
        Algorithm::DecisionTreeClassifier
        | Algorithm::DecisionTreeRegressor
        | Algorithm::RandomForestClassifier
        | Algorithm::RandomForestRegressor
        | Algorithm::ExtraTreesRegressor
        | Algorithm::XgboostRegressor => trees::load(model),
        Algorithm::KnnClassifier
        | Algorithm::KnnRegressor
        | Algorithm::GaussianNb
        | Algorithm::BernoulliNb => neighbors::load(model),
        Algorithm::Kmeans => cluster::load(model),
        // Linear-family flavors never reach here (they are canonical payloads).
        Algorithm::LogisticRegression
        | Algorithm::LinearRegression
        | Algorithm::Ridge
        | Algorithm::Lasso
        | Algorithm::ElasticNet => Err(bad(format!(
            "`{}` is not a native smartcore model",
            model.algorithm
        ))),
    }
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

/// Deserializes an already validated smartcore model.
fn from_value<T: DeserializeOwned>(model: Value) -> Result<T, Error> {
    serde_json::from_value(model).map_err(|e| bad(format!("invalid smartcore model: {e}")))
}

fn failed(e: Failed) -> Error {
    bad(format!("smartcore predict failed: {e}"))
}

/// Runs `f`, turning a panic (smartcore indexing a malformed model) into an [`Error::Runtime`].
fn guarded<T>(f: impl FnOnce() -> Result<T, Error>) -> Result<T, Error> {
    catch_unwind(AssertUnwindSafe(f))
        .map_err(|_| bad("smartcore panicked while predicting: malformed model"))?
}

/// Raw smartcore output for a batch: class indices (classifiers), values (regressors) or cluster
/// ids, plus the per-class probabilities when the model exposes them.
struct Raw {
    values: Vec<f64>,
    probabilities: Option<Vec<Vec<f64>>>,
}

/// A deserialized native model of a family module.
trait NativePredict: Send + Sync {
    fn predict(&self, x: &Matrix) -> Result<Raw, Error>;
}

/// How [`Raw::values`] become `prediction`s.
enum Outputs {
    /// A class index into these classes (with their original JSON type).
    Classes(Vec<Value>),
    /// The value itself (regressors).
    Values,
    /// The cluster id, as an integer.
    Clusters,
}

/// A loaded native model: family modules build it after validating and deserializing.
struct LoadedNative {
    features: Vec<String>,
    outputs: Outputs,
    model: Arc<dyn NativePredict>,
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

impl LoadedNative {
    /// Builds the `{"prediction": …}` objects of `raw`, one per row. With class probabilities, a
    /// binary classifier adds `"probability"` = P(`classes[1]`) and a multiclass one adds
    /// `"probabilities"`, keyed by the string form of each class.
    fn outputs(&self, raw: Raw) -> Result<Vec<PredictInput>, Error> {
        let mut out = Vec::with_capacity(raw.values.len());
        for (i, &v) in raw.values.iter().enumerate() {
            let mut obj = Map::new();
            match &self.outputs {
                Outputs::Classes(classes) => {
                    // ponytail: class indices are small non-negative integers stored as f64.
                    let class = classes
                        .get(v as usize)
                        .ok_or_else(|| bad("model predicted a class outside `classes`"))?;
                    obj.insert("prediction".into(), class.clone());
                    if let Some(p) = raw.probabilities.as_ref().map(|p| &p[i]) {
                        if p.len() != classes.len() {
                            return Err(bad("model probabilities do not match `classes`"));
                        }
                        if let [_, positive] = p.as_slice() {
                            // Binary: P(`classes[1]`), like the binary logistic model.
                            obj.insert("probability".into(), number(*positive)?);
                        } else {
                            let mut by_class = Map::new();
                            for (c, p) in classes.iter().zip(p) {
                                by_class.insert(class_key(c), number(*p)?);
                            }
                            obj.insert("probabilities".into(), Value::Object(by_class));
                        }
                    }
                }
                Outputs::Values => {
                    obj.insert("prediction".into(), number(v)?);
                }
                Outputs::Clusters => {
                    // ponytail: cluster ids are small non-negative integers stored as f64.
                    obj.insert("prediction".into(), Value::from(v as i64));
                }
            }
            out.push(PredictInput::Json(Value::Object(obj)));
        }
        Ok(out)
    }
}

/// Predicts `rows` (row-major, `n_features` columns) with `model`, turning panics into errors.
fn predict_rows(
    model: &dyn NativePredict,
    rows: Vec<f64>,
    n_features: usize,
) -> Result<Raw, Error> {
    let n = rows.len() / n_features;
    let x = DenseMatrix::new(n, n_features, rows, false)
        .map_err(|e| bad(format!("failed to build the feature matrix: {e}")))?;
    guarded(|| model.predict(&x))
}

impl LoadedPredictor for LoadedNative {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        Box::pin(async move {
            let rows = feature_row(&self.features, input)?;
            let raw = predict_rows(self.model.as_ref(), rows, self.features.len())?;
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
            let raw =
                tokio::task::spawn_blocking(move || predict_rows(model.as_ref(), rows, n_features))
                    .await
                    .map_err(|e| bad(format!("blocking task failed: {e}")))??;
            self.outputs(raw)
        })
    }
}

fn extract_binary_classes(classes: ModelClasses) -> Result<[Value; 2], Error> {
    let values = class_values(classes);
    let len = values.len();
    match <[Value; 2]>::try_from(values) {
        Ok([a, b]) if a != b => Ok([a, b]),
        Ok(_) => Err(bad("logistic_regression model requires 2 distinct classes")),
        Err(_) => Err(bad(format!(
            "logistic_regression model requires exactly 2 classes, got {len}"
        ))),
    }
}

impl LoadedSmartcore {
    fn from_payload(flavor: &str, payload: ModelPayload) -> Result<Self, Error> {
        if payload.v != MODEL_SCHEMA_VERSION {
            return Err(bad(format!(
                "unsupported model schema version {}, expected {MODEL_SCHEMA_VERSION}",
                payload.v
            )));
        }
        match (flavor, payload.algorithm) {
            (FLAVOR_LOGISTIC, Algorithm::LogisticRegression)
            | (
                FLAVOR_LINEAR,
                Algorithm::LinearRegression
                | Algorithm::Ridge
                | Algorithm::Lasso
                | Algorithm::ElasticNet,
            ) => {}
            (_, alg) => {
                return Err(bad(format!(
                    "manifest flavor `{flavor}` does not match model algorithm `{alg}`"
                )));
            }
        }
        check_features(&payload.features)?;
        if payload.target.is_empty() {
            return Err(bad("model `target` must not be empty"));
        }
        if payload.coefficients.len() != payload.features.len() {
            return Err(bad(format!(
                "model has {} coefficients for {} features",
                payload.coefficients.len(),
                payload.features.len()
            )));
        }
        if !payload.intercept.is_finite() {
            return Err(bad("model `intercept` must be finite"));
        }
        if payload.coefficients.iter().any(|c| !c.is_finite()) {
            return Err(bad("model `coefficients` must all be finite"));
        }

        let kind = match payload.algorithm {
            Algorithm::LogisticRegression => {
                let classes = extract_binary_classes(
                    payload
                        .classes
                        .ok_or_else(|| bad("logistic_regression model is missing `classes`"))?,
                )?;
                let threshold = payload
                    .threshold
                    .ok_or_else(|| bad("logistic_regression model is missing `threshold`"))?;
                if !threshold.is_finite() {
                    return Err(bad("logistic_regression `threshold` must be finite"));
                }
                LoadedKind::LogisticBinary {
                    intercept: payload.intercept,
                    coefficients: payload.coefficients,
                    classes,
                    threshold,
                }
            }
            // Only linear-regression family algorithms pass the flavor check above.
            alg => {
                if payload.classes.is_some() {
                    return Err(bad(format!("{alg} model must not specify `classes`")));
                }
                if payload.threshold.is_some() {
                    return Err(bad(format!("{alg} model must not specify `threshold`")));
                }
                LoadedKind::Linear {
                    intercept: payload.intercept,
                    coefficients: payload.coefficients,
                }
            }
        };

        Ok(Self {
            features: payload.features,
            kind,
        })
    }

    fn from_multiclass_logistic(payload: MulticlassLogisticPayload) -> Result<Self, Error> {
        if payload.v != MODEL_SCHEMA_VERSION_2 {
            return Err(bad(format!(
                "unsupported model schema version {}, expected {MODEL_SCHEMA_VERSION_2}",
                payload.v
            )));
        }
        if payload.algorithm != Algorithm::LogisticRegression {
            return Err(bad(format!(
                "manifest flavor `{FLAVOR_LOGISTIC}` does not match model algorithm `{}`",
                payload.algorithm
            )));
        }
        check_features(&payload.features)?;
        if payload.target.is_empty() {
            return Err(bad("model `target` must not be empty"));
        }
        let classes = class_values(payload.classes);
        let k = classes.len();
        if k < 3 {
            return Err(bad(format!(
                "multiclass logistic_regression model requires at least 3 classes, got {k}"
            )));
        }
        for (i, c) in classes.iter().enumerate() {
            if classes[..i].contains(c) {
                return Err(bad(
                    "multiclass logistic_regression model has duplicate classes",
                ));
            }
        }
        if payload.intercepts.len() != k {
            return Err(bad(format!(
                "model has {} intercepts for {k} classes",
                payload.intercepts.len()
            )));
        }
        if payload.coefficients_by_class.len() != k {
            return Err(bad(format!(
                "model has {} coefficient rows for {k} classes",
                payload.coefficients_by_class.len()
            )));
        }
        if payload.intercepts.iter().any(|b| !b.is_finite()) {
            return Err(bad("model `intercepts` must all be finite"));
        }
        for (c, row) in payload.coefficients_by_class.iter().enumerate() {
            if row.len() != payload.features.len() {
                return Err(bad(format!(
                    "model class {c} has {} coefficients for {} features",
                    row.len(),
                    payload.features.len()
                )));
            }
            if row.iter().any(|w| !w.is_finite()) {
                return Err(bad("model `coefficients_by_class` must all be finite"));
            }
        }
        let class_keys = classes.iter().map(class_key).collect();
        Ok(Self {
            features: payload.features,
            kind: LoadedKind::LogisticMulticlass {
                intercepts: payload.intercepts,
                coefficients_by_class: payload.coefficients_by_class,
                classes,
                class_keys,
            },
        })
    }

    fn predict_sync(&self, input: PredictInput) -> Result<PredictInput, Error> {
        let row = feature_row(&self.features, input)?;

        match &self.kind {
            LoadedKind::LogisticBinary {
                intercept,
                coefficients,
                classes,
                threshold,
            } => {
                let z = coefficients
                    .iter()
                    .zip(&row)
                    .fold(*intercept, |z, (c, x)| z + c * x);
                let p = 1.0 / (1.0 + (-z).exp());
                let prob = Number::from_f64(p).ok_or_else(|| {
                    Error::Runtime("prediction produced non-finite probability".into())
                })?;
                let pred = if p >= *threshold {
                    classes[1].clone()
                } else {
                    classes[0].clone()
                };
                Ok(PredictInput::Json(json!({
                    "prediction": pred,
                    "probability": prob,
                })))
            }
            LoadedKind::LogisticMulticlass {
                intercepts,
                coefficients_by_class,
                classes,
                class_keys,
            } => {
                let mut logits = Vec::with_capacity(intercepts.len());
                let mut best = 0;
                let mut max_z = f64::NEG_INFINITY;
                for (c, (&b, coefs)) in intercepts.iter().zip(coefficients_by_class).enumerate() {
                    let z = coefs.iter().zip(&row).fold(b, |acc, (w, x)| acc + w * x);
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
                let exps: Vec<f64> = logits.iter().map(|&z| (z - max_z).exp()).collect();
                let sum_exp: f64 = exps.iter().sum();
                if !sum_exp.is_finite() || sum_exp == 0.0 {
                    return Err(Error::Runtime(
                        "prediction produced non-finite probability".into(),
                    ));
                }
                let mut probs = Map::with_capacity(classes.len());
                for (key, e) in class_keys.iter().zip(exps) {
                    let p = e / sum_exp;
                    let num = Number::from_f64(p).ok_or_else(|| {
                        Error::Runtime("prediction produced non-finite probability".into())
                    })?;
                    probs.insert(key.clone(), Value::Number(num));
                }
                Ok(PredictInput::Json(json!({
                    "prediction": classes[best].clone(),
                    "probabilities": Value::Object(probs),
                })))
            }
            LoadedKind::Linear {
                intercept,
                coefficients,
            } => {
                let z = coefficients
                    .iter()
                    .zip(&row)
                    .fold(*intercept, |z, (c, x)| z + c * x);
                let pred = Number::from_f64(z)
                    .ok_or_else(|| Error::Runtime("prediction produced non-finite value".into()))?;
                Ok(PredictInput::Json(json!({
                    "prediction": pred,
                })))
            }
        }
    }
}

impl LoadedPredictor for LoadedSmartcore {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        Box::pin(async move { self.predict_sync(input) })
    }

    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
        Box::pin(async move { inputs.into_iter().map(|i| self.predict_sync(i)).collect() })
    }
}

#[cfg(test)]
mod tests {
    use mallops_core::{ArtifactId, Manifest};

    use crate::smartcore_model::FLAVOR_KMEANS;

    use super::*;

    fn model_artifact(flavor: Option<&str>) -> Artifact {
        let mut manifest = Manifest::new(ArtifactKind::Model, "json");
        if let Some(f) = flavor {
            manifest = manifest.with_flavor(f);
        }
        Artifact::new(ArtifactId::from_bytes([0; 32]), manifest)
    }

    fn write_model(json_value: &Value) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(MODEL_FILE),
            serde_json::to_vec(json_value).unwrap(),
        )
        .unwrap();
        dir
    }

    #[test]
    fn smartcore_predictor_guarded_turns_panics_into_errors() {
        assert_eq!(guarded(|| Ok(7)).unwrap(), 7);
        let r: Result<(), Error> = guarded(|| panic!("index out of bounds"));
        assert!(matches!(r, Err(Error::Runtime(_))), "{r:?}");
    }

    #[tokio::test]
    async fn smartcore_predictor_native_dispatch() {
        let predictor = SmartcorePredictor::new();
        let art = model_artifact(Some(FLAVOR_KMEANS));
        let valid = json!({
            "v": 2,
            "algorithm": "kmeans",
            "features": ["x1"],
            "framework_version": "0.7",
            "model": {
                "k": 2, "_y": [0, 1], "size": [1, 1], "_distortion": 0.0,
                "centroids": [[0.0], [10.0]],
                "_phantom_tx": null, "_phantom_ty": null, "_phantom_x": null, "_phantom_y": null,
            },
        });
        // A valid wrapper reaches its family and loads.
        let dir = write_model(&valid);
        let r = predictor.load(&art, dir.path()).await.map(drop);
        assert!(r.is_ok(), "{r:?}");
        // A wrapper the dispatch rejects: Error::Runtime.
        let invalid: [(&str, Value); 6] = [
            ("v", json!(1)),
            ("framework_version", json!("0.6")),
            ("algorithm", json!("knn_regressor")),
            ("features", json!([])),
            ("target", json!("y")),
            ("classes", json!([0, 1])),
        ];
        for (key, value) in invalid {
            let mut model = valid.clone();
            model[key] = value;
            let dir = write_model(&model);
            let r = predictor.load(&art, dir.path()).await.map(drop);
            assert!(matches!(r, Err(Error::Runtime(_))), "{key}: {r:?}");
        }
    }

    fn valid_logistic_json() -> Value {
        json!({
            "v": 1,
            "algorithm": "logistic_regression",
            "features": ["x1", "flag"],
            "target": "y",
            "intercept": -0.5,
            "coefficients": [1.0, 0.5],
            "classes": [0, 1],
            "threshold": 0.5
        })
    }

    fn valid_linear_json() -> Value {
        json!({
            "v": 1,
            "algorithm": "linear_regression",
            "features": ["x1", "flag"],
            "target": "y",
            "intercept": 1.0,
            "coefficients": [2.0, -3.0]
        })
    }

    /// Mutates a valid payload (`true` = logistic, else linear); the load must fail with Runtime.
    type Mutate = fn(&mut Value);

    #[tokio::test]
    async fn smartcore_predictor_load_validates_manifest_and_payload() {
        let predictor = SmartcorePredictor::new();
        assert!(!predictor.executes_code());
        assert_eq!(predictor.flavors(), ALL_FLAVORS);
        let log_art = model_artifact(Some(FLAVOR_LOGISTIC));
        let lin_art = model_artifact(Some(FLAVOR_LINEAR));
        let dir = write_model(&valid_logistic_json());

        // Manifest problems: Error::Config.
        let manifest_cases = [
            Manifest::new(ArtifactKind::Features, "json").with_flavor(FLAVOR_LOGISTIC),
            Manifest::new(ArtifactKind::Model, "parquet").with_flavor(FLAVOR_LOGISTIC),
            Manifest::new(ArtifactKind::Model, "json"),
            Manifest::new(ArtifactKind::Model, "json").with_flavor("sklearn-pickle"),
        ];
        for manifest in manifest_cases {
            let art = Artifact::new(ArtifactId::from_bytes([0; 32]), manifest.clone());
            let r = predictor.load(&art, dir.path()).await.map(drop);
            assert!(matches!(r, Err(Error::Config(_))), "{manifest:?}: {r:?}");
        }

        // Missing model.json
        let empty_dir = tempfile::tempdir().unwrap();
        let r = predictor.load(&log_art, empty_dir.path()).await.map(drop);
        assert!(matches!(r, Err(Error::Runtime(_))), "{r:?}");

        // Payload problems: (logistic?, mutation).
        let payload_cases: [(bool, Mutate); 17] = [
            (true, |m| m["extra_field"] = json!(123)),
            (true, |m| m["v"] = json!(2)),
            (false, |m| {
                m["features"] = json!([]);
                m["coefficients"] = json!([]);
            }),
            (false, |m| m["features"] = json!(["x1", "x1"])),
            (false, |m| m["features"] = json!(["a", "b", "a"])),
            (false, |m| m["target"] = json!("")),
            (false, |m| m["coefficients"] = json!([2.0])),
            (true, |m| _ = m.as_object_mut().unwrap().remove("classes")),
            (true, |m| m["classes"] = json!([])),
            (true, |m| m["classes"] = json!([0])),
            (true, |m| m["classes"] = json!([0, 1, 2])),
            (true, |m| m["classes"] = json!([1, 1])),
            (true, |m| m["classes"] = json!(["a", "a"])),
            (true, |m| _ = m.as_object_mut().unwrap().remove("threshold")),
            (false, |m| m["classes"] = json!([0, 1])),
            (false, |m| m["threshold"] = json!(0.5)),
            (true, |m| m["algorithm"] = json!("linear_regression")),
        ];
        for (i, (logistic, mutate)) in payload_cases.into_iter().enumerate() {
            let mut model = if logistic {
                valid_logistic_json()
            } else {
                valid_linear_json()
            };
            mutate(&mut model);
            let dir = write_model(&model);
            let art = if logistic { &log_art } else { &lin_art };
            let r = predictor.load(art, dir.path()).await.map(drop);
            assert!(matches!(r, Err(Error::Runtime(_))), "case {i}: {r:?}");
        }

        // Flavor / algorithm mismatch (linear model under the logistic flavor).
        let dir_lin = write_model(&valid_linear_json());
        let r = predictor.load(&log_art, dir_lin.path()).await.map(drop);
        assert!(matches!(r, Err(Error::Runtime(_))), "{r:?}");

        // Non-finite intercept, coefficient, and threshold (via from_payload).
        let base = ModelPayload {
            v: MODEL_SCHEMA_VERSION,
            algorithm: Algorithm::LogisticRegression,
            features: vec!["x".into()],
            target: "y".into(),
            intercept: 0.0,
            coefficients: vec![1.0],
            classes: Some(ModelClasses::Int64(vec![0, 1])),
            threshold: Some(0.5),
        };
        let non_finite: [fn(&mut ModelPayload); 3] = [
            |p| p.intercept = f64::NAN,
            |p| p.coefficients = vec![f64::INFINITY],
            |p| p.threshold = Some(f64::NEG_INFINITY),
        ];
        for mutate in non_finite {
            let mut p = base.clone();
            mutate(&mut p);
            let r = LoadedSmartcore::from_payload(FLAVOR_LOGISTIC, p);
            assert!(matches!(r, Err(Error::Runtime(_))));
        }
    }

    #[tokio::test]
    async fn smartcore_predictor_predict_logistic_and_linear_hand_calculated() {
        let predictor = SmartcorePredictor::new();

        // Logistic: intercept = -0.5, coefs = [1.0, 0.5], threshold = 0.5
        // Input {x1: 0.0, flag: true} -> z = -0.5 + 0 + 0.5 = 0.0 -> p = 0.5 >= 0.5 -> classes[1]
        // Input {x1: -1.0, flag: false} -> z = -1.5 -> p = 1/(1+exp(1.5)) < 0.5 -> classes[0]
        for (classes, c0, c1) in [
            (json!([0, 1]), json!(0), json!(1)),
            (json!([false, true]), json!(false), json!(true)),
            (json!(["no", "yes"]), json!("no"), json!("yes")),
        ] {
            let mut model = valid_logistic_json();
            model["classes"] = classes;
            let dir = write_model(&model);
            let loaded = predictor
                .load(&model_artifact(Some(FLAVOR_LOGISTIC)), dir.path())
                .await
                .unwrap();

            let p_pos = 1.0 / (1.0 + (-0.0_f64).exp());
            let p_neg = 1.0 / (1.0 + 1.5_f64.exp());

            let in_pos = PredictInput::Json(json!({ "x1": 0.0, "flag": true }));
            let in_neg = PredictInput::Json(json!({ "x1": -1.0, "flag": false }));
            let exp_pos = PredictInput::Json(json!({ "prediction": c1, "probability": p_pos }));
            let exp_neg = PredictInput::Json(json!({ "prediction": c0, "probability": p_neg }));

            assert_eq!(loaded.predict(in_pos.clone()).await.unwrap(), exp_pos);
            assert_eq!(loaded.predict(in_neg.clone()).await.unwrap(), exp_neg);
            assert_eq!(
                loaded.predict_batch(vec![in_neg, in_pos]).await.unwrap(),
                vec![exp_neg, exp_pos]
            );
            assert_eq!(loaded.predict_batch(Vec::new()).await.unwrap(), Vec::new());
        }

        // Linear: y = 1.0 + 2.0 * x1 - 3.0 * flag
        let dir = write_model(&valid_linear_json());
        let loaded = predictor
            .load(&model_artifact(Some(FLAVOR_LINEAR)), dir.path())
            .await
            .unwrap();
        let out = loaded
            .predict(PredictInput::Json(json!({ "x1": 2.5, "flag": true })))
            .await
            .unwrap();
        assert_eq!(out, PredictInput::Json(json!({ "prediction": 3.0 })));

        // Malformed inputs -> Error::Runtime
        let bad_inputs = [
            PredictInput::Bytes {
                content_type: "application/octet-stream".into(),
                data: vec![1, 2, 3],
            },
            PredictInput::Json(json!([1.0, 2.0])),
            PredictInput::Json(json!(null)),
            PredictInput::Json(json!({ "x1": 1.0 })), // missing flag
            PredictInput::Json(json!({ "x1": 1.0, "flag": true, "extra": 0 })), // extra key
            PredictInput::Json(json!({ "x1": "not-a-number", "flag": true })), // string value
            PredictInput::Json(json!({ "x1": null, "flag": true })), // null value
            PredictInput::Json(json!({ "x1": 1e308, "flag": false })), // overflow -> non-finite
        ];
        for bad in bad_inputs {
            let err = loaded.predict(bad.clone()).await;
            assert!(
                matches!(err, Err(Error::Runtime(_))),
                "expected Error::Runtime for {bad:?}, got {err:?}"
            );
        }
    }

    fn valid_multiclass_logistic_json() -> Value {
        json!({
            "v": 2,
            "algorithm": "logistic_regression",
            "features": ["x1", "x2"],
            "target": "y",
            "intercepts": [0.0, 1.0, -1.0],
            "coefficients_by_class": [
                [1.0, 0.0],
                [0.0, 1.0],
                [-1.0, -1.0]
            ],
            "classes": ["a", "b", "c"]
        })
    }

    #[tokio::test]
    async fn smartcore_predictor_linear_family_and_multiclass_logistic() {
        let predictor = SmartcorePredictor::new();

        // Ridge, lasso, elastic_net all load under FLAVOR_LINEAR.
        for alg in ["ridge", "lasso", "elastic_net"] {
            let mut model = valid_linear_json();
            model["algorithm"] = json!(alg);
            let dir = write_model(&model);
            let loaded = predictor
                .load(&model_artifact(Some(FLAVOR_LINEAR)), dir.path())
                .await
                .unwrap();
            let out = loaded
                .predict(PredictInput::Json(json!({ "x1": 2.5, "flag": true })))
                .await
                .unwrap();
            assert_eq!(out, PredictInput::Json(json!({ "prediction": 3.0 })));
        }

        // Multiclass logistic: hand-calculated softmax for string and int64 classes.
        for (classes, expected_pred, keys) in [
            (json!(["a", "b", "c"]), json!("b"), ["a", "b", "c"]),
            (json!([10, 20, 30]), json!(20), ["10", "20", "30"]),
        ] {
            let mut model = valid_multiclass_logistic_json();
            model["classes"] = classes;
            let dir = write_model(&model);
            let loaded = predictor
                .load(&model_artifact(Some(FLAVOR_LOGISTIC)), dir.path())
                .await
                .unwrap();

            // Input {x1: 0.0, x2: 2.0}:
            // z = [0.0, 3.0, -3.0]; max_z = 3.0
            let logits = [0.0_f64, 3.0, -3.0];
            let max_z = 3.0_f64;
            let exps: Vec<f64> = logits.iter().map(|z| (z - max_z).exp()).collect();
            let sum: f64 = exps.iter().sum();
            let out = loaded
                .predict(PredictInput::Json(json!({ "x1": 0.0, "x2": 2.0 })))
                .await
                .unwrap();
            assert_eq!(
                out,
                PredictInput::Json(json!({
                    "prediction": expected_pred,
                    "probabilities": {
                        keys[0]: exps[0] / sum,
                        keys[1]: exps[1] / sum,
                        keys[2]: exps[2] / sum,
                    }
                }))
            );
        }

        // Validation errors on multiclass logistic payload.
        let log_art = model_artifact(Some(FLAVOR_LOGISTIC));
        let mc_cases: [Mutate; 10] = [
            |m| m["v"] = json!(3),
            |m| m["algorithm"] = json!("ridge"),
            |m| m["features"] = json!([]),
            |m| m["target"] = json!(""),
            |m| m["classes"] = json!(["a", "b"]),
            |m| m["classes"] = json!(["a", "a", "b"]),
            |m| m["intercepts"] = json!([0.0, 1.0]),
            |m| m["coefficients_by_class"] = json!([[1.0, 0.0], [0.0, 1.0]]),
            |m| m["coefficients_by_class"] = json!([[1.0], [0.0, 1.0], [-1.0, -1.0]]),
            |m| m["extra"] = json!(1),
        ];
        for (i, mutate) in mc_cases.into_iter().enumerate() {
            let mut m = valid_multiclass_logistic_json();
            mutate(&mut m);
            let dir = write_model(&m);
            let r = predictor.load(&log_art, dir.path()).await.map(drop);
            assert!(matches!(r, Err(Error::Runtime(_))), "mc case {i}: {r:?}");
        }

        // Non-finite intercept / coefficient in multiclass logistic.
        let base = MulticlassLogisticPayload {
            v: MODEL_SCHEMA_VERSION_2,
            algorithm: Algorithm::LogisticRegression,
            features: vec!["x".into()],
            target: "y".into(),
            intercepts: vec![0.0, 0.0, 0.0],
            coefficients_by_class: vec![vec![1.0], vec![2.0], vec![3.0]],
            classes: ModelClasses::Int64(vec![0, 1, 2]),
        };
        let mut bad_b = base.clone();
        bad_b.intercepts[1] = f64::NAN;
        assert!(matches!(
            LoadedSmartcore::from_multiclass_logistic(bad_b),
            Err(Error::Runtime(_))
        ));
        let mut bad_c = base;
        bad_c.coefficients_by_class[2][0] = f64::INFINITY;
        assert!(matches!(
            LoadedSmartcore::from_multiclass_logistic(bad_c),
            Err(Error::Runtime(_))
        ));
    }

    #[cfg(feature = "train-smartcore")]
    mod conformance_tests {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
        use mallops_core::{Artifact, ArtifactId, DraftPayload, MemoryStore};
        use serde_json::{Map, Value, json};

        use crate::predictor::{PredictInput, Predictor, SmartcorePredictor, conformance};
        use crate::train::smartcore::MODEL;
        use crate::train::smartcore::tests::{
            read_model_json, run_block, separable_logistic_batch_int64,
            separable_multiclass_batch_string, store_features,
        };

        #[tokio::test]
        async fn smartcore_predictor_conformance_logistic() {
            let store = Arc::new(MemoryStore::new());
            let batch = separable_logistic_batch_int64();
            let inputs = store_features(&store, &batch, Some("y")).await;
            let (_workdir, drafts) = run_block(
                &store,
                &inputs,
                json!({ "algorithm": "logistic_regression" }),
            )
            .await
            .unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let DraftPayload::File(model_path) = &draft.payload else {
                panic!("expected DraftPayload::File");
            };
            let payload_dir = model_path.parent().unwrap();
            let artifact = Artifact::new(ArtifactId::from_bytes([1; 32]), draft.manifest.clone());

            let model = read_model_json(draft);
            let intercept = model["intercept"].as_f64().unwrap();
            let c0 = model["coefficients"][0].as_f64().unwrap();
            let c1 = model["coefficients"][1].as_f64().unwrap();

            let prob = |x1: f64, x2: f64| 1.0 / (1.0 + (-(intercept + c0 * x1 + c1 * x2)).exp());
            let p_low = prob(-4.0, 0.0);
            let p_high = prob(4.0, 1.0);
            assert!(p_low < 0.5, "expected class 0 for x1=-4.0, got p={p_low}");
            assert!(p_high >= 0.5, "expected class 1 for x1=4.0, got p={p_high}");

            let cases = [
                (
                    PredictInput::Json(json!({ "x1": -4.0, "x2": 0 })),
                    PredictInput::Json(json!({ "prediction": 0, "probability": p_low })),
                ),
                (
                    PredictInput::Json(json!({ "x1": 4.0, "x2": 1 })),
                    PredictInput::Json(json!({ "prediction": 1, "probability": p_high })),
                ),
            ];
            let malformed = PredictInput::Json(json!({ "x1": 1.0 }));

            let predictor = SmartcorePredictor::new();
            assert!(!predictor.executes_code());
            conformance::check(&predictor, &artifact, payload_dir, &cases, malformed)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn smartcore_predictor_conformance_linear() {
            let store = Arc::new(MemoryStore::new());
            // Exact linear relation: y = 2*x1 - 3*x2 + 1
            let x1 = vec![1.0, 2.0, 3.0, 4.0, 5.0, 2.0];
            let x2 = vec![0.0, 1.0, 0.0, 2.0, 1.0, 3.0];
            let y: Vec<i64> = x1
                .iter()
                .zip(&x2)
                .map(|(&a, &b)| (2.0 * a - 3.0 * b + 1.0) as i64)
                .collect();
            let batch = RecordBatch::try_from_iter([
                ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
                ("x2", Arc::new(Float64Array::from(x2)) as _),
                ("y", Arc::new(Int64Array::from(y)) as _),
            ])
            .unwrap();
            let inputs = store_features(&store, &batch, Some("y")).await;
            let (_workdir, drafts) =
                run_block(&store, &inputs, json!({ "algorithm": "linear_regression" }))
                    .await
                    .unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let DraftPayload::File(model_path) = &draft.payload else {
                panic!("expected DraftPayload::File");
            };
            let payload_dir = model_path.parent().unwrap();
            let artifact = Artifact::new(ArtifactId::from_bytes([2; 32]), draft.manifest.clone());

            let model = read_model_json(draft);
            let intercept = model["intercept"].as_f64().unwrap();
            let c0 = model["coefficients"][0].as_f64().unwrap();
            let c1 = model["coefficients"][1].as_f64().unwrap();

            let y_a = intercept + c0 * 3.0 + c1 * 1.0; // true: 2*3 - 3*1 + 1 = 4.0
            let y_b = intercept + c0 * 0.0 + c1 * 2.0; // true: 2*0 - 3*2 + 1 = -5.0
            assert!((y_a - 4.0).abs() < 1e-6, "y_a={y_a}");
            assert!((y_b - (-5.0)).abs() < 1e-6, "y_b={y_b}");

            let cases = [
                (
                    PredictInput::Json(json!({ "x1": 3.0, "x2": 1.0 })),
                    PredictInput::Json(json!({ "prediction": y_a })),
                ),
                (
                    PredictInput::Json(json!({ "x1": 0.0, "x2": 2.0 })),
                    PredictInput::Json(json!({ "prediction": y_b })),
                ),
            ];
            let malformed = PredictInput::Json(json!({ "x1": "bad", "x2": 1.0 }));

            let predictor = SmartcorePredictor::new();
            assert!(!predictor.executes_code());
            conformance::check(&predictor, &artifact, payload_dir, &cases, malformed)
                .await
                .unwrap();
        }

        async fn check_linear_family_conformance(algorithm: &str, id_byte: u8) {
            let store = Arc::new(MemoryStore::new());
            // Exact linear relation: y = 2*x1 - 3*x2 + 1
            let x1 = vec![1.0, 2.0, 3.0, 4.0, 5.0, 2.0, 6.0, 3.5];
            let x2 = vec![0.0, 1.0, 0.0, 2.0, 1.0, 3.0, 2.5, 1.5];
            let y: Vec<f64> = x1
                .iter()
                .zip(&x2)
                .map(|(&a, &b)| 2.0 * a - 3.0 * b + 1.0)
                .collect();
            let batch = RecordBatch::try_from_iter([
                ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
                ("x2", Arc::new(Float64Array::from(x2)) as _),
                ("y", Arc::new(Float64Array::from(y)) as _),
            ])
            .unwrap();
            let inputs = store_features(&store, &batch, Some("y")).await;
            let (_workdir, drafts) = run_block(&store, &inputs, json!({ "algorithm": algorithm }))
                .await
                .unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let DraftPayload::File(model_path) = &draft.payload else {
                panic!("expected DraftPayload::File");
            };
            let payload_dir = model_path.parent().unwrap();
            let artifact = Artifact::new(
                ArtifactId::from_bytes([id_byte; 32]),
                draft.manifest.clone(),
            );

            let model = read_model_json(draft);
            let intercept = model["intercept"].as_f64().unwrap();
            let c0 = model["coefficients"][0].as_f64().unwrap();
            let c1 = model["coefficients"][1].as_f64().unwrap();

            let y_a = intercept + c0 * 3.0 + c1 * 1.0;
            let y_b = intercept + c0 * 0.0 + c1 * 2.0;

            let cases = [
                (
                    PredictInput::Json(json!({ "x1": 3.0, "x2": 1.0 })),
                    PredictInput::Json(json!({ "prediction": y_a })),
                ),
                (
                    PredictInput::Json(json!({ "x1": 0.0, "x2": 2.0 })),
                    PredictInput::Json(json!({ "prediction": y_b })),
                ),
            ];
            let malformed = PredictInput::Json(json!({ "x1": "bad", "x2": 1.0 }));

            let predictor = SmartcorePredictor::new();
            assert!(!predictor.executes_code());
            conformance::check(&predictor, &artifact, payload_dir, &cases, malformed)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn smartcore_predictor_conformance_ridge() {
            check_linear_family_conformance("ridge", 3).await;
        }

        #[tokio::test]
        async fn smartcore_predictor_conformance_lasso() {
            check_linear_family_conformance("lasso", 4).await;
        }

        #[tokio::test]
        async fn smartcore_predictor_conformance_elastic_net() {
            check_linear_family_conformance("elastic_net", 5).await;
        }

        #[tokio::test]
        async fn smartcore_predictor_conformance_logistic_multiclass() {
            let store = Arc::new(MemoryStore::new());
            let batch = separable_multiclass_batch_string();
            let inputs = store_features(&store, &batch, Some("y")).await;
            let (_workdir, drafts) = run_block(
                &store,
                &inputs,
                json!({ "algorithm": "logistic_regression" }),
            )
            .await
            .unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let DraftPayload::File(model_path) = &draft.payload else {
                panic!("expected DraftPayload::File");
            };
            let payload_dir = model_path.parent().unwrap();
            let artifact = Artifact::new(ArtifactId::from_bytes([6; 32]), draft.manifest.clone());

            let model = read_model_json(draft);
            let intercepts: Vec<f64> = model["intercepts"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_f64().unwrap())
                .collect();
            let coefs: Vec<Vec<f64>> = model["coefficients_by_class"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| {
                    row.as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_f64().unwrap())
                        .collect()
                })
                .collect();
            let classes: Vec<&str> = model["classes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();

            let expected_for = |x1: f64, x2: f64| -> PredictInput {
                let logits: Vec<f64> = intercepts
                    .iter()
                    .zip(&coefs)
                    .map(|(&b, w)| b + w[0] * x1 + w[1] * x2)
                    .collect();
                let mut best = 0;
                let mut max_z = f64::NEG_INFINITY;
                for (i, &z) in logits.iter().enumerate() {
                    if z > max_z {
                        max_z = z;
                        best = i;
                    }
                }
                let exps: Vec<f64> = logits.iter().map(|&z| (z - max_z).exp()).collect();
                let sum: f64 = exps.iter().sum();
                let mut probs = Map::new();
                for (&cls, e) in classes.iter().zip(exps) {
                    probs.insert(cls.to_owned(), json!(e / sum));
                }
                PredictInput::Json(json!({
                    "prediction": classes[best],
                    "probabilities": Value::Object(probs),
                }))
            };

            let cases = [
                (
                    PredictInput::Json(json!({ "x1": -5.0, "x2": -5.0 })),
                    expected_for(-5.0, -5.0),
                ),
                (
                    PredictInput::Json(json!({ "x1": 0.0, "x2": 5.0 })),
                    expected_for(0.0, 5.0),
                ),
                (
                    PredictInput::Json(json!({ "x1": 5.0, "x2": -5.0 })),
                    expected_for(5.0, -5.0),
                ),
            ];
            let malformed = PredictInput::Json(json!({ "x1": 1.0 }));

            let predictor = SmartcorePredictor::new();
            assert!(!predictor.executes_code());
            conformance::check(&predictor, &artifact, payload_dir, &cases, malformed)
                .await
                .unwrap();
        }
    }
}
