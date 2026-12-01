//! `std/train.smartcore`: native Rust classic ML training block powered by `smartcore` 0.7
//! (pure Rust, no BLAS) on Parquet `features` artifacts, emitting a deterministic JSON model
//! payload.
//!
//! The linear family (logistic, linear, ridge, lasso, elastic net) lives in this file and writes
//! the canonical [`ModelPayload`]. Every other algorithm lives in a family module that writes
//! smartcore's `serde` serialization inside [`NativeModel`]; each family module exposes:
//! - `Hyperparameters`: its typed `with.hyperparameters` (`Debug + Clone + PartialEq + Serialize`;
//!   serialized as the `hyperparameters` metadata of the model);
//! - `parse_hyperparameters(algorithm, Option<Value>) -> Result<Hyperparameters, Error>`
//!   (`None` = defaults; every error an [`Error::Config`]);
//! - `fit(algorithm, &Hyperparameters, &Matrix, &Target, seed) -> Result<Box<dyn FittedModel>, Error>`.
//!
//! `with.search` (grid search + k-fold CV) lives in `search`.

mod cluster;
mod neighbors;
mod search;
mod trees;

use std::collections::BTreeSet;
use std::path::PathBuf;

use ::smartcore::error::{Failed, FailedError};
use ::smartcore::linalg::basic::arrays::Array;
use ::smartcore::linalg::basic::matrix::DenseMatrix;
use ::smartcore::linear::linear_regression::{
    LinearRegression, LinearRegressionParameters, LinearRegressionSolverName,
};
use ::smartcore::linear::logistic_regression::{LogisticRegression, LogisticRegressionParameters};
use arrow_array::{Array as ArrowArray, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow_schema::DataType;
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CancelToken, Context, DraftPayload,
    Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, ResolvedPorts, Stage,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::has_secret_ref;
use crate::ingest::{Column, ColumnType, DATA_FILE, blocking, parse_config, read_parquet_batch};
use crate::smartcore_model::{
    ALL_FLAVORS, Algorithm, FRAMEWORK_VERSION, MODEL_FILE, MODEL_SCHEMA_VERSION,
    MODEL_SCHEMA_VERSION_2, ModelClasses, ModelPayload, NativeModel, Task, native::Matrix,
    not_implemented,
};
use search::SearchConfig;

/// Required input port: training features Parquet.
pub(crate) const TRAIN: &str = "train";
/// Output port: trained JSON model.
pub(crate) const MODEL: &str = "model";

const FRAMEWORK: &str = "smartcore";
const DEFAULT_ALPHA: f64 = 1.0;
const DEFAULT_THRESHOLD: f64 = 0.5;
/// Seed of the randomized algorithms and of `with.search` when `with.seed` is unset.
const DEFAULT_SEED: u64 = 0;
/// io_schema output column of clustering models (the predicted cluster id).
const CLUSTER_COLUMN: &str = "cluster";

/// Solver for linear regression.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LinearSolver {
    #[default]
    Svd,
    Qr,
}

fn default_alpha() -> f64 {
    DEFAULT_ALPHA
}

/// Hyperparameters for logistic regression.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LogisticHyperparameters {
    #[serde(default = "default_alpha")]
    pub(crate) alpha: f64,
}

impl Default for LogisticHyperparameters {
    fn default() -> Self {
        Self {
            alpha: DEFAULT_ALPHA,
        }
    }
}

/// Hyperparameters for linear regression.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LinearHyperparameters {
    #[serde(default)]
    pub(crate) solver: LinearSolver,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    algorithm: Algorithm,
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    seed: Option<u64>,
    #[serde(default)]
    hyperparameters: Option<Value>,
    #[serde(default)]
    search: Option<Value>,
}

/// Validated algorithm and its typed hyperparameters.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AlgorithmConfig {
    Logistic(LogisticHyperparameters),
    Linear(LinearHyperparameters),
    Trees(Algorithm, trees::Hyperparameters),
    Neighbors(Algorithm, neighbors::Hyperparameters),
    Cluster(Algorithm, cluster::Hyperparameters),
}

impl AlgorithmConfig {
    fn algorithm(&self) -> Algorithm {
        match self {
            Self::Logistic(_) => Algorithm::LogisticRegression,
            Self::Linear(_) => Algorithm::LinearRegression,
            Self::Trees(a, _) | Self::Neighbors(a, _) | Self::Cluster(a, _) => *a,
        }
    }

    fn hyperparameters_json(&self) -> Result<Value, Error> {
        match self {
            Self::Logistic(hp) => serde_json::to_value(hp),
            Self::Linear(hp) => serde_json::to_value(hp),
            Self::Trees(_, hp) => serde_json::to_value(hp),
            Self::Neighbors(_, hp) => serde_json::to_value(hp),
            Self::Cluster(_, hp) => serde_json::to_value(hp),
        }
        .map_err(|e| Error::Runtime(format!("failed to serialize hyperparameters: {e}")))
    }
}

/// Parses `with.hyperparameters` of `algorithm` (`None` = defaults); every error is an
/// [`Error::Config`]. Also used by `with.search` for each grid combination.
fn parse_algorithm(
    algorithm: Algorithm,
    hyperparameters: Option<Value>,
) -> Result<AlgorithmConfig, Error> {
    Ok(match algorithm {
        Algorithm::LogisticRegression => {
            let mut hp: LogisticHyperparameters = match hyperparameters {
                None => LogisticHyperparameters::default(),
                Some(v) => parse_config(&v)?,
            };
            if !hp.alpha.is_finite() || hp.alpha < 0.0 {
                return Err(Error::Config(format!(
                    "hyperparameters.alpha must be a finite number >= 0, got {}",
                    hp.alpha
                )));
            }
            if hp.alpha == 0.0 {
                hp.alpha = 0.0;
            }
            AlgorithmConfig::Logistic(hp)
        }
        Algorithm::LinearRegression => {
            let hp: LinearHyperparameters = match hyperparameters {
                None => LinearHyperparameters::default(),
                Some(v) => parse_config(&v)?,
            };
            AlgorithmConfig::Linear(hp)
        }
        Algorithm::Ridge | Algorithm::Lasso | Algorithm::ElasticNet => {
            return Err(not_implemented(algorithm));
        }
        Algorithm::DecisionTreeClassifier
        | Algorithm::DecisionTreeRegressor
        | Algorithm::RandomForestClassifier
        | Algorithm::RandomForestRegressor
        | Algorithm::ExtraTreesRegressor
        | Algorithm::XgboostRegressor => AlgorithmConfig::Trees(
            algorithm,
            trees::parse_hyperparameters(algorithm, hyperparameters)?,
        ),
        Algorithm::KnnClassifier
        | Algorithm::KnnRegressor
        | Algorithm::GaussianNb
        | Algorithm::BernoulliNb => AlgorithmConfig::Neighbors(
            algorithm,
            neighbors::parse_hyperparameters(algorithm, hyperparameters)?,
        ),
        Algorithm::Kmeans => AlgorithmConfig::Cluster(
            algorithm,
            cluster::parse_hyperparameters(algorithm, hyperparameters)?,
        ),
    })
}

/// Validated `with:` configuration of `std/train.smartcore`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TrainSmartcoreConfig {
    pub(crate) algorithm: AlgorithmConfig,
    pub(crate) target: Option<String>,
    pub(crate) seed: Option<u64>,
    /// Raw `with.hyperparameters`: the base every `with.search` combination overrides.
    pub(crate) hyperparameters: Option<Value>,
    pub(crate) search: Option<SearchConfig>,
}

impl TrainSmartcoreConfig {
    /// Deserializes and validates `with:`; every error is an [`Error::Config`].
    pub(crate) fn parse(config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in `std/train.smartcore` config".into(),
            ));
        }
        let raw: RawConfig = parse_config(config)?;
        if raw.target.as_deref().is_some_and(str::is_empty) {
            return Err(Error::Config("target must not be empty".into()));
        }
        if raw.algorithm.task() == Task::Clustering && raw.target.is_some() {
            return Err(Error::Config(format!(
                "`target` is not allowed for `{}`: clustering has no target",
                raw.algorithm
            )));
        }
        let search = raw
            .search
            .as_ref()
            .map(|s| SearchConfig::parse(s, raw.algorithm))
            .transpose()?;
        let algorithm = parse_algorithm(raw.algorithm, raw.hyperparameters.clone())?;
        Ok(Self {
            algorithm,
            target: raw.target,
            seed: raw.seed,
            hyperparameters: raw.hyperparameters,
            search,
        })
    }

    /// The seed of randomized fits and of `with.search`: `with.seed`, else [`DEFAULT_SEED`].
    fn seed_or_default(&self) -> u64 {
        self.seed.unwrap_or(DEFAULT_SEED)
    }
}

/// Encoded target handed to a family `fit` (and to `with.search`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Target {
    /// Classifiers: one class index per row into the model's sorted `classes`.
    Classes(Vec<u32>),
    /// Regressors: one finite value per row.
    Values(Vec<f64>),
    /// Clustering: no target.
    None,
}

/// A fitted native model, as returned by a family `fit`.
pub(crate) trait FittedModel {
    /// Predicts one value per row of `x`: the class index for classifiers, the value for
    /// regressors, the cluster id for clustering. Used by `with.search` scoring.
    #[allow(dead_code)] // called once `with.search` runs (#54)
    fn predict(&self, x: &Matrix) -> Result<Vec<f64>, Error>;
    /// smartcore's `serde` serialization of the model, stored as [`NativeModel::model`].
    fn to_json(&self) -> Result<Value, Error>;
}

/// Fits a native (non-linear-family) `algorithm` config on `x` / `y`.
fn fit_native(
    algorithm: &AlgorithmConfig,
    x: &Matrix,
    y: &Target,
    seed: u64,
) -> Result<Box<dyn FittedModel>, Error> {
    match algorithm {
        AlgorithmConfig::Trees(a, hp) => trees::fit(*a, hp, x, y, seed),
        AlgorithmConfig::Neighbors(a, hp) => neighbors::fit(*a, hp, x, y, seed),
        AlgorithmConfig::Cluster(a, hp) => cluster::fit(*a, hp, x, y, seed),
        // The linear family writes `ModelPayload` in `fit_linear`.
        AlgorithmConfig::Logistic(_) | AlgorithmConfig::Linear(_) => {
            Err(not_implemented(algorithm.algorithm()))
        }
    }
}

/// The `std/train.smartcore` block.
pub(crate) struct TrainSmartcore(BlockSpec);

impl TrainSmartcore {
    /// Creates the `std/train.smartcore` block.
    ///
    /// Note: bump `BlockSpec.version` when upgrading smartcore or changing the model format.
    pub(crate) fn new() -> Self {
        let output = ALL_FLAVORS.iter().fold(
            Port::new(MODEL, ArtifactKind::Model).with_format("json"),
            |port, flavor| port.with_flavor(*flavor),
        );
        Self(
            BlockSpec::new("std/train.smartcore", "0.2.0", Stage::Train)
                .with_input(Port::new(TRAIN, ArtifactKind::Features).with_format("parquet"))
                .with_output(output),
        )
    }
}

impl Block for TrainSmartcore {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        TrainSmartcoreConfig::parse(config).map(|_| ())
    }

    fn resolve_ports(&self, config: &Value) -> Result<ResolvedPorts, Error> {
        let cfg = TrainSmartcoreConfig::parse(config)?;
        let output = Port::new(MODEL, ArtifactKind::Model)
            .with_format("json")
            .with_flavor(cfg.algorithm.algorithm().flavor());
        Ok(ResolvedPorts::new(self.0.inputs.clone(), vec![output]))
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let cfg = TrainSmartcoreConfig::parse(ctx.config())?;
            let train = inputs.get(TRAIN)?;
            let train_manifest = train.manifest().clone();
            let in_dir = ctx.workdir().join("in");
            ctx.store().fetch(&train.id(), &in_dir).await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let in_file = in_dir.join(DATA_FILE);
            let workdir = ctx.workdir().to_path_buf();
            let cancel = ctx.cancel().clone();
            let drafts =
                blocking(move || execute_blocking(cfg, &train_manifest, in_file, workdir, cancel))
                    .await?;
            Ok(BlockOutcome::Produced(drafts))
        })
    }
}

fn meta_target(manifest: &Manifest) -> Option<&str> {
    manifest
        .metadata
        .get("target")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn resolve_target(cfg: &TrainSmartcoreConfig, manifest: &Manifest) -> Result<String, Error> {
    match (cfg.target.as_deref(), meta_target(manifest)) {
        (Some(c), Some(m)) if c != m => Err(Error::Runtime(format!(
            "with.target `{c}` differs from the input's metadata target `{m}`"
        ))),
        (Some(c), _) => Ok(c.to_owned()),
        (None, Some(m)) => Ok(m.to_owned()),
        (None, None) => Err(Error::Runtime(
            "target column not specified in `with.target` or input manifest metadata".into(),
        )),
    }
}

fn map_smartcore_err(err: Failed) -> Error {
    if err.error() == FailedError::SolutionFailed
        || err
            .to_string()
            .to_ascii_lowercase()
            .contains("rank deficient")
    {
        return Error::Runtime(
            "features are linearly dependent (e.g. one_hot with all categories); drop a column"
                .into(),
        );
    }
    Error::Runtime(format!("smartcore fit failed: {err}"))
}

fn cast_finite_f64(col: &arrow_array::ArrayRef, role: &str, name: &str) -> Result<Vec<f64>, Error> {
    if col.null_count() > 0 {
        return Err(Error::Runtime(format!(
            "{role} column `{name}` contains {} null value(s)",
            col.null_count()
        )));
    }
    let cast_arr = arrow_cast::cast(col, &DataType::Float64).map_err(|e| {
        Error::Runtime(format!(
            "failed to cast {role} column `{name}` to float64: {e}"
        ))
    })?;
    let f64_arr = cast_arr
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| {
            Error::Runtime(format!(
                "internal error: {role} column `{name}` did not cast to Float64Array"
            ))
        })?;
    let mut out = Vec::with_capacity(f64_arr.len());
    for (row, &v) in f64_arr.values().iter().enumerate() {
        if !v.is_finite() {
            return Err(Error::Runtime(format!(
                "{role} column `{name}` contains non-finite value `{v}` at row {row}"
            )));
        }
        out.push(v);
    }
    Ok(out)
}

/// Encodes `values` as indices into their sorted distinct values (the classes).
fn encode_classes<T: Ord + Clone>(values: impl Iterator<Item = T>) -> (Vec<u32>, Vec<T>) {
    let collected: Vec<T> = values.collect();
    let classes: Vec<T> = collected
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let y = collected
        .iter()
        // ponytail: `as u32` truncates only past 4 billion classes (rows), never in memory.
        .map(|v| classes.binary_search(v).unwrap_or_default() as u32)
        .collect();
    (y, classes)
}

/// `exclude`: the column kept out of the features (the target, or a clustering input's declared
/// target).
fn extract_features(
    batch: &arrow_array::RecordBatch,
    exclude: Option<usize>,
) -> Result<(Vec<Column>, DenseMatrix<f64>), Error> {
    let nrows = batch.num_rows();
    let schema = batch.schema();
    let mut feature_cols = Vec::with_capacity(schema.fields().len().saturating_sub(1));
    let mut values = Vec::with_capacity(nrows * schema.fields().len().saturating_sub(1));

    for (idx, field) in schema.fields().iter().enumerate() {
        if Some(idx) == exclude {
            continue;
        }
        let ty = match field.data_type() {
            DataType::Boolean => ColumnType::Bool,
            DataType::Int64 => ColumnType::Int64,
            DataType::Float64 => ColumnType::Float64,
            dt => {
                return Err(Error::Runtime(format!(
                    "feature column `{}` has unsupported type `{dt}`; use `encode` or `select` in `std/preprocess.tabular` first",
                    field.name()
                )));
            }
        };
        values.extend(cast_finite_f64(batch.column(idx), "feature", field.name())?);
        feature_cols.push(Column {
            name: field.name().clone(),
            ty,
        });
    }

    if feature_cols.is_empty() {
        return Err(Error::Runtime(
            "input dataset has no feature columns".into(),
        ));
    }

    let x = DenseMatrix::new(nrows, feature_cols.len(), values, true)
        .map_err(|e| Error::Runtime(format!("failed to construct feature matrix: {e}")))?;
    Ok((feature_cols, x))
}

/// Class-encoded target of a classifier: indices into the sorted classes, the classes, and the
/// output column type.
fn extract_class_target(
    algorithm: Algorithm,
    col: &arrow_array::ArrayRef,
    name: &str,
    dt: &DataType,
) -> Result<(Vec<u32>, ModelClasses, ColumnType), Error> {
    if col.null_count() > 0 {
        return Err(Error::Runtime(format!(
            "target column `{name}` contains {} null value(s)",
            col.null_count()
        )));
    }
    match dt {
        DataType::Int64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| Error::Runtime(format!("target column `{name}` is not Int64")))?;
            let (y, classes) = encode_classes(arr.values().iter().copied());
            Ok((y, ModelClasses::Int64(classes), ColumnType::Int64))
        }
        DataType::Boolean => {
            let arr = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| Error::Runtime(format!("target column `{name}` is not Boolean")))?;
            let (y, classes) = encode_classes((0..arr.len()).map(|i| arr.value(i)));
            Ok((y, ModelClasses::Bool(classes), ColumnType::Bool))
        }
        DataType::Utf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::Runtime(format!("target column `{name}` is not Utf8")))?;
            let (y, classes) = encode_classes((0..arr.len()).map(|i| arr.value(i).to_owned()));
            Ok((y, ModelClasses::String(classes), ColumnType::String))
        }
        _ => Err(Error::Runtime(format!(
            "{algorithm} target column `{name}` has unsupported type `{dt}`; expected int64, bool, or string"
        ))),
    }
}

fn extract_numeric_target(
    algorithm: Algorithm,
    col: &arrow_array::ArrayRef,
    name: &str,
    dt: &DataType,
) -> Result<Vec<f64>, Error> {
    if !matches!(dt, DataType::Int64 | DataType::Float64) {
        return Err(Error::Runtime(format!(
            "{algorithm} target column `{name}` has unsupported type `{dt}`; expected int64 or float64"
        )));
    }
    cast_finite_f64(col, "target", name)
}

fn check_finite_params(intercept: f64, coefficients: &[f64]) -> Result<(), Error> {
    if !intercept.is_finite() || coefficients.iter().any(|c| !c.is_finite()) {
        return Err(Error::Runtime(
            "fitted model produced non-finite intercept or coefficients".into(),
        ));
    }
    Ok(())
}

/// Supervised target column handed to a fit path.
struct TargetColumn<'a> {
    name: &'a str,
    col: &'a arrow_array::ArrayRef,
    dt: &'a DataType,
}

/// A fitted model ready to be written: `model.json` bytes and its manifest entries.
struct Fitted {
    payload: Vec<u8>,
    output: Column,
    hyperparameters: Value,
    /// `with.search` report, recorded as the `search` metadata.
    search: Option<Value>,
}

fn to_json_bytes(payload: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(payload)
        .map_err(|e| Error::Runtime(format!("failed to serialize model payload: {e}")))
}

fn fit_linear(
    cfg: &TrainSmartcoreConfig,
    nrows: usize,
    feature_cols: &[Column],
    x: &DenseMatrix<f64>,
    target: &TargetColumn<'_>,
    cancel: &CancelToken,
) -> Result<Fitted, Error> {
    if cfg.search.is_some() {
        // The linear family joins `with.search` with its `FittedModel` (#54).
        return Err(Error::Config(format!(
            "`with.search` is not implemented yet for `{}`",
            cfg.algorithm.algorithm()
        )));
    }
    let nfeatures = feature_cols.len();
    let (intercept, coefficients, classes, threshold, output_ty) = match &cfg.algorithm {
        AlgorithmConfig::Logistic(hp) => {
            let (y, classes, out_ty) = extract_class_target(
                Algorithm::LogisticRegression,
                target.col,
                target.name,
                target.dt,
            )?;
            if classes.len() != 2 {
                return Err(Error::Runtime(format!(
                    "logistic_regression requires binary target (2 classes), found {}",
                    classes.len()
                )));
            }
            let y: Vec<i32> = y.into_iter().map(|c| i32::from(c == 1)).collect();
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let params = LogisticRegressionParameters::default().with_alpha(hp.alpha);
            let fitted = LogisticRegression::fit(x, &y, params).map_err(map_smartcore_err)?;
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let intercept = *fitted.intercept().get((0, 0));
            let coef_mat = fitted.coefficients();
            let coefficients: Vec<f64> = (0..nfeatures).map(|j| *coef_mat.get((0, j))).collect();
            (
                intercept,
                coefficients,
                Some(classes),
                Some(DEFAULT_THRESHOLD),
                out_ty,
            )
        }
        AlgorithmConfig::Linear(hp) => {
            if nrows < nfeatures + 1 {
                return Err(Error::Runtime(format!(
                    "linear_regression requires at least n_features + 1 rows ({}), got {nrows}",
                    nfeatures + 1,
                )));
            }
            let y = extract_numeric_target(
                Algorithm::LinearRegression,
                target.col,
                target.name,
                target.dt,
            )?;
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let solver = match hp.solver {
                LinearSolver::Svd => LinearRegressionSolverName::SVD,
                LinearSolver::Qr => LinearRegressionSolverName::QR,
            };
            let params = LinearRegressionParameters::default().with_solver(solver);
            let fitted = LinearRegression::fit(x, &y, params).map_err(map_smartcore_err)?;
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let intercept = *fitted.intercept();
            let coef_mat = fitted.coefficients();
            let coefficients: Vec<f64> = (0..nfeatures).map(|j| *coef_mat.get((j, 0))).collect();
            (intercept, coefficients, None, None, ColumnType::Float64)
        }
        native => return Err(not_implemented(native.algorithm())),
    };

    check_finite_params(intercept, &coefficients)?;

    let payload = ModelPayload {
        v: MODEL_SCHEMA_VERSION,
        algorithm: cfg.algorithm.algorithm(),
        features: feature_cols.iter().map(|c| c.name.clone()).collect(),
        target: target.name.to_owned(),
        intercept,
        coefficients,
        classes,
        threshold,
    };
    Ok(Fitted {
        payload: to_json_bytes(&payload)?,
        output: Column {
            name: target.name.to_owned(),
            ty: output_ty,
        },
        hyperparameters: cfg.algorithm.hyperparameters_json()?,
        search: None,
    })
}

fn fit_native_model(
    cfg: &TrainSmartcoreConfig,
    feature_cols: &[Column],
    x: &Matrix,
    target: Option<&TargetColumn<'_>>,
    cancel: &CancelToken,
) -> Result<Fitted, Error> {
    let algorithm = cfg.algorithm.algorithm();
    let (y, classes, output) = match (algorithm.task(), target) {
        (Task::Classification, Some(t)) => {
            let (y, classes, ty) = extract_class_target(algorithm, t.col, t.name, t.dt)?;
            let output = Column {
                name: t.name.to_owned(),
                ty,
            };
            (Target::Classes(y), Some(classes), output)
        }
        (Task::Regression, Some(t)) => {
            let y = extract_numeric_target(algorithm, t.col, t.name, t.dt)?;
            let output = Column {
                name: t.name.to_owned(),
                ty: ColumnType::Float64,
            };
            (Target::Values(y), None, output)
        }
        (Task::Clustering, _) => {
            let output = Column {
                name: CLUSTER_COLUMN.to_owned(),
                ty: ColumnType::Int64,
            };
            (Target::None, None, output)
        }
        (_, None) => {
            return Err(Error::Runtime(format!(
                "internal error: `{algorithm}` requires a target"
            )));
        }
    };
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let seed = cfg.seed_or_default();
    let (best, search) = match &cfg.search {
        Some(s) => {
            let (best, report) =
                search::run(s, algorithm, cfg.hyperparameters.as_ref(), x, &y, seed)?;
            (best, Some(report))
        }
        None => (cfg.algorithm.clone(), None),
    };
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let fitted = fit_native(&best, x, &y, seed)?;
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let payload = NativeModel {
        v: MODEL_SCHEMA_VERSION_2,
        algorithm,
        features: feature_cols.iter().map(|c| c.name.clone()).collect(),
        target: target.map(|t| t.name.to_owned()),
        classes,
        framework_version: FRAMEWORK_VERSION.to_owned(),
        model: fitted.to_json()?,
    };
    Ok(Fitted {
        payload: to_json_bytes(&payload)?,
        output,
        hyperparameters: best.hyperparameters_json()?,
        search,
    })
}

fn execute_blocking(
    cfg: TrainSmartcoreConfig,
    train_manifest: &Manifest,
    in_file: PathBuf,
    workdir: PathBuf,
    cancel: CancelToken,
) -> Result<OutputDrafts, Error> {
    let algorithm = cfg.algorithm.algorithm();
    let clustering = algorithm.task() == Task::Clustering;
    let target_name = if clustering {
        // No target: a target declared by the input is only kept out of the features.
        meta_target(train_manifest).map(str::to_owned)
    } else {
        Some(resolve_target(&cfg, train_manifest)?)
    };
    let batch = read_parquet_batch(&in_file, &cancel)?;
    let schema = batch.schema();
    let target_idx = match &target_name {
        Some(t) if clustering => schema.index_of(t).ok(),
        Some(t) => Some(schema.index_of(t).map_err(|_| {
            Error::Runtime(format!("target column `{t}` not found in input schema"))
        })?),
        None => None,
    };
    if batch.num_rows() == 0 {
        return Err(Error::Runtime("input dataset has 0 rows".into()));
    }

    let (feature_cols, x) = extract_features(&batch, target_idx)?;
    let target = match (&target_name, target_idx) {
        (Some(name), Some(idx)) if !clustering => Some(TargetColumn {
            name,
            col: batch.column(idx),
            dt: schema.field(idx).data_type(),
        }),
        _ => None,
    };

    let fitted = match (&cfg.algorithm, &target) {
        (AlgorithmConfig::Logistic(_) | AlgorithmConfig::Linear(_), Some(t)) => {
            fit_linear(&cfg, batch.num_rows(), &feature_cols, &x, t, &cancel)?
        }
        _ => fit_native_model(&cfg, &feature_cols, &x, target.as_ref(), &cancel)?,
    };

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let model_dir = workdir.join(MODEL);
    std::fs::create_dir_all(&model_dir)
        .map_err(|e| Error::Runtime(format!("{}: {e}", model_dir.display())))?;
    let model_path = model_dir.join(MODEL_FILE);
    std::fs::write(&model_path, &fitted.payload)
        .map_err(|e| Error::Runtime(format!("{}: {e}", model_path.display())))?;

    let mut manifest = Manifest::new(ArtifactKind::Model, "json")
        .with_flavor(algorithm.flavor())
        .with_io_schema(json!({
            "input": feature_cols,
            "output": [fitted.output],
        }))
        .with_metadata_entry("algorithm", json!(algorithm))
        .with_metadata_entry("hyperparameters", fitted.hyperparameters);
    if let Some(t) = target.as_ref() {
        manifest = manifest.with_metadata_entry("target", json!(t.name));
    }
    manifest = manifest
        .with_metadata_entry("framework", json!(FRAMEWORK))
        .with_metadata_entry("framework_version", json!(FRAMEWORK_VERSION));
    if let Some(seed) = cfg.seed {
        manifest = manifest.with_metadata_entry("seed", json!(seed));
    }
    if let Some(search) = fitted.search {
        manifest = manifest.with_metadata_entry("search", search);
    }

    Ok(OutputDrafts::new().with(
        MODEL,
        OutputDraft::new(manifest, DraftPayload::File(model_path)),
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchIterator,
        StringArray,
    };
    use mallops_core::{
        Artifact, ArtifactId, ArtifactStore, CachePolicy, CancelSource, MemorySecretProvider,
        MemoryStore, PayloadFile, PayloadSource, RelPath, RunId,
    };
    use serde_json::json;

    use crate::ingest::write_parquet;
    use crate::smartcore_model::{FLAVOR_LINEAR, FLAVOR_LOGISTIC};

    use super::*;

    pub(crate) async fn store_features(
        store: &Arc<MemoryStore>,
        batch: &RecordBatch,
        meta_target: Option<&str>,
    ) -> Inputs {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATA_FILE);
        let cancel = CancelSource::new().token();
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, &path, &path, &cancel).unwrap();

        let mut manifest = Manifest::new(ArtifactKind::Features, "parquet");
        if let Some(t) = meta_target {
            manifest = manifest.with_metadata_entry("target", json!(t));
        }
        let id = store
            .put(manifest.clone(), PayloadSource::File(&path))
            .await
            .unwrap();
        Inputs::new().with(TRAIN, Artifact::new(id, manifest))
    }

    fn make_ctx(
        workdir: PathBuf,
        store: Arc<MemoryStore>,
        config: serde_json::Value,
    ) -> (Context, CancelSource) {
        let cancel = CancelSource::new();
        let ctx = Context::new(
            RunId::new(),
            workdir,
            store,
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        (ctx, cancel)
    }

    fn draft_artifact_id(draft: &OutputDraft) -> ArtifactId {
        let DraftPayload::File(path) = &draft.payload else {
            panic!("expected DraftPayload::File");
        };
        let name = path.file_name().unwrap().to_str().unwrap();
        let rel = RelPath::parse(name).unwrap();
        let bytes = std::fs::read(path).unwrap();
        ArtifactId::compute(&draft.manifest, &[PayloadFile::from_bytes(rel, &bytes)]).unwrap()
    }

    pub(crate) fn read_model_json(draft: &OutputDraft) -> serde_json::Value {
        let DraftPayload::File(path) = &draft.payload else {
            panic!("expected DraftPayload::File");
        };
        let bytes = std::fs::read(path).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    pub(crate) async fn run_block(
        store: &Arc<MemoryStore>,
        inputs: &Inputs,
        config: serde_json::Value,
    ) -> Result<(tempfile::TempDir, OutputDrafts), Error> {
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(workdir.path().to_path_buf(), Arc::clone(store), config);
        let BlockOutcome::Produced(drafts) =
            TrainSmartcore::new().run(&ctx, inputs.clone()).await?
        else {
            panic!("expected Produced");
        };
        Ok((workdir, drafts))
    }

    pub(crate) fn separable_logistic_batch_int64() -> RecordBatch {
        let x1: Vec<f64> = vec![
            -5.0, -4.5, -4.0, -3.5, -3.0, -2.5, -2.0, -1.5, -1.0, -0.5, 0.5, 1.0, 1.5, 2.0, 2.5,
            3.0, 3.5, 4.0, 4.5, 5.0,
        ];
        let x2: Vec<i64> = vec![0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1];
        let y: Vec<i64> = vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1];
        RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Int64Array::from(x2)) as _),
            ("y", Arc::new(Int64Array::from(y)) as _),
        ])
        .unwrap()
    }

    fn sigmoid(z: f64) -> f64 {
        1.0 / (1.0 + (-z).exp())
    }

    #[tokio::test]
    async fn train_smartcore_logistic() {
        let store = Arc::new(MemoryStore::new());
        let batch = separable_logistic_batch_int64();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let (_w, drafts) = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap();
        let draft = drafts.get(MODEL).unwrap();
        let manifest = &draft.manifest;

        assert_eq!(manifest.kind, ArtifactKind::Model);
        assert_eq!(manifest.format, "json");
        assert_eq!(manifest.flavor.as_deref(), Some(FLAVOR_LOGISTIC));
        assert_eq!(
            manifest.metadata.get("algorithm"),
            Some(&json!("logistic_regression"))
        );
        assert_eq!(
            manifest.metadata.get("hyperparameters"),
            Some(&json!({ "alpha": 1.0 }))
        );
        assert_eq!(manifest.metadata.get("target"), Some(&json!("y")));
        assert_eq!(
            manifest.metadata.get("framework"),
            Some(&json!("smartcore"))
        );
        assert_eq!(
            manifest.metadata.get("framework_version"),
            Some(&json!("0.7"))
        );
        assert!(!manifest.metadata.contains_key("seed"));
        assert_eq!(
            manifest.io_schema,
            Some(json!({
                "input": [
                    { "name": "x1", "type": "float64" },
                    { "name": "x2", "type": "int64" }
                ],
                "output": [
                    { "name": "y", "type": "int64" }
                ]
            }))
        );

        let model = read_model_json(draft);
        assert_eq!(model["v"], 1);
        assert_eq!(model["algorithm"], "logistic_regression");
        assert_eq!(model["features"], json!(["x1", "x2"]));
        assert_eq!(model["target"], "y");
        assert_eq!(model["classes"], json!([0, 1]));
        assert_eq!(model["threshold"], 0.5);

        let intercept = model["intercept"].as_f64().unwrap();
        let coefs: Vec<f64> = model["coefficients"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_f64().unwrap())
            .collect();
        assert_eq!(coefs.len(), 2);
        // x1 grows with class 1 -> positive coefficient.
        assert!(
            coefs[0] > 0.0,
            "expected positive coef for x1, got {}",
            coefs[0]
        );

        // Check training accuracy >= 0.9 using the documented prediction rule.
        let x1 = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let x2 = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let y = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut correct = 0;
        for i in 0..batch.num_rows() {
            let z = intercept + coefs[0] * x1.value(i) + coefs[1] * (x2.value(i) as f64);
            let pred = i64::from(sigmoid(z) >= 0.5);
            if pred == y.value(i) {
                correct += 1;
            }
        }
        let acc = correct as f64 / batch.num_rows() as f64;
        assert!(acc >= 0.9, "expected accuracy >= 0.9, got {acc}");
    }

    #[tokio::test]
    async fn train_smartcore_logistic_alpha() {
        let store = Arc::new(MemoryStore::new());
        let batch = separable_logistic_batch_int64();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let (_w_def, d_def) = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap();
        let (_w_reg, d_reg) = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "logistic_regression", "hyperparameters": { "alpha": 10.0 } }),
        )
        .await
        .unwrap();
        let draft_reg = d_reg.get(MODEL).unwrap();
        assert_eq!(
            draft_reg.manifest.metadata.get("hyperparameters"),
            Some(&json!({ "alpha": 10.0 }))
        );
        let coef_def = read_model_json(d_def.get(MODEL).unwrap())["coefficients"][0]
            .as_f64()
            .unwrap();
        let coef_reg = read_model_json(draft_reg)["coefficients"][0]
            .as_f64()
            .unwrap();
        assert!(
            (coef_reg.abs() - coef_def.abs()).abs() > 1e-3,
            "expected alpha=10.0 to change |coef[0]|: default={coef_def}, alpha=10.0={coef_reg}"
        );

        // -0.0 is normalized to 0.0 before being recorded in manifest metadata.
        let (_w_neg0, d_neg0) = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "logistic_regression", "hyperparameters": { "alpha": -0.0 } }),
        )
        .await
        .unwrap();
        let hp_json = serde_json::to_string(
            d_neg0
                .get(MODEL)
                .unwrap()
                .manifest
                .metadata
                .get("hyperparameters")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(hp_json, r#"{"alpha":0.0}"#);
    }

    #[tokio::test]
    async fn train_smartcore_logistic_bool_and_string_targets_and_permuted_rows() {
        let store = Arc::new(MemoryStore::new());

        // Boolean target + boolean feature
        let x_feat = vec![-3.0, -2.0, -1.0, 1.0, 2.0, 3.0];
        let b_feat = vec![false, false, false, true, true, true];
        let y_bool = vec![false, false, false, true, true, true];
        let batch_bool = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(x_feat.clone())) as ArrayRef,
            ),
            ("flag", Arc::new(BooleanArray::from(b_feat.clone())) as _),
            ("churned", Arc::new(BooleanArray::from(y_bool)) as _),
        ])
        .unwrap();
        let inputs_bool = store_features(&store, &batch_bool, None).await;
        let (_w, d_bool) = run_block(
            &store,
            &inputs_bool,
            json!({ "algorithm": "logistic_regression", "target": "churned" }),
        )
        .await
        .unwrap();
        let draft_bool = d_bool.get(MODEL).unwrap();
        let model_bool = read_model_json(draft_bool);
        assert_eq!(model_bool["classes"], json!([false, true]));
        assert!(model_bool["coefficients"][0].as_f64().unwrap() > 0.0);
        assert_eq!(
            draft_bool.manifest.io_schema,
            Some(json!({
                "input": [
                    { "name": "x", "type": "float64" },
                    { "name": "flag", "type": "bool" }
                ],
                "output": [
                    { "name": "churned", "type": "bool" }
                ]
            }))
        );

        // String target ("no" < "yes")
        let y_str = vec!["no", "no", "no", "yes", "yes", "yes"];
        let batch_str = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(x_feat.clone())) as ArrayRef,
            ),
            ("label", Arc::new(StringArray::from(y_str)) as _),
        ])
        .unwrap();
        let inputs_str = store_features(&store, &batch_str, Some("label")).await;
        let (_w1, d_str) = run_block(
            &store,
            &inputs_str,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap();
        let draft_str = d_str.get(MODEL).unwrap();
        let model_str = read_model_json(draft_str);
        assert_eq!(model_str["classes"], json!(["no", "yes"]));
        assert!(model_str["coefficients"][0].as_f64().unwrap() > 0.0);
        assert_eq!(
            draft_str.manifest.io_schema,
            Some(json!({
                "input": [{ "name": "x", "type": "float64" }],
                "output": [{ "name": "label", "type": "string" }]
            }))
        );

        // Permuted rows (class "yes" appears first) -> same model.json
        let x_perm = vec![3.0, 2.0, 1.0, -1.0, -2.0, -3.0];
        let y_perm = vec!["yes", "yes", "yes", "no", "no", "no"];
        let batch_perm = RecordBatch::try_from_iter([
            ("x", Arc::new(Float64Array::from(x_perm)) as ArrayRef),
            ("label", Arc::new(StringArray::from(y_perm)) as _),
        ])
        .unwrap();
        let inputs_perm = store_features(&store, &batch_perm, Some("label")).await;
        let (_w2, d_perm) = run_block(
            &store,
            &inputs_perm,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap();
        let model_perm = read_model_json(d_perm.get(MODEL).unwrap());
        assert_eq!(model_str["v"], model_perm["v"]);
        assert_eq!(model_str["algorithm"], model_perm["algorithm"]);
        assert_eq!(model_str["features"], model_perm["features"]);
        assert_eq!(model_str["target"], model_perm["target"]);
        assert_eq!(model_str["classes"], model_perm["classes"]);
        assert_eq!(model_str["threshold"], model_perm["threshold"]);
        assert!(
            (model_str["intercept"].as_f64().unwrap() - model_perm["intercept"].as_f64().unwrap())
                .abs()
                < 1e-12
        );
        assert!(
            (model_str["coefficients"][0].as_f64().unwrap()
                - model_perm["coefficients"][0].as_f64().unwrap())
            .abs()
                < 1e-12
        );
    }

    #[tokio::test]
    async fn train_smartcore_linear() {
        let store = Arc::new(MemoryStore::new());
        // y = 2*x1 - 3*x2 + 1 (integer target to verify output type is still float64)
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

        for (cfg, expected_solver) in [
            (json!({ "algorithm": "linear_regression" }), "svd"),
            (
                json!({ "algorithm": "linear_regression", "hyperparameters": { "solver": "qr" } }),
                "qr",
            ),
        ] {
            let (_w, drafts) = run_block(&store, &inputs, cfg).await.unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let manifest = &draft.manifest;
            assert_eq!(manifest.kind, ArtifactKind::Model);
            assert_eq!(manifest.format, "json");
            assert_eq!(manifest.flavor.as_deref(), Some(FLAVOR_LINEAR));
            assert_eq!(
                manifest.metadata.get("hyperparameters"),
                Some(&json!({ "solver": expected_solver }))
            );
            assert_eq!(
                manifest.io_schema,
                Some(json!({
                    "input": [
                        { "name": "x1", "type": "float64" },
                        { "name": "x2", "type": "float64" }
                    ],
                    "output": [
                        { "name": "y", "type": "float64" }
                    ]
                }))
            );

            let model = read_model_json(draft);
            assert_eq!(model["v"], 1);
            assert_eq!(model["algorithm"], "linear_regression");
            assert_eq!(model["features"], json!(["x1", "x2"]));
            assert_eq!(model["target"], "y");
            assert!(model.get("classes").is_none());
            assert!(model.get("threshold").is_none());
            let intercept = model["intercept"].as_f64().unwrap();
            let c0 = model["coefficients"][0].as_f64().unwrap();
            let c1 = model["coefficients"][1].as_f64().unwrap();
            assert!((intercept - 1.0).abs() < 1e-6, "intercept={intercept}");
            assert!((c0 - 2.0).abs() < 1e-6, "c0={c0}");
            assert!((c1 - (-3.0)).abs() < 1e-6, "c1={c1}");
        }
    }

    #[tokio::test]
    async fn train_smartcore_deterministic() {
        let store = Arc::new(MemoryStore::new());
        let batch = separable_logistic_batch_int64();
        let inputs = store_features(&store, &batch, Some("y")).await;

        let cfg1 = json!({ "algorithm": "logistic_regression", "seed": 42 });
        let cfg2 = json!({ "algorithm": "logistic_regression", "seed": 99 });

        let (_w1, d1) = run_block(&store, &inputs, cfg1.clone()).await.unwrap();
        let (_w2, d2) = run_block(&store, &inputs, cfg1).await.unwrap();
        let (_w3, d3) = run_block(&store, &inputs, cfg2).await.unwrap();

        let id1 = draft_artifact_id(d1.get(MODEL).unwrap());
        let id2 = draft_artifact_id(d2.get(MODEL).unwrap());
        let id3 = draft_artifact_id(d3.get(MODEL).unwrap());
        assert_eq!(id1, id2, "two runs with same config must share ArtifactId");
        assert_ne!(id1, id3, "different seed must produce different ArtifactId");
        assert_eq!(
            d1.get(MODEL).unwrap().manifest.metadata.get("seed"),
            Some(&json!(42))
        );

        // CachePolicy must be Deterministic { extra_hash: None }.
        let dir = tempfile::tempdir().unwrap();
        let (ctx, _) = make_ctx(
            dir.path().to_path_buf(),
            store,
            json!({ "algorithm": "logistic_regression" }),
        );
        assert_eq!(
            TrainSmartcore::new().cache_policy(&ctx).await.unwrap(),
            CachePolicy::Deterministic { extra_hash: None }
        );
    }

    #[test]
    fn train_smartcore_config_dispatch() {
        let block = TrainSmartcore::new();
        // Families not landed yet: Error::Config naming the algorithm.
        for alg in [
            "ridge",
            "lasso",
            "elastic_net",
            "decision_tree_classifier",
            "decision_tree_regressor",
            "random_forest_classifier",
            "random_forest_regressor",
            "extra_trees_regressor",
            "xgboost_regressor",
            "knn_classifier",
            "knn_regressor",
            "gaussian_nb",
            "bernoulli_nb",
            "kmeans",
        ] {
            let err = block.validate_config(&json!({ "algorithm": alg }));
            let expected = format!("algorithm `{alg}` not implemented yet");
            assert!(
                matches!(&err, Err(Error::Config(m)) if *m == expected),
                "{alg}: {err:?}"
            );
        }
        // kmeans rejects a target before its hyperparameters.
        let err = block.validate_config(&json!({ "algorithm": "kmeans", "target": "y" }));
        assert!(
            matches!(&err, Err(Error::Config(m)) if m.contains("`target` is not allowed")),
            "{err:?}"
        );

        // `with.search`: parsed and validated, folds default 5, seed default 0.
        let cfg = TrainSmartcoreConfig::parse(&json!({
            "algorithm": "logistic_regression",
            "search": { "grid": { "alpha": [0.1, 1.0] }, "metric": "f1" },
        }))
        .unwrap();
        let search = cfg.search.as_ref().unwrap();
        assert_eq!(search.folds, 5);
        assert_eq!(search.grid["alpha"], [json!(0.1), json!(1.0)]);
        assert_eq!(cfg.seed_or_default(), 0);
        let malformed = [
            json!({ "algorithm": "logistic_regression", "search": [] }),
            json!({ "algorithm": "logistic_regression", "search": { "metric": "f1" } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": {}, "metric": "f1" } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": [] }, "metric": "f1" } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": 1.0 }, "metric": "f1" } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": [1.0] } } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": [1.0] }, "metric": "roc_auc" } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": [1.0] }, "metric": "rmse" } }),
            json!({ "algorithm": "linear_regression", "search": { "grid": { "solver": ["qr"] }, "metric": "f1" } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": [1.0] }, "metric": "f1", "folds": 1 } }),
            json!({ "algorithm": "logistic_regression", "search": { "grid": { "alpha": [1.0] }, "metric": "f1", "unknown": 1 } }),
            json!({ "algorithm": "kmeans", "search": { "grid": { "k": [2, 3] }, "metric": "accuracy" } }),
        ];
        for cfg in malformed {
            let err = block.validate_config(&cfg);
            assert!(
                matches!(&err, Err(Error::Config(m)) if !m.contains("not implemented")),
                "{cfg}: {err:?}"
            );
        }
    }

    #[test]
    fn train_smartcore_resolve_ports() {
        let block = TrainSmartcore::new();
        // Static spec lists every flavor.
        assert_eq!(block.spec().outputs[0].flavors, ALL_FLAVORS);

        let p_log = block
            .resolve_ports(&json!({ "algorithm": "logistic_regression" }))
            .unwrap();
        assert_eq!(p_log.outputs[0].flavors, [FLAVOR_LOGISTIC]);
        assert_eq!(p_log.inputs[0].name, TRAIN);
        assert!(p_log.inputs[0].required);

        let p_lin = block
            .resolve_ports(&json!({ "algorithm": "linear_regression" }))
            .unwrap();
        assert_eq!(p_lin.outputs[0].flavors, [FLAVOR_LINEAR]);

        // validate_config rejects invalid configs.
        let invalid = [
            json!({ "algorithm": "random_forest" }),
            json!({ "algorithm": "logistic_regression", "hyperparameters": { "alpha": -1.0 } }),
            json!({ "algorithm": "logistic_regression", "hyperparameters": { "alpha": "NaN" } }),
            json!({ "algorithm": "logistic_regression", "hyperparameters": { "alpha": true } }),
            json!({ "algorithm": "logistic_regression", "unknown_key": 1 }),
            json!({ "algorithm": "linear_regression", "hyperparameters": { "alpha": 1.0 } }),
            json!({ "algorithm": "logistic_regression", "hyperparameters": { "solver": "svd" } }),
            json!({ "algorithm": "linear_regression", "hyperparameters": { "solver": "lu" } }),
            json!({ "algorithm": "logistic_regression", "target": "${secret:TOK}" }),
            json!({ "algorithm": "logistic_regression", "target": "" }),
        ];
        for cfg in invalid {
            let err = block.validate_config(&cfg);
            assert!(
                matches!(err, Err(Error::Config(_))),
                "expected Error::Config for {cfg}, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn train_smartcore_errors_and_cancel() {
        let store = Arc::new(MemoryStore::new());

        // Missing target (neither with.target nor metadata.target)
        let batch = separable_logistic_batch_int64();
        let inputs_no_meta = store_features(&store, &batch, None).await;
        let err = run_block(
            &store,
            &inputs_no_meta,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Runtime(m) if m.contains("target")));

        // Conflicting target
        let inputs_meta_y = store_features(&store, &batch, Some("y")).await;
        let err = run_block(
            &store,
            &inputs_meta_y,
            json!({ "algorithm": "logistic_regression", "target": "x2" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("with.target `x2` differs from the input's metadata target `y`")),
            "{err:?}"
        );

        // Null in feature
        let batch_null = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    None,
                    Some(3.0),
                    Some(4.0),
                ])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 0, 1, 1])) as _),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_null, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`x`") && m.contains("null")),
            "{err:?}"
        );

        // NaN in feature
        let batch_nan = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, f64::NAN, 3.0, 4.0])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 0, 1, 1])) as _),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_nan, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`x`") && m.contains("row 1")),
            "{err:?}"
        );

        // +inf in feature
        let batch_inf = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, 2.0, f64::INFINITY, 4.0])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 0, 1, 1])) as _),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_inf, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`x`") && m.contains("row 2")),
            "{err:?}"
        );

        // Null in target (logistic and linear)
        let batch_null_target_log = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Int64Array::from(vec![Some(0), None, Some(1), Some(1)])) as _,
            ),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_null_target_log, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`y`") && m.contains("null")),
            "{err:?}"
        );
        let batch_null_target_lin = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    None,
                    Some(3.0),
                    Some(4.0),
                ])) as _,
            ),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_null_target_lin, Some("y")).await,
            json!({ "algorithm": "linear_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`y`") && m.contains("null")),
            "{err:?}"
        );

        // NaN in linear target
        let batch_nan_target = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Float64Array::from(vec![1.0, f64::NAN, 3.0, 4.0])) as _,
            ),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_nan_target, Some("y")).await,
            json!({ "algorithm": "linear_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`y`") && m.contains("row 1")),
            "{err:?}"
        );

        // Boolean and Utf8 targets with linear_regression -> error
        for y_arr in [
            Arc::new(BooleanArray::from(vec![false, false, true, true])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ] {
            let b = RecordBatch::try_from_iter([
                (
                    "x",
                    Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
                ),
                ("y", y_arr),
            ])
            .unwrap();
            let err = run_block(
                &store,
                &store_features(&store, &b, Some("y")).await,
                json!({ "algorithm": "linear_regression" }),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(&err, Error::Runtime(m) if m.contains("unsupported type")),
                "{err:?}"
            );
        }

        // String feature -> suggests encode/select
        let batch_str_feat = RecordBatch::try_from_iter([
            (
                "cat",
                Arc::new(StringArray::from(vec!["a", "b", "a", "b"])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 0, 1, 1])) as _),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &batch_str_feat, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("encode") && m.contains("select")),
            "{err:?}"
        );

        // 1 class and 3 classes -> error
        for y_vals in [vec![0, 0, 0, 0], vec![0, 1, 2, 0]] {
            let b = RecordBatch::try_from_iter([
                (
                    "x",
                    Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
                ),
                ("y", Arc::new(Int64Array::from(y_vals)) as _),
            ])
            .unwrap();
            let err = run_block(
                &store,
                &store_features(&store, &b, Some("y")).await,
                json!({ "algorithm": "logistic_regression" }),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(&err, Error::Runtime(m) if m.contains("2 classes")),
                "{err:?}"
            );
        }

        // Float target for logistic -> error
        let b_float_target = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Float64Array::from(vec![0.0, 0.0, 1.0, 1.0])) as _,
            ),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &b_float_target, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("unsupported type")),
            "{err:?}"
        );

        // 0 rows -> error
        let b_empty = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(Vec::<f64>::new())) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(Vec::<i64>::new())) as _),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &b_empty, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("0 rows")),
            "{err:?}"
        );

        // Target not in schema -> error with target name
        let err = run_block(
            &store,
            &inputs_no_meta,
            json!({ "algorithm": "logistic_regression", "target": "missing_col" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("`missing_col`")),
            "{err:?}"
        );

        // No feature columns -> error
        let b_no_feat = RecordBatch::try_from_iter([(
            "y",
            Arc::new(Int64Array::from(vec![0, 0, 1, 1])) as ArrayRef,
        )])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &b_no_feat, Some("y")).await,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("no feature")),
            "{err:?}"
        );

        // Linear with nrows < nfeatures + 1 -> error
        let b_under = RecordBatch::try_from_iter([
            (
                "x1",
                Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef,
            ),
            ("x2", Arc::new(Float64Array::from(vec![3.0, 4.0])) as _),
            ("y", Arc::new(Float64Array::from(vec![5.0, 6.0])) as _),
        ])
        .unwrap();
        let err = run_block(
            &store,
            &store_features(&store, &b_under, Some("y")).await,
            json!({ "algorithm": "linear_regression" }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("n_features + 1")),
            "{err:?}"
        );

        // Collinear columns (constant column collinear with intercept): QR returns helpful linear
        // dependence error, SVD does not panic.
        let b_collinear = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Float64Array::from(vec![1.0, 1.0, 1.0, 1.0])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as _,
            ),
            (
                "y",
                Arc::new(Float64Array::from(vec![2.0, 4.0, 6.0, 8.0])) as _,
            ),
        ])
        .unwrap();
        let inputs_col = store_features(&store, &b_collinear, Some("y")).await;
        let err = run_block(
            &store,
            &inputs_col,
            json!({ "algorithm": "linear_regression", "hyperparameters": { "solver": "qr" } }),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("features are linearly dependent")),
            "{err:?}"
        );
        // SVD handles collinear columns without panicking and produces finite parameters.
        let (_w_svd, d_svd) = run_block(
            &store,
            &inputs_col,
            json!({ "algorithm": "linear_regression", "hyperparameters": { "solver": "svd" } }),
        )
        .await
        .unwrap();
        let m_svd = read_model_json(d_svd.get(MODEL).unwrap());
        assert!(m_svd["intercept"].as_f64().unwrap().is_finite());
        assert!(
            m_svd["coefficients"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v.as_f64().unwrap().is_finite())
        );

        // Cancel before run -> Error::Cancelled
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, cancel) = make_ctx(
            workdir.path().to_path_buf(),
            Arc::clone(&store),
            json!({ "algorithm": "logistic_regression" }),
        );
        cancel.cancel();
        let err = TrainSmartcore::new()
            .run(&ctx, inputs_meta_y)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err:?}");
    }
}
