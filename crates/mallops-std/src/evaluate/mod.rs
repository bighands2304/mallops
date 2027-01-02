//! `std/evaluate.classification`, `std/evaluate.regression` and `std/evaluate.clustering`: score a
//! model on a held-out `features` artifact and emit a `metrics` artifact (flat JSON
//! `metric → number`) and a `predictions` dataset (Parquet), with an optional quality gate.
//!
//! The model is loaded through the [`PredictorRegistry`] by its `flavor`, so any model format with
//! a registered predictor can be evaluated. In `run` the pipeline is trusted, so code-executing
//! flavors (pickle, …) are allowed (ADR-0007 D7). Without a `predict-*` feature the blocks are
//! registered but fail at run time with "no predictor for flavor".
//!
//! Limits (v0.1): the whole test set is read into memory and predicted in one `predict_batch`;
//! cancellation is checked before and after it, not during it (a slow predictor is bounded by its
//! own request timeout).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use mallops_core::{
    ArtifactId, ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, CancelToken,
    Context, Digest, DraftPayload, Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port,
    RelPath, Stage, models,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::has_secret_ref;
use crate::ingest::{DATA_FILE, blocking, parse_config, read_parquet_batch, write_parquet};
use crate::metrics::{
    self, CLASSIFICATION_METRICS, CLUSTERING_METRICS, LOWER_IS_BETTER, Label, Metrics,
    REGRESSION_METRICS,
};
use crate::predictor::{
    PredictInput, Predictions, PredictorRegistry, parse_outputs, resolve_for_block,
};
use crate::rows::{Col, feature_names, rows};

const MODEL: &str = "model";
const TEST: &str = "test";
const METRICS: &str = "metrics";
const PREDICTIONS: &str = "predictions";
/// File name of the `metrics` payload.
const METRICS_FILE: &str = "metrics.json";
const PREDICTION: &str = "prediction";
const PROBABILITY: &str = "probability";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Task {
    Classification,
    Regression,
    Clustering,
}

impl Task {
    fn id(self) -> &'static str {
        match self {
            Self::Classification => "std/evaluate.classification",
            Self::Regression => "std/evaluate.regression",
            Self::Clustering => "std/evaluate.clustering",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Classification => "classification",
            Self::Regression => "regression",
            Self::Clustering => "clustering",
        }
    }

    fn metrics(self) -> &'static [&'static str] {
        match self {
            Self::Classification => CLASSIFICATION_METRICS,
            Self::Regression => REGRESSION_METRICS,
            Self::Clustering => CLUSTERING_METRICS,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
enum OnFail {
    /// Skip the blocks that need the metrics; the run succeeds.
    #[default]
    Skip,
    /// Fail the run.
    Fail,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct Gate {
    /// Metric to check.
    metric: String,
    /// Lowest accepted value.
    #[serde(skip_serializing_if = "Option::is_none")]
    min: Option<f64>,
    /// Highest accepted value.
    #[serde(skip_serializing_if = "Option::is_none")]
    max: Option<f64>,
    /// Name of a model in the registry: the new model must not be worse than its production
    /// version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline: Option<String>,
    /// How much worse than `baseline` the metric can be, as an absolute value (`>= 0.0`,
    /// default `0.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_regression: Option<f64>,
    /// What to do when the gate fails (`skip` or `fail`, default `skip`).
    #[serde(default)]
    on_fail: OnFail,
}

/// The production version a candidate is compared with: its number and metric value.
type Prod = (u64, f64);

impl Gate {
    /// Whether a lower value of the gate metric is better.
    fn lower_is_better(&self) -> bool {
        LOWER_IS_BETTER.contains(&self.metric.as_str())
    }

    /// `Ok(())` when `value` is inside `[min, max]` and no worse than `prod` (within the
    /// tolerance); the failure reason otherwise. Written so a NaN fails the gate instead of
    /// slipping through.
    fn check(&self, value: f64, prod: Option<Prod>) -> Result<(), String> {
        let tol = self.max_regression.unwrap_or(0.0);
        let regressed = prod.filter(|&(_, p)| {
            if self.lower_is_better() {
                value > p + tol
            } else {
                value < p - tol
            }
        });
        let passed = !value.is_nan()
            && self.min.is_none_or(|m| value >= m)
            && self.max.is_none_or(|m| value <= m)
            && regressed.is_none();
        if passed {
            return Ok(());
        }
        let bound = match (self.min, self.max, regressed) {
            (Some(m), _, _) if value < m => format!("< min {m}"),
            (_, Some(m), _) if value > m => format!("> max {m}"),
            (_, _, Some((n, p))) => format!(
                "regressed vs production version {n} of `{}` ({p}, tolerance {tol})",
                self.baseline.as_deref().unwrap_or_default()
            ),
            _ => "out of range".to_owned(),
        };
        Err(format!("gate failed: {} = {value} {bound}", self.metric))
    }

    /// The `gate` manifest metadata: the gate itself plus its verdict. The production version and
    /// value stay out of it (only in the skip/fail reason), so a promote that does not change the
    /// verdict does not change the metrics id, hence the package id.
    fn to_json(&self, passed: bool) -> Result<Value, Error> {
        let mut g = serde_json::to_value(self)
            .map_err(|e| Error::Runtime(format!("failed to serialize gate: {e}")))?;
        g["passed"] = json!(passed);
        Ok(g)
    }
}

/// Production version of `name` as `(number, package)`, or `None` without one. Read-only.
async fn production(ctx: &Context, name: &str) -> Result<Option<(u64, ArtifactId)>, Error> {
    let model = models::load(ctx.store().as_ref(), name).await?;
    Ok(model
        .as_ref()
        .and_then(models::Model::production)
        .map(|v| (v.number, v.package)))
}

/// `metric` of the production version of `name`, read from the metrics of its package.
async fn baseline_value(ctx: &Context, name: &str, metric: &str) -> Result<Option<Prod>, Error> {
    let Some((number, package)) = production(ctx, name).await? else {
        return Ok(None);
    };
    let missing = || {
        Error::Runtime(format!(
            "production version {number} of `{name}` has no metrics/{metric}; promote a version packaged with metrics or remove `baseline`"
        ))
    };
    let store = ctx.store();
    let pkg = store.get(&package).await?.ok_or_else(missing)?;
    let dir = if pkg.manifest().flavor.as_deref() == Some(crate::GRAPH_FLAVOR) {
        graph_metrics(ctx, &package).await.map_err(|e| {
            Error::Runtime(format!(
                "production version {number} of `{name}`: {e}; run once without `baseline`"
            ))
        })?
    } else {
        let mut id = None;
        for parent in &pkg.manifest().parents {
            // First parent that is a metrics artifact.
            if let Some(a) = store.get(parent).await?
                && a.manifest().kind == ArtifactKind::Metrics
            {
                id = Some(a.id());
                break;
            }
        }
        let id = id.ok_or_else(missing)?;
        store.fetch(&id, &ctx.workdir().join("baseline")).await?
    };
    let file = dir.join(METRICS_FILE);
    let bytes = std::fs::read(&file).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => missing(),
        _ => Error::Runtime(format!("{}: {e}", file.display())),
    })?;
    let doc: Value = serde_json::from_slice(&bytes)
        .map_err(|e| Error::Runtime(format!("{}: {e}", file.display())))?;
    let value = doc
        .get(metric)
        .and_then(Value::as_f64)
        .ok_or_else(missing)?;
    Ok(Some((number, value)))
}

/// Directory of the metrics of this node inside a package of the section `inference`: the entry
/// `<this node>.metrics` of `package.json`, else the only one (ADR-0024 D5).
///
/// Not from the `parents`: `mallops gc` may have deleted some of them.
async fn graph_metrics(ctx: &Context, package: &ArtifactId) -> Result<PathBuf, Error> {
    let key = format!("{}.{METRICS}", ctx.node_id().unwrap_or_default());
    let dest = ctx.workdir().join("baseline");
    let dir = ctx.store().fetch(package, &dest).await?;
    let bad = |e: String| Error::Runtime(format!("package.json: {e}"));
    let bytes = std::fs::read(dir.join("package.json")).map_err(|e| bad(e.to_string()))?;
    let doc: Value = serde_json::from_slice(&bytes).map_err(|e| bad(e.to_string()))?;
    let entries = doc.get(METRICS).and_then(Value::as_object);
    let entries = entries.ok_or_else(|| bad("no `metrics`".into()))?;
    let entry = entries
        .get(&key)
        .or_else(|| entries.values().next().filter(|_| entries.len() == 1))
        .ok_or_else(|| {
            let names: Vec<_> = entries.keys().map(String::as_str).collect();
            Error::Runtime(format!(
                "no metrics entry `{key}` in the package (entries: {})",
                names.join(", ")
            ))
        })?;
    let path = entry.get("path").and_then(Value::as_str);
    let path = RelPath::parse(path.unwrap_or_default())?;
    Ok(dir.join(path.as_path()))
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct RawConfig {
    /// Column with the true values; defaults to the target declared by the test set.
    target: Option<String>,
    /// Column with the true groups.
    label: Option<String>,
    /// Positive class of a binary classification; defaults to the greater class.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("type" = ["integer", "boolean", "string", "null"]))
    )]
    positive: Option<Value>,
    /// Quality gate: stops the pipeline when the model is not good enough. Needs at least one of
    /// `min`, `max` and `baseline`.
    gate: Option<Gate>,
}

/// Schema of `with:` for `task`: the one of [`RawConfig`] with the rules of [`Config::parse`]
/// that differ by task (allowed fields, required `label`, metrics of the gate).
///
/// Panics if a field to adjust is missing, so a rename cannot leave the schema wrong.
#[cfg(feature = "schema")]
fn config_schema(task: Task) -> Value {
    fn object<'a>(schema: &'a mut Value, path: &str) -> &'a mut serde_json::Map<String, Value> {
        match schema.pointer_mut(path).and_then(Value::as_object_mut) {
            Some(o) => o,
            None => panic!("evaluate config schema has no object at `{path}`"),
        }
    }
    let mut schema = crate::schema_of::<RawConfig>();
    let unused: &[&str] = match task {
        Task::Classification => &["label"],
        Task::Regression => &["label", "positive"],
        Task::Clustering => &["target", "positive"],
    };
    let properties = object(&mut schema, "/properties");
    for field in unused {
        assert!(
            properties.remove(*field).is_some(),
            "evaluate config schema has no `{field}`"
        );
    }
    if task == Task::Clustering {
        object(&mut schema, "/properties/label").insert("type".into(), json!("string"));
        object(&mut schema, "").insert("required".into(), json!(["label"]));
    }
    object(&mut schema, "/properties/gate/properties/metric")
        .insert("enum".into(), json!(task.metrics()));
    schema
}

/// Validated `with:` configuration.
#[derive(Debug)]
struct Config {
    target: Option<String>,
    label: Option<String>,
    positive: Option<Label>,
    gate: Option<Gate>,
}

impl Config {
    fn parse(task: Task, config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(format!(
                "`${{secret:...}}` is not supported in `{}` config",
                task.id()
            )));
        }
        let raw: RawConfig = parse_config(config)?;
        match task {
            Task::Clustering => {
                if raw.target.is_some() {
                    return Err(Error::Config(
                        "`target` is not valid for clustering; use `label`".into(),
                    ));
                }
                match raw.label.as_deref() {
                    None => {
                        return Err(Error::Config("`label` is required for clustering".into()));
                    }
                    Some("") => {
                        return Err(Error::Config("label must not be empty".into()));
                    }
                    Some(_) => {}
                }
            }
            Task::Classification | Task::Regression => {
                if raw.label.is_some() {
                    return Err(Error::Config("`label` is only valid for clustering".into()));
                }
                if raw.target.as_deref().is_some_and(str::is_empty) {
                    return Err(Error::Config("target must not be empty".into()));
                }
            }
        }
        let positive = match raw.positive {
            None => None,
            Some(_) if task != Task::Classification => {
                return Err(Error::Config(
                    "`positive` is only valid for classification".into(),
                ));
            }
            Some(v) => Some(Label::from_json(&v).ok_or_else(|| {
                Error::Config("`positive` must be an integer, boolean or string".into())
            })?),
        };
        if let Some(g) = &raw.gate {
            if !task.metrics().contains(&g.metric.as_str()) {
                return Err(Error::Config(format!(
                    "gate metric `{}` is not a {} metric (one of: {})",
                    g.metric,
                    task.name(),
                    task.metrics().join(", ")
                )));
            }
            if g.min.is_none() && g.max.is_none() && g.baseline.is_none() {
                return Err(Error::Config(
                    "gate needs `min`, `max` and/or `baseline`".into(),
                ));
            }
            if let Some(name) = &g.baseline {
                mallops_core::models::validate_name(name)?;
            }
            if g.max_regression.is_some() && g.baseline.is_none() {
                return Err(Error::Config(
                    "gate `max_regression` needs `baseline`".into(),
                ));
            }
            if g.max_regression.is_some_and(|t| !t.is_finite() || t < 0.0) {
                return Err(Error::Config(
                    "gate `max_regression` must be finite and >= 0".into(),
                ));
            }
            if g.min.into_iter().chain(g.max).any(|v| !v.is_finite()) {
                return Err(Error::Config("gate bounds must be finite".into()));
            }
            if g.min.zip(g.max).is_some_and(|(lo, hi)| lo > hi) {
                return Err(Error::Config("gate `min` must not exceed `max`".into()));
            }
        }
        Ok(Self {
            target: raw.target,
            label: raw.label,
            positive,
            gate: raw.gate,
        })
    }
}

/// The `std/evaluate.classification` / `std/evaluate.regression` / `std/evaluate.clustering` block.
pub(crate) struct Evaluate {
    spec: BlockSpec,
    task: Task,
    predictors: Arc<PredictorRegistry>,
}

impl Evaluate {
    /// Creates `std/evaluate.classification`.
    ///
    /// Note: bump `BlockSpec.version` when the semantics of a metric change.
    pub(crate) fn classification(predictors: Arc<PredictorRegistry>) -> Self {
        Self::new(Task::Classification, predictors)
    }

    /// Creates `std/evaluate.regression`.
    ///
    /// Note: bump `BlockSpec.version` when the semantics of a metric change.
    pub(crate) fn regression(predictors: Arc<PredictorRegistry>) -> Self {
        Self::new(Task::Regression, predictors)
    }

    /// Creates `std/evaluate.clustering`.
    ///
    /// Note: bump `BlockSpec.version` when the semantics of a metric change.
    pub(crate) fn clustering(predictors: Arc<PredictorRegistry>) -> Self {
        Self::new(Task::Clustering, predictors)
    }

    fn new(task: Task, predictors: Arc<PredictorRegistry>) -> Self {
        let spec = BlockSpec::new(task.id(), "0.2.0", Stage::Evaluate)
            .with_input(Port::new(MODEL, ArtifactKind::Model))
            .with_input(Port::new(TEST, ArtifactKind::Features).with_format("parquet"))
            .with_output(Port::new(METRICS, ArtifactKind::Metrics).with_format("json"))
            .with_output(Port::new(PREDICTIONS, ArtifactKind::Dataset).with_format("parquet"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(config_schema(task));
        Self {
            spec,
            task,
            predictors,
        }
    }
}

/// Target / label extraction, used only by evaluate.
impl Col<'_> {
    fn labels(&self, task: Task, name: &str) -> Result<Vec<Label>, Error> {
        let role = match task {
            Task::Clustering => "label",
            Task::Classification | Task::Regression => "target",
        };
        let cells: Vec<Option<Label>> = match self {
            Self::I(a) => a.iter().map(|v| v.map(Label::I64)).collect(),
            Self::B(a) => a.iter().map(|v| v.map(Label::Bool)).collect(),
            Self::S(a) => a
                .iter()
                .map(|v| v.map(|s| Label::Str(s.to_owned())))
                .collect(),
            Self::F(_) => {
                return Err(Error::Runtime(format!(
                    "{} {role} `{name}` must be int64, bool or string, not float64",
                    task.name()
                )));
            }
            Self::D(_) | Self::T(_) => {
                return Err(Error::Runtime(format!(
                    "{} {role} `{name}` must be int64, bool or string, not a date or timestamp",
                    task.name()
                )));
            }
        };
        cells
            .into_iter()
            .enumerate()
            .map(|(i, l)| {
                l.ok_or_else(|| Error::Runtime(format!("{role} `{name}` is null at row {i}")))
            })
            .collect()
    }

    fn numbers(&self, name: &str) -> Result<Vec<f64>, Error> {
        let cells: Vec<Option<f64>> = match self {
            Self::I(a) => a.iter().map(|v| v.map(|x| x as f64)).collect(),
            Self::F(a) => a.iter().collect(),
            _ => {
                return Err(Error::Runtime(format!(
                    "regression target `{name}` must be int64 or float64"
                )));
            }
        };
        cells
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                v.filter(|x| x.is_finite()).ok_or_else(|| {
                    Error::Runtime(format!("target `{name}` is null or not finite at row {i}"))
                })
            })
            .collect()
    }
}

pub(crate) enum Truth {
    Classification(Vec<Label>),
    Regression(Vec<f64>),
    Clustering(Vec<Label>),
}

pub(crate) struct TestSet {
    pub(crate) rows: Vec<Value>,
    pub(crate) truth: Truth,
}

pub(crate) fn resolve_target(target: Option<&str>, manifest: &Manifest) -> Result<String, Error> {
    crate::resolve_target(target, manifest, "test set")
}

pub(crate) fn load_test_set(
    task: Task,
    path: &std::path::Path,
    model: &Manifest,
    truth_col_name: &str,
    cancel: &mallops_core::CancelToken,
) -> Result<TestSet, Error> {
    let batch = read_parquet_batch(path, cancel)?;
    if batch.num_rows() == 0 {
        return Err(Error::Runtime("the test set has no rows".into()));
    }
    let truth = load_truth(task, &batch, truth_col_name)?;
    let names = feature_names(model, &batch, truth_col_name)?;
    let rows = rows(&batch, &names)?;
    Ok(TestSet { rows, truth })
}

/// The true values of `batch`'s column `name`, typed for `task`.
pub(crate) fn load_truth(task: Task, batch: &RecordBatch, name: &str) -> Result<Truth, Error> {
    let col = Col::new(batch, name)?;
    Ok(match task {
        Task::Classification => Truth::Classification(col.labels(task, name)?),
        Task::Regression => Truth::Regression(col.numbers(name)?),
        Task::Clustering => Truth::Clustering(col.labels(task, name)?),
    })
}

/// Builds the typed `prediction` column for `truth`, checking every value against the expected
/// type. Errors name the index and expected type, never the value.
fn prediction_array(truth: &Truth, values: &[Value]) -> Result<ArrayRef, Error> {
    let err = |i: usize, want: &str| {
        Error::Runtime(format!("prediction {i} has wrong type: expected {want}"))
    };
    Ok(match truth {
        Truth::Classification(y_true) => match y_true.first() {
            Some(Label::I64(_)) => {
                let out = values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| v.as_i64().ok_or_else(|| err(i, "int64")))
                    .collect::<Result<Vec<_>, _>>()?;
                Arc::new(Int64Array::from(out))
            }
            Some(Label::Bool(_)) => {
                let out = values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| v.as_bool().ok_or_else(|| err(i, "bool")))
                    .collect::<Result<Vec<_>, _>>()?;
                Arc::new(BooleanArray::from(out))
            }
            Some(Label::Str(_)) => {
                let out = values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| v.as_str().ok_or_else(|| err(i, "string")))
                    .collect::<Result<Vec<_>, _>>()?;
                Arc::new(StringArray::from(out))
            }
            None => return Err(Error::Runtime("the test set has no rows".into())),
        },
        Truth::Regression(_) => {
            let out = values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    v.as_f64()
                        .filter(|x| x.is_finite())
                        .ok_or_else(|| err(i, "finite float64"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(Float64Array::from(out))
        }
        Truth::Clustering(_) => {
            let out = values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    v.as_i64().ok_or_else(|| {
                        Error::Runtime(format!(
                            "clustering prediction {i} must be an integer cluster id (int64)"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(Int64Array::from(out))
        }
    })
}

/// Writes `prediction` (and `probability` when present) to a Parquet file; returns the row count.
fn write_predictions(
    values: ArrayRef,
    proba: Option<Vec<f64>>,
    path: &Path,
    cancel: &CancelToken,
) -> Result<u64, Error> {
    let mut fields = vec![Field::new(PREDICTION, values.data_type().clone(), false)];
    let mut cols = vec![values];
    if let Some(p) = proba {
        fields.push(Field::new(PROBABILITY, DataType::Float64, false));
        cols.push(Arc::new(Float64Array::from(p)));
    }
    let schema = Arc::new(Schema::new(fields));
    let out = RecordBatch::try_new(Arc::clone(&schema), cols)
        .map_err(|e| Error::Runtime(format!("cannot build the predictions batch: {e}")))?;
    let reader = RecordBatchIterator::new([Ok(out)], schema);
    write_parquet(reader, path, path, cancel)
}

pub(crate) fn score(
    truth: &Truth,
    positive: Option<&Label>,
    pred: &Predictions,
) -> Result<Metrics, Error> {
    match truth {
        Truth::Classification(y_true) => {
            let y_pred = pred
                .values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    Label::from_json(v).ok_or_else(|| {
                        Error::Runtime(format!(
                            "prediction {i} is not an integer, boolean or string: {v}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            metrics::classification(y_true, &y_pred, pred.proba.as_deref(), positive)
        }
        Truth::Regression(y_true) => {
            let y_pred = pred
                .values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    v.as_f64().filter(|x| x.is_finite()).ok_or_else(|| {
                        Error::Runtime(format!("prediction {i} is not a finite number: {v}"))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            metrics::regression(y_true, &y_pred)
        }
        Truth::Clustering(y_true) => {
            let y_pred = pred
                .values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    v.as_i64().ok_or_else(|| {
                        Error::Runtime(format!(
                            "clustering prediction {i} must be an integer cluster id, got {v}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            metrics::clustering(y_true, &y_pred)
        }
    }
}

impl Block for Evaluate {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        Config::parse(self.task, config).map(|_| ())
    }

    // ponytail: the registry is read here and again in `run` (the block is stateless, there is no
    // channel between the two); a promote in between lets the cache key and the verdict disagree
    // for that one run. Same window as the ingest source TOCTOU (ARCHITECTURE).
    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async move {
            let cfg = Config::parse(self.task, ctx.config())?;
            let Some(name) = cfg.gate.and_then(|g| g.baseline) else {
                return Ok(CachePolicy::default());
            };
            // The node picks the metrics entry inside the production package.
            let node = ctx.node_id().unwrap_or_default();
            let key = match production(ctx, &name).await? {
                Some((n, pkg)) => format!("baseline\0{name}\0{n}\0{pkg}\0{node}"),
                None => format!("baseline\0{name}\0none\0{node}"),
            };
            Ok(CachePolicy::Deterministic {
                extra_hash: Some(Digest::hash(key.as_bytes())),
            })
        })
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
            let cfg = Config::parse(self.task, ctx.config())?;
            let model = inputs.get(MODEL)?;
            let test = inputs.get(TEST)?;
            let model_manifest = model.manifest().clone();
            let truth_col = match self.task {
                Task::Clustering => cfg
                    .label
                    .clone()
                    .ok_or_else(|| Error::Config("`label` is required for clustering".into()))?,
                Task::Classification | Task::Regression => {
                    resolve_target(cfg.target.as_deref(), test.manifest())?
                }
            };

            // Resolved before the fetches so an unsupported flavor fails without copying data.
            let predictor = resolve_for_block(&self.predictors, model)?;

            let model_dir = ctx.workdir().join(MODEL);
            let test_dir = ctx.workdir().join(TEST);
            let model_dir = ctx.store().fetch(&model.id(), &model_dir).await?;
            let test_dir = ctx.store().fetch(&test.id(), &test_dir).await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }

            let loaded = predictor.load(model, &model_dir).await?;

            let (task, cancel) = (self.task, ctx.cancel().clone());
            let (file, col, mm) = (test_dir.join(DATA_FILE), truth_col.clone(), model_manifest);
            let set = blocking(move || load_test_set(task, &file, &mm, &col, &cancel)).await?;
            let rows = set.rows.len();
            let inputs = set.rows.into_iter().map(PredictInput::Json).collect();
            let outputs = loaded.predict_batch(inputs).await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }

            let pred = parse_outputs(outputs, rows)?;
            let pred_col = prediction_array(&set.truth, &pred.values)?;
            let scored = score(&set.truth, cfg.positive.as_ref(), &pred)?;

            let verdict = match &cfg.gate {
                None => None,
                Some(g) => {
                    // Error::Config (not Runtime): the configured gate metric cannot be computed
                    // for this model/test contract (same convention as `with.features` / `keep_columns`).
                    let v = *scored.values.get(&g.metric).ok_or_else(|| {
                        Error::Config(format!(
                            "gate metric `{}` is not available for this run (e.g. `roc_auc` needs `probability` and both classes)",
                            g.metric
                        ))
                    })?;
                    let prod = match &g.baseline {
                        Some(name) => baseline_value(ctx, name, &g.metric).await?,
                        None => None,
                    };
                    Some((g, g.check(v, prod)))
                }
            };

            let payload = serde_json::to_vec(&scored.values)
                .map_err(|e| Error::Runtime(format!("failed to serialize metrics: {e}")))?;
            let metrics_path = ctx.workdir().join(METRICS_FILE);
            std::fs::write(&metrics_path, payload)
                .map_err(|e| Error::Runtime(format!("{}: {e}", metrics_path.display())))?;
            let truth_meta_key = match self.task {
                Task::Clustering => "label",
                Task::Classification | Task::Regression => "target",
            };
            let mut manifest = Manifest::new(ArtifactKind::Metrics, "json")
                .with_metadata_entry("task", json!(self.task.name()))
                .with_metadata_entry(truth_meta_key, json!(truth_col))
                .with_metadata_entry("rows", json!(rows));
            if let Some(p) = &scored.positive {
                manifest = manifest.with_metadata_entry("positive", p.to_json());
            }
            if let Some((g, res)) = &verdict {
                manifest = manifest.with_metadata_entry("gate", g.to_json(res.is_ok())?);
            }
            let pred_path = ctx.workdir().join(DATA_FILE);
            let (p, proba, cancel) = (pred_path.clone(), pred.proba, ctx.cancel().clone());
            let written = blocking(move || write_predictions(pred_col, proba, &p, &cancel)).await?;
            let pred_manifest = Manifest::new(ArtifactKind::Dataset, "parquet")
                .with_metadata_entry("role", json!("predictions"))
                .with_metadata_entry("rows", json!(written));
            let drafts = OutputDrafts::new()
                .with(
                    METRICS,
                    OutputDraft::new(manifest, DraftPayload::File(metrics_path)),
                )
                .with(
                    PREDICTIONS,
                    OutputDraft::new(pred_manifest, DraftPayload::File(pred_path)),
                );
            match verdict {
                Some((g, Err(reason))) => match g.on_fail {
                    OnFail::Skip => Ok(BlockOutcome::Skipped {
                        reason,
                        outputs: drafts,
                    }),
                    OnFail::Fail => Err(Error::Block {
                        id: self.spec.id.to_string(),
                        source: reason.into(),
                    }),
                },
                _ => Ok(BlockOutcome::Produced(drafts)),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mallops_core::{
        Artifact, ArtifactStore, BlockRegistry, CancelSource, MemorySecretProvider, MemoryStore,
        PayloadSource, PipelineBuilder, RelPath, RunId, Runtime, RuntimeConfig, Status,
    };

    use super::*;
    use crate::predictor::{LoadedPredictor, Predictor};

    const FLAVOR: &str = "mock";

    /// Echoes column `p` as the prediction and column `q` (when non-null) as the probability, so
    /// fixtures are analytic. `drop_last` makes it return one output too few.
    struct Mock {
        drop_last: bool,
        /// When set, every row must carry exactly these (sorted) keys.
        keys: Option<&'static [&'static str]>,
    }

    struct MockLoaded {
        drop_last: bool,
        keys: Option<&'static [&'static str]>,
    }

    impl Predictor for Mock {
        fn flavors(&self) -> &[&str] {
            &[FLAVOR]
        }
        fn executes_code(&self) -> bool {
            true // proves `run` passes trust to the registry
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            let (drop_last, keys) = (self.drop_last, self.keys);
            Box::pin(async move {
                Ok(Box::new(MockLoaded { drop_last, keys }) as Box<dyn LoadedPredictor>)
            })
        }
    }

    impl LoadedPredictor for MockLoaded {
        fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            Box::pin(async move {
                let PredictInput::Json(row) = input else {
                    return Err(Error::Runtime("json only".into()));
                };
                if let Some(want) = self.keys {
                    let got: Vec<&str> = row
                        .as_object()
                        .map(|o| o.keys().map(String::as_str).collect())
                        .unwrap_or_default();
                    // serde_json keeps keys sorted (no `preserve_order`)
                    if got != want {
                        return Err(Error::Runtime(format!("keys {got:?}, expected {want:?}")));
                    }
                }
                let mut out = json!({ "prediction": row["p"] });
                if !row["q"].is_null() {
                    out["probability"] = row["q"].clone();
                }
                if row.get("extra").is_some() {
                    out["probabilities"] = json!([0.2, 0.8]);
                    out["scores"] = json!([0.1, 0.9]);
                }
                Ok(PredictInput::Json(out))
            })
        }
        fn predict_batch(
            &self,
            inputs: Vec<PredictInput>,
        ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
            Box::pin(async move {
                let mut out = Vec::new();
                for i in inputs {
                    out.push(self.predict(i).await?);
                }
                if self.drop_last {
                    out.pop();
                }
                Ok(out)
            })
        }
    }

    fn registry(drop_last: bool) -> Arc<PredictorRegistry> {
        registry_with(drop_last, None)
    }

    fn registry_with(
        drop_last: bool,
        keys: Option<&'static [&'static str]>,
    ) -> Arc<PredictorRegistry> {
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(Mock { drop_last, keys })).unwrap();
        Arc::new(r)
    }

    fn model_manifest() -> Manifest {
        Manifest::new(ArtifactKind::Model, "mock").with_flavor(FLAVOR)
    }

    fn write_test_parquet(batch: &RecordBatch, path: &Path) {
        let cancel = CancelSource::new().token();
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, path, path, &cancel).unwrap();
    }

    fn features_manifest(target: Option<&str>) -> Manifest {
        let m = Manifest::new(ArtifactKind::Features, "parquet");
        target.map_or(m.clone(), |t| m.with_metadata_entry("target", json!(t)))
    }

    /// Stores a mock model and a test set; returns the block inputs.
    async fn stage(store: &Arc<MemoryStore>, batch: &RecordBatch, target: Option<&str>) -> Inputs {
        stage_model(store, model_manifest(), batch, target).await
    }

    async fn stage_model(
        store: &Arc<MemoryStore>,
        model: Manifest,
        batch: &RecordBatch,
        target: Option<&str>,
    ) -> Inputs {
        let mid = store
            .put(model.clone(), PayloadSource::Bytes(b"m"))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATA_FILE);
        write_test_parquet(batch, &path);
        let tm = features_manifest(target);
        let tid = store
            .put(tm.clone(), PayloadSource::File(&path))
            .await
            .unwrap();
        Inputs::new()
            .with(MODEL, Artifact::new(mid, model))
            .with(TEST, Artifact::new(tid, tm))
    }

    fn ctx(store: &Arc<MemoryStore>, workdir: PathBuf, config: Value) -> (Context, CancelSource) {
        let cancel = CancelSource::new();
        let ctx = Context::new(
            RunId::new(),
            workdir,
            Arc::clone(store) as Arc<dyn ArtifactStore>,
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        (ctx, cancel)
    }

    async fn run_with(
        block: &Evaluate,
        batch: &RecordBatch,
        meta_target: Option<&str>,
        config: Value,
    ) -> Result<BlockOutcome, Error> {
        run_model(block, model_manifest(), batch, meta_target, config).await
    }

    async fn run_model(
        block: &Evaluate,
        model: Manifest,
        batch: &RecordBatch,
        meta_target: Option<&str>,
        config: Value,
    ) -> Result<BlockOutcome, Error> {
        let store = Arc::new(MemoryStore::new());
        let inputs = stage_model(&store, model, batch, meta_target).await;
        // kept (leaked) so tests can still read the `metrics.json` the draft points to
        let wd = tempfile::tempdir().unwrap().keep();
        let (ctx, _c) = ctx(&store, wd, config);
        block.run(&ctx, inputs).await
    }

    fn drafts(o: BlockOutcome) -> OutputDrafts {
        match o {
            BlockOutcome::Produced(d) => d,
            BlockOutcome::Skipped { reason, .. } => panic!("skipped: {reason}"),
            _ => panic!("unexpected outcome"),
        }
    }

    fn metrics_raw(d: &OutputDrafts) -> String {
        let DraftPayload::File(p) = &d.get(METRICS).unwrap().payload else {
            panic!("expected a file payload");
        };
        assert_eq!(p.file_name().unwrap(), "metrics.json");
        std::fs::read_to_string(p).unwrap()
    }

    fn metrics_of(d: &OutputDrafts) -> BTreeMap<String, f64> {
        serde_json::from_str(&metrics_raw(d)).unwrap()
    }

    fn close(m: &BTreeMap<String, f64>, k: &str, want: f64) {
        assert!((m[k] - want).abs() < 1e-12, "{k}: {} != {want}", m[k]);
    }

    fn cls_batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            ("p", Arc::new(Int64Array::from(vec![0, 1, 1, 1])) as _),
            (
                "q",
                Arc::new(Float64Array::from(vec![0.1, 0.6, 0.4, 0.9])) as _,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 0, 1, 1])) as _),
        ])
        .unwrap()
    }

    fn reg_batch(p: Vec<f64>) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("p", Arc::new(Float64Array::from(p)) as ArrayRef),
            (
                "y",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as _,
            ),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn evaluate_classification_metrics() {
        let b = Evaluate::classification(registry(false));
        let out = run_with(&b, &cls_batch(), Some("y"), json!({}))
            .await
            .unwrap();
        let d = drafts(out);
        let m = metrics_of(&d);
        let raw: Value = serde_json::from_str(&metrics_raw(&d)).unwrap();
        assert_eq!(
            raw.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["accuracy", "f1", "precision", "recall", "roc_auc"]
        );
        assert!(
            metrics_raw(&d).starts_with(r#"{"accuracy":0.75,"f1":"#),
            "{}",
            metrics_raw(&d)
        );
        close(&m, "accuracy", 0.75);
        close(&m, "precision", 2.0 / 3.0);
        close(&m, "recall", 1.0);
        close(&m, "f1", 0.8);
        close(&m, "roc_auc", 0.75);
        let man = &d.get(METRICS).unwrap().manifest;
        assert_eq!(man.kind, ArtifactKind::Metrics);
        assert_eq!(man.format, "json");
        assert_eq!(man.metadata["task"], "classification");
        assert_eq!(man.metadata["target"], "y");
        assert_eq!(man.metadata["rows"], 4);
        assert_eq!(man.metadata["positive"], 1);
        assert!(!man.metadata.contains_key("gate"));
    }

    #[tokio::test]
    async fn evaluate_classification_metrics_positive_and_target_override() {
        let b = Evaluate::classification(registry(false));
        // no metadata target: with.target is required and with.positive flips the roles
        let cfg = json!({ "target": "y", "positive": 0 });
        let m = metrics_of(&drafts(
            run_with(&b, &cls_batch(), None, cfg).await.unwrap(),
        ));
        close(&m, "recall", 0.5);
        close(&m, "roc_auc", 0.75);
        // a different with.target is rejected
        let e = run_with(&b, &cls_batch(), Some("y"), json!({ "target": "x" })).await;
        assert!(matches!(e, Err(Error::Runtime(_))));
        // neither source names the target
        let e = run_with(&b, &cls_batch(), None, json!({})).await;
        assert!(matches!(e, Err(Error::Runtime(_))));
    }

    #[tokio::test]
    async fn evaluate_classification_metrics_rejects_bad_outputs() {
        let short = Evaluate::classification(registry(true));
        let e = run_with(&short, &cls_batch(), Some("y"), json!({})).await;
        assert!(matches!(e, Err(Error::Runtime(m)) if m.contains("outputs for")));

        // probability on some rows only
        let batch = RecordBatch::try_from_iter([
            ("p", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
            (
                "q",
                Arc::new(Float64Array::from(vec![Some(0.5), None])) as _,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let b = Evaluate::classification(registry(false));
        let e = run_with(&b, &batch, Some("y"), json!({})).await;
        assert!(matches!(e, Err(Error::Runtime(m)) if m.contains("only some")));

        // float target is not a class label
        let e = run_with(&b, &reg_batch(vec![1.0; 4]), Some("y"), json!({})).await;
        assert!(matches!(e, Err(Error::Runtime(_))));
    }

    #[tokio::test]
    async fn evaluate_regression_metrics() {
        let b = Evaluate::regression(registry(false));
        // MSE 2.25 != RMSE 1.5, so a missing sqrt is caught
        let batch = reg_batch(vec![1.0, 2.0, 3.0, 7.0]);
        let d = drafts(run_with(&b, &batch, Some("y"), json!({})).await.unwrap());
        let m = metrics_of(&d);
        assert_eq!(m.len(), 3);
        close(&m, "mae", 0.75);
        close(&m, "rmse", 1.5);
        close(&m, "r2", -0.8);
        let man = &d.get(METRICS).unwrap().manifest;
        assert_eq!(man.metadata["task"], "regression");
        assert!(!man.metadata.contains_key("positive"));

        // overflowing squared error must fail, not produce NaN/inf metrics
        let huge = reg_batch(vec![1e200, -1e200, 1e200, -1e200]);
        let e = run_with(
            &b,
            &huge,
            Some("y"),
            json!({ "gate": { "metric": "rmse", "max": 1.0 } }),
        )
        .await;
        assert!(matches!(e, Err(Error::Runtime(_))), "{e:?}");
    }

    #[test]
    fn evaluate_date_and_timestamp_targets_are_refused() {
        let batch = RecordBatch::try_from_iter([
            (
                "d",
                std::sync::Arc::new(arrow_array::Date32Array::from(vec![0]))
                    as arrow_array::ArrayRef,
            ),
            (
                "t",
                std::sync::Arc::new(arrow_array::TimestampMillisecondArray::from(vec![0])) as _,
            ),
        ])
        .unwrap();
        for (task, name) in [
            (Task::Classification, "d"),
            (Task::Regression, "t"),
            (Task::Clustering, "t"),
        ] {
            let e = load_truth(task, &batch, name).err().expect("refused");
            assert!(e.to_string().contains(name), "{e}");
        }
    }

    #[test]
    fn evaluate_config_validation() {
        let b = Evaluate::classification(registry(false));
        let r = Evaluate::regression(registry(false));
        let ok = |blk: &Evaluate, v: Value| blk.validate_config(&v).is_ok();
        assert!(ok(&b, json!({})));
        assert!(ok(
            &b,
            json!({ "positive": "yes", "gate": { "metric": "f1", "min": 0.5, "max": 1.0 } })
        ));
        assert!(!ok(&b, json!({ "bogus": 1 })));
        assert!(!ok(&b, json!({ "target": "" })));
        assert!(!ok(&b, json!({ "positive": 1.5 })));
        assert!(!ok(&r, json!({ "positive": 1 })));
        assert!(!ok(&b, json!({ "target": "${secret:T}" })));
        assert!(!ok(&b, json!({ "gate": { "metric": "rmse", "min": 1 } })));
        assert!(!ok(&r, json!({ "gate": { "metric": "f1", "min": 1 } })));
        assert!(!ok(&b, json!({ "gate": { "metric": "f1" } })));
        assert!(!ok(
            &b,
            json!({ "gate": { "metric": "f1", "min": 0.9, "max": 0.1 } })
        ));
        assert!(!ok(
            &b,
            json!({ "gate": { "metric": "f1", "min": 0.1, "on_fail": "nope" } })
        ));
        assert!(ok(
            &b,
            json!({ "gate": { "metric": "f1", "baseline": "m" } })
        ));
        assert!(ok(
            &r,
            json!({ "gate": { "metric": "rmse", "max": 2, "on_fail": "fail" } })
        ));
    }

    #[tokio::test]
    async fn evaluate_unavailable_gate_metric_is_config_error() {
        // no probability from the predictor -> roc_auc omitted -> gate cannot be evaluated
        let batch = RecordBatch::try_from_iter([
            ("p", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
            ("y", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let b = Evaluate::classification(registry(false));
        for on_fail in ["skip", "fail"] {
            let cfg = json!({ "gate": { "metric": "roc_auc", "min": 0.5, "on_fail": on_fail } });
            let e = run_with(&b, &batch, Some("y"), cfg).await;
            assert!(matches!(e, Err(Error::Config(_))), "{e:?}");
        }
    }

    #[test]
    fn evaluate_gate_check_bounds() {
        let gate = |min, max| Gate {
            metric: "f1".into(),
            min,
            max,
            baseline: None,
            max_regression: None,
            on_fail: OnFail::Skip,
        };
        // bounds are inclusive
        assert!(gate(Some(0.5), None).check(0.5, None).is_ok());
        assert!(gate(Some(0.5), None).check(0.49, None).is_err());
        assert!(gate(None, Some(0.5)).check(0.5, None).is_ok());
        assert!(gate(None, Some(0.5)).check(0.51, None).is_err());
        let range = gate(Some(0.2), Some(0.8));
        assert!(
            range.check(0.2, None).is_ok()
                && range.check(0.5, None).is_ok()
                && range.check(0.8, None).is_ok()
        );
        assert!(range.check(0.19, None).is_err() && range.check(0.81, None).is_err());
        // NaN fails closed
        assert!(gate(Some(0.5), None).check(f64::NAN, None).is_err());
        assert!(gate(None, Some(0.5)).check(f64::NAN, None).is_err());
        assert!(range.check(f64::NAN, None).is_err());
    }

    #[tokio::test]
    async fn evaluate_sends_exact_feature_columns() {
        let keys =
            |k: &'static [&'static str]| Evaluate::classification(registry_with(false, Some(k)));
        let meta = |input: Value| model_manifest().with_io_schema(json!({ "input": input }));

        // (a) no io_schema: every column but the target
        let b = keys(&["p", "q", "x"]);
        run_with(&b, &cls_batch(), Some("y"), json!({}))
            .await
            .unwrap();

        // (b) objects {name,type}: only the declared columns, `x` is not sent
        let b = keys(&["p", "q"]);
        let m = meta(json!([{ "name": "p", "type": "int64" }, { "name": "q", "type": "float64" }]));
        run_model(&b, m, &cls_batch(), Some("y"), json!({}))
            .await
            .unwrap();

        // (c) plain strings
        let m = meta(json!(["p", "q"]));
        run_model(&b, m, &cls_batch(), Some("y"), json!({}))
            .await
            .unwrap();

        // (d) a declared column missing from the test set
        let m = meta(json!(["p", "nope"]));
        let e = run_model(&b, m, &cls_batch(), Some("y"), json!({})).await;
        assert!(matches!(e, Err(Error::Runtime(m)) if m.contains("`nope` not found")));

        // an empty declaration is an error, not rows of `{}`
        let e = run_model(&b, meta(json!([])), &cls_batch(), Some("y"), json!({})).await;
        assert!(matches!(e, Err(Error::Runtime(m)) if m.contains("empty")));
    }

    #[tokio::test]
    async fn evaluate_metrics_payload_is_metrics_json_in_the_store() {
        let b = Evaluate::classification(registry(false));
        let d = drafts(
            run_with(&b, &cls_batch(), Some("y"), json!({}))
                .await
                .unwrap(),
        );
        let draft = d.get(METRICS).unwrap();
        let store = MemoryStore::new();
        let id = store
            .put(draft.manifest.clone(), draft.payload.as_source())
            .await
            .unwrap();
        let out = tempfile::tempdir().unwrap();
        let dir = store.fetch(&id, &out.path().join("m")).await.unwrap();
        let m: BTreeMap<String, f64> =
            serde_json::from_slice(&std::fs::read(dir.join("metrics.json")).unwrap()).unwrap();
        close(&m, "accuracy", 0.75);
    }

    #[tokio::test]
    async fn evaluate_rejects_empty_test_set_and_bad_probability() {
        let b = Evaluate::classification(registry(false));
        let empty = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(Vec::<i64>::new())) as _),
        ])
        .unwrap();
        let e = run_with(&b, &empty, Some("y"), json!({})).await;
        assert!(
            matches!(&e, Err(Error::Runtime(m)) if m.contains("no rows")),
            "{e:?}"
        );

        for bad in [1.5, -0.1] {
            let batch = RecordBatch::try_from_iter([
                ("p", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
                ("q", Arc::new(Float64Array::from(vec![0.5, bad])) as _),
                ("y", Arc::new(Int64Array::from(vec![0, 1])) as _),
            ])
            .unwrap();
            let e = run_with(&b, &batch, Some("y"), json!({})).await;
            assert!(matches!(e, Err(Error::Runtime(m)) if m.contains("[0, 1]")));
        }
    }

    // ---- AC3: the gate inside the runtime ----

    struct Src {
        spec: BlockSpec,
        batch: Option<RecordBatch>,
    }

    impl Block for Src {
        fn spec(&self) -> &BlockSpec {
            &self.spec
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move {
                let draft = match &self.batch {
                    None => OutputDraft::new(model_manifest(), DraftPayload::Bytes(b"m".to_vec())),
                    Some(b) => {
                        let path = ctx.workdir().join(DATA_FILE);
                        write_test_parquet(b, &path);
                        OutputDraft::new(features_manifest(Some("y")), DraftPayload::File(path))
                    }
                };
                Ok(BlockOutcome::Produced(
                    OutputDrafts::new().with("out", draft),
                ))
            })
        }
    }

    struct Down(BlockSpec);

    impl Block for Down {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async {
                let d = OutputDraft::new(
                    Manifest::new(ArtifactKind::Blob, "text"),
                    DraftPayload::Bytes(b"x".to_vec()),
                );
                Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", d)))
            })
        }
    }

    async fn gate_run(gate: Value) -> (mallops_core::RunSummary, Arc<MemoryStore>) {
        let store = Arc::new(MemoryStore::new());
        let s = gate_run_in(&store, gate).await;
        (s, store)
    }

    async fn gate_run_in(store: &Arc<MemoryStore>, gate: Value) -> mallops_core::RunSummary {
        let mut reg = BlockRegistry::new();
        let src = |id: &'static str, kind, fmt: Option<&'static str>, batch| {
            let mut port = Port::new("out", kind);
            if let Some(f) = fmt {
                port = port.with_format(f);
            }
            Arc::new(Src {
                spec: BlockSpec::new(id, "1", Stage::Preprocess).with_output(port),
                batch,
            })
        };
        reg.register(src("t/model", ArtifactKind::Model, None, None))
            .unwrap();
        reg.register(src(
            "t/test",
            ArtifactKind::Features,
            Some("parquet"),
            Some(cls_batch()),
        ))
        .unwrap();
        reg.register(Arc::new(Evaluate::classification(registry(false))))
            .unwrap();
        reg.register(Arc::new(Down(
            BlockSpec::new("t/down", "1", Stage::Package)
                .with_input(Port::new("metrics", ArtifactKind::Metrics))
                .with_output(Port::new("out", ArtifactKind::Blob)),
        )))
        .unwrap();
        let mut b = PipelineBuilder::new("gate");
        b.block("src_model", "t/model".parse().unwrap());
        b.block("src_test", "t/test".parse().unwrap());
        b.block("eval", "std/evaluate.classification".parse().unwrap())
            .input("model", "src_model.out")
            .input("test", "src_test.out")
            .with(json!({ "gate": gate }));
        b.block("down", "t/down".parse().unwrap())
            .input("metrics", "eval.metrics");
        let p = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&p).await.unwrap()
    }

    async fn lineage_status(
        s: &mallops_core::RunSummary,
        store: &MemoryStore,
        node: &str,
    ) -> String {
        let key = RelPath::parse(&format!("runs/{}/lineage.json", s.run_id)).unwrap();
        let doc: Value =
            serde_json::from_slice(&store.get_meta(&key).await.unwrap().unwrap()).unwrap();
        doc["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["event"] == "block_finished" && e["node"] == node)
            .unwrap()["status"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[tokio::test]
    async fn evaluate_gate_skip_and_fail() {
        // f1 = 0.8: passes
        let (s, store) = gate_run(json!({ "metric": "f1", "min": 0.5 })).await;
        assert!(s.is_success());
        assert_eq!(s.nodes["eval"].status, Status::Succeeded);
        assert_eq!(s.nodes["down"].status, Status::Succeeded);
        let a = store
            .get(&s.nodes["eval"].outputs["metrics"])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.manifest().metadata["gate"]["passed"], true);

        // skip (default on_fail): metrics kept, required consumer skipped, run still succeeds
        let (s, store) = gate_run(json!({ "metric": "f1", "min": 0.9 })).await;
        assert!(s.is_success());
        assert_eq!(s.nodes["eval"].status, Status::Skipped);
        assert_eq!(
            s.nodes["eval"].reason.as_deref(),
            Some("gate failed: f1 = 0.8 < min 0.9")
        );
        assert_eq!(s.nodes["down"].status, Status::Skipped);
        let id = s.nodes["eval"].outputs["metrics"];
        let a = store.get(&id).await.unwrap().unwrap();
        assert_eq!(a.manifest().metadata["gate"]["passed"], false);
        assert_eq!(lineage_status(&s, &store, "eval").await, "skipped");
        assert_eq!(lineage_status(&s, &store, "down").await, "skipped");

        // fail: node fails, descendants cancelled, nothing committed for eval
        let (s, store) = gate_run(json!({ "metric": "f1", "max": 0.1, "on_fail": "fail" })).await;
        assert!(!s.is_success());
        assert_eq!(s.nodes["eval"].status, Status::Failed);
        assert!(s.nodes["eval"].outputs.is_empty());
        assert_eq!(s.nodes["down"].status, Status::Cancelled);
        assert_eq!(lineage_status(&s, &store, "eval").await, "failed");
    }

    // ---- Baseline gate (FR-EVL-2) ----

    /// Registers a package of model `m` whose `metrics` parent holds `metrics` (none: a package
    /// without metrics), promotes it to production and returns its version.
    async fn register_prod(store: &Arc<MemoryStore>, tag: &str, metrics: Option<Value>) -> u64 {
        let mut pm = Manifest::new(ArtifactKind::Package, "dir");
        if let Some(m) = metrics {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(METRICS_FILE);
            std::fs::write(&path, m.to_string()).unwrap();
            let mid = store
                .put(
                    Manifest::new(ArtifactKind::Metrics, "json"),
                    PayloadSource::File(&path),
                )
                .await
                .unwrap();
            pm = pm.with_parents([mid]);
        }
        let pid = store
            .put(pm, PayloadSource::Bytes(tag.as_bytes()))
            .await
            .unwrap();
        let n = models::register(store.as_ref(), "m", &pid, None)
            .await
            .unwrap();
        models::promote(store.as_ref(), "m", n, models::ModelStage::Production)
            .await
            .unwrap();
        n
    }

    fn baseline(extra: Value) -> Value {
        let mut g = json!({ "metric": "f1", "baseline": "m" });
        for (k, v) in extra.as_object().unwrap() {
            g[k] = v.clone();
        }
        g
    }

    #[test]
    fn baseline_gate_check_direction_tolerance_nan() {
        let g = |metric: &str, tol: Option<f64>| Gate {
            metric: metric.into(),
            min: None,
            max: None,
            baseline: Some("m".into()),
            max_regression: tol,
            on_fail: OnFail::Skip,
        };
        // higher is better
        assert!(g("f1", None).check(0.8, Some((1, 0.8))).is_ok()); // tie
        assert!(g("f1", None).check(0.9, Some((1, 0.8))).is_ok());
        let e = g("f1", None).check(0.7, Some((3, 0.8))).unwrap_err();
        assert!(e.contains("production version 3 of `m`"), "{e}");
        assert!(g("f1", Some(0.25)).check(0.7, Some((1, 0.8))).is_ok());
        // lower is better
        assert!(g("rmse", None).check(1.0, Some((1, 1.0))).is_ok());
        assert!(g("rmse", None).check(0.5, Some((1, 1.0))).is_ok());
        assert!(g("rmse", None).check(1.5, Some((1, 1.0))).is_err());
        assert!(g("mae", Some(0.5)).check(1.5, Some((1, 1.0))).is_ok());
        assert!(g("mae", Some(0.25)).check(1.5, Some((1, 1.0))).is_err());
        // no production passes; NaN never does
        assert!(g("f1", None).check(0.1, None).is_ok());
        assert!(g("f1", None).check(f64::NAN, None).is_err());
        assert!(g("f1", None).check(f64::NAN, Some((1, 0.8))).is_err());
        // min/max stay combinable
        let mut both = g("f1", None);
        both.min = Some(0.95);
        assert!(
            both.check(0.9, Some((1, 0.8)))
                .unwrap_err()
                .contains("< min")
        );
    }

    #[test]
    fn baseline_gate_validation_and_cache_policy_default() {
        let b = Evaluate::classification(registry(false));
        let ok = |v: Value| b.validate_config(&json!({ "gate": v })).is_ok();
        assert!(ok(json!({ "metric": "f1", "baseline": "m" })));
        assert!(ok(
            json!({ "metric": "f1", "baseline": "m", "max_regression": 0.1, "min": 0.5 })
        ));
        assert!(!ok(
            json!({ "metric": "f1", "min": 0.5, "max_regression": 0.1 })
        ));
        assert!(!ok(
            json!({ "metric": "f1", "baseline": "m", "max_regression": -0.1 })
        ));
        assert!(!ok(json!({ "metric": "f1", "baseline": "Bad Name" })));
        assert!(!ok(
            json!({ "metric": "f1", "baseline": "m", "max_regression": null, "bogus": 1 })
        ));
    }

    #[tokio::test]
    async fn baseline_absent_keeps_default_cache_policy() {
        let store = Arc::new(MemoryStore::new());
        let b = Evaluate::classification(registry(false));
        for cfg in [json!({}), json!({ "gate": { "metric": "f1", "min": 0.5 } })] {
            let wd = tempfile::tempdir().unwrap();
            let (c, _x) = ctx(&store, wd.path().to_path_buf(), cfg);
            assert_eq!(b.cache_policy(&c).await.unwrap(), CachePolicy::default());
        }
        // no gate field changes: ids of existing metrics stay as they were
        let g = Gate {
            metric: "f1".into(),
            min: Some(0.5),
            max: None,
            baseline: None,
            max_regression: None,
            on_fail: OnFail::Skip,
        };
        assert_eq!(
            g.to_json(true).unwrap(),
            json!({ "metric": "f1", "min": 0.5, "on_fail": "skip", "passed": true })
        );
    }

    #[tokio::test]
    async fn baseline_gate_verdicts_in_runtime() {
        let store = Arc::new(MemoryStore::new());
        // no production yet: passes
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Succeeded);

        // production f1 = 0.9 > candidate 0.8: skipped, reason names the version
        register_prod(&store, "a", Some(json!({ "f1": 0.9 }))).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Skipped);
        let r = s.nodes["eval"].reason.clone().unwrap();
        assert!(r.contains("production version 1 of `m`"), "{r}");
        // tolerance lets it through; on_fail: fail fails the node
        let s = gate_run_in(&store, baseline(json!({ "max_regression": 0.25 }))).await;
        assert_eq!(s.nodes["eval"].status, Status::Succeeded);
        let s = gate_run_in(&store, baseline(json!({ "on_fail": "fail" }))).await;
        assert_eq!(s.nodes["eval"].status, Status::Failed);

        // tie passes
        register_prod(&store, "b", Some(json!({ "f1": 0.8 }))).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Succeeded);

        // production without metrics, or without this metric: runtime error
        register_prod(&store, "c", None).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Failed);
        let e = format!("{:?}", s.nodes["eval"].error);
        assert!(
            e.contains("production version 3 of `m` has no metrics/f1"),
            "{e}"
        );
        register_prod(&store, "d", Some(json!({ "rmse": 1.0 }))).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Failed);

        // a metrics parent without metrics.json gets the same guided error, not an OS one
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("report.json");
        std::fs::write(&path, "{}").unwrap();
        let mid = store
            .put(
                Manifest::new(ArtifactKind::Metrics, "json"),
                PayloadSource::File(&path),
            )
            .await
            .unwrap();
        let pid = store
            .put(
                Manifest::new(ArtifactKind::Package, "dir").with_parents([mid]),
                PayloadSource::Bytes(b"e"),
            )
            .await
            .unwrap();
        let n = models::register(store.as_ref(), "m", &pid, None)
            .await
            .unwrap();
        models::promote(store.as_ref(), "m", n, models::ModelStage::Production)
            .await
            .unwrap();
        let s = gate_run_in(&store, baseline(json!({}))).await;
        let e = format!("{:?}", s.nodes["eval"].error);
        assert!(
            e.contains(&format!("production version {n} of `m` has no metrics/f1")),
            "{e}"
        );
    }

    #[tokio::test]
    async fn baseline_gate_reads_metrics_of_a_package_with_a_profile() {
        let store = Arc::new(MemoryStore::new());
        let mut parents = Vec::new();
        // the profile comes first: `baseline_value` must skip it
        for (manifest, content) in [
            (
                Manifest::new(ArtifactKind::Blob, "json")
                    .with_metadata_entry("role", json!("profile")),
                "{}",
            ),
            (
                Manifest::new(ArtifactKind::Metrics, "json"),
                r#"{"f1":0.9}"#,
            ),
        ] {
            let files = std::collections::BTreeMap::from([(
                mallops_core::RelPath::parse(METRICS_FILE).unwrap(),
                content.as_bytes(),
            )]);
            let id = store.put(manifest, PayloadSource::Files(files)).await;
            parents.push(id.unwrap());
        }
        let package = store
            .put(
                Manifest::new(ArtifactKind::Package, "dir").with_parents(parents),
                PayloadSource::Bytes(b"p"),
            )
            .await
            .unwrap();
        let n = models::register(store.as_ref(), "m", &package, None)
            .await
            .unwrap();
        models::promote(store.as_ref(), "m", n, models::ModelStage::Production)
            .await
            .unwrap();

        // candidate f1 0.8 < production 0.9: the baseline was read from the metrics
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Skipped, "{:?}", s.nodes);
        let r = s.nodes["eval"].reason.clone().unwrap();
        assert!(r.contains("production version 1 of `m`"), "{r}");
    }

    #[tokio::test]
    async fn baseline_gate_picks_the_metrics_of_its_node() {
        /// Production package of 0.3 with these metrics. It has no parents, as after `mallops gc`.
        async fn promote(store: &Arc<MemoryStore>, metrics: &[(&str, f64)]) {
            let mut files = BTreeMap::new();
            let mut add = |path: String, doc: Value| {
                files.insert(RelPath::parse(&path).unwrap(), doc.to_string().into_bytes());
            };
            let mut entries = json!({});
            for (i, (name, f1)) in metrics.iter().enumerate() {
                entries[name] = json!({ "path": format!("metrics/00{i}") });
                add(format!("metrics/00{i}/{METRICS_FILE}"), json!({ "f1": f1 }));
            }
            add("package.json".into(), json!({ "metrics": entries }));
            let files = files.iter().map(|(k, v)| (k.clone(), v.as_slice()));
            let m = Manifest::new(ArtifactKind::Package, "dir").with_flavor(crate::GRAPH_FLAVOR);
            let pid = store.put(m, PayloadSource::Files(files.collect())).await;
            let n = models::register(store.as_ref(), "m", &pid.unwrap(), None)
                .await
                .unwrap();
            models::promote(store.as_ref(), "m", n, models::ModelStage::Production)
                .await
                .unwrap();
        }

        // candidate f1 0.8 < 0.9 of `eval.metrics`
        let store = Arc::new(MemoryStore::new());
        promote(&store, &[("a.metrics", 0.1), ("eval.metrics", 0.9)]).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Skipped, "{:?}", s.nodes);
        let r = s.nodes["eval"].reason.clone().unwrap();
        assert!(r.contains("(0.9,"), "{r}");

        // the only entry, whatever its name
        promote(&store, &[("a.metrics", 0.95)]).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        let r = s.nodes["eval"].reason.clone().unwrap();
        assert!(r.contains("(0.95,"), "{r}");

        promote(&store, &[("a.metrics", 0.1), ("b.metrics", 0.2)]).await;
        let s = gate_run_in(&store, baseline(json!({}))).await;
        assert_eq!(s.nodes["eval"].status, Status::Failed);
        let e = format!("{:?}", s.nodes["eval"].error);
        assert!(
            e.contains(
                "no metrics entry `eval.metrics` in the package (entries: a.metrics, b.metrics)"
            ),
            "{e}"
        );

        // the node is part of the cache key
        let b = Evaluate::classification(registry(false));
        let mut keys = Vec::new();
        for node in ["eval_a", "eval_b"] {
            let wd = tempfile::tempdir().unwrap();
            let cfg = json!({ "gate": baseline(json!({})) });
            let (c, _x) = ctx(&store, wd.path().to_path_buf(), cfg);
            keys.push(b.cache_policy(&c.with_node_id(node)).await.unwrap());
        }
        assert_ne!(keys[0], keys[1]);
    }

    #[tokio::test]
    async fn baseline_gate_cache_follows_production_not_verdict() {
        let store = Arc::new(MemoryStore::new());
        let g = baseline(json!({}));
        let s1 = gate_run_in(&store, g.clone()).await;
        assert!(!s1.nodes["eval"].cached);
        let id = s1.nodes["eval"].outputs["metrics"];
        let s2 = gate_run_in(&store, g.clone()).await;
        assert!(s2.nodes["eval"].cached);

        // promoting another version reruns evaluate; the verdict is unchanged, so is the id
        register_prod(&store, "a", Some(json!({ "f1": 0.5 }))).await;
        let s3 = gate_run_in(&store, g.clone()).await;
        assert!(!s3.nodes["eval"].cached);
        assert_eq!(s3.nodes["eval"].outputs["metrics"], id);
        register_prod(&store, "b", Some(json!({ "f1": 0.6 }))).await;
        let s4 = gate_run_in(&store, g).await;
        assert!(!s4.nodes["eval"].cached);
        assert_eq!(s4.nodes["eval"].outputs["metrics"], id);
    }

    #[tokio::test]
    async fn evaluate_cancelled_before_run() {
        let store = Arc::new(MemoryStore::new());
        let inputs = stage(&store, &cls_batch(), Some("y")).await;
        let wd = tempfile::tempdir().unwrap();
        let (ctx, cancel) = ctx(&store, wd.path().to_path_buf(), json!({}));
        cancel.cancel();
        let e = Evaluate::classification(registry(false))
            .run(&ctx, inputs)
            .await;
        assert!(matches!(e, Err(Error::Cancelled)));
    }

    #[tokio::test]
    async fn evaluate_unknown_flavor_is_config_error() {
        let b = Evaluate::classification(Arc::new(PredictorRegistry::new()));
        let e = run_with(&b, &cls_batch(), Some("y"), json!({})).await;
        assert!(matches!(e, Err(Error::Config(m)) if m.contains("no predictor")));
    }

    // ---- Clustering evaluation ----

    fn cluster_batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])) as ArrayRef,
            ),
            ("p", Arc::new(Int64Array::from(vec![0, 0, 1, 2])) as _),
            (
                "species",
                Arc::new(StringArray::from(vec!["a", "a", "b", "b"])) as _,
            ),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn evaluate_clustering_metrics_and_feature_selection() {
        // Label column must not be sent to the predictor; io_schema.input selects the exact columns.
        let b = Evaluate::clustering(registry_with(false, Some(&["p", "x"])));
        let model = model_manifest().with_io_schema(json!({
            "input": [{ "name": "x", "type": "float64" }, { "name": "p", "type": "int64" }]
        }));
        let out = run_model(
            &b,
            model,
            &cluster_batch(),
            None,
            json!({ "label": "species" }),
        )
        .await
        .unwrap();
        let d = drafts(out);
        let m = metrics_of(&d);
        let raw: Value = serde_json::from_str(&metrics_raw(&d)).unwrap();
        assert_eq!(
            raw.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["completeness", "homogeneity", "v_measure"]
        );
        close(&m, "homogeneity", 1.0);
        close(&m, "completeness", 2.0 / 3.0);
        close(&m, "v_measure", 0.8);

        let man = &d.get(METRICS).unwrap().manifest;
        assert_eq!(man.kind, ArtifactKind::Metrics);
        assert_eq!(man.format, "json");
        assert_eq!(man.metadata["task"], "clustering");
        assert_eq!(man.metadata["label"], "species");
        assert_eq!(man.metadata["rows"], 4);
        assert!(!man.metadata.contains_key("target"));
        assert!(!man.metadata.contains_key("positive"));
        assert!(!man.metadata.contains_key("gate"));

        // Without io_schema.input, every column except `with.label` is sent.
        run_with(&b, &cluster_batch(), None, json!({ "label": "species" }))
            .await
            .unwrap();

        // Int and bool label columns are also accepted.
        let bool_batch = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Int64Array::from(vec![10, 10, 20, 20])) as ArrayRef,
            ),
            (
                "lbl",
                Arc::new(BooleanArray::from(vec![false, false, true, true])) as _,
            ),
        ])
        .unwrap();
        let b_plain = Evaluate::clustering(registry(false));
        let m = metrics_of(&drafts(
            run_with(&b_plain, &bool_batch, None, json!({ "label": "lbl" }))
                .await
                .unwrap(),
        ));
        close(&m, "v_measure", 1.0);
    }

    #[test]
    fn evaluate_clustering_config_validation() {
        let c = Evaluate::clustering(registry(false));
        let cls = Evaluate::classification(registry(false));
        let reg = Evaluate::regression(registry(false));
        let ok = |blk: &Evaluate, v: Value| blk.validate_config(&v).is_ok();

        assert!(ok(&c, json!({ "label": "species" })));
        for metric in ["homogeneity", "completeness", "v_measure"] {
            assert!(ok(
                &c,
                json!({ "label": "species", "gate": { "metric": metric, "min": 0.5 } })
            ));
        }
        // label is required and non-empty
        assert!(!ok(&c, json!({})));
        assert!(!ok(&c, json!({ "label": "" })));
        // target, positive, unknown fields and secrets are rejected
        assert!(!ok(&c, json!({ "label": "species", "target": "y" })));
        assert!(!ok(&c, json!({ "label": "species", "positive": 1 })));
        assert!(!ok(&c, json!({ "label": "species", "bogus": 1 })));
        assert!(!ok(&c, json!({ "label": "${secret:L}" })));
        // non-clustering gate metrics are rejected
        assert!(!ok(
            &c,
            json!({ "label": "species", "gate": { "metric": "f1", "min": 0.5 } })
        ));
        assert!(!ok(
            &c,
            json!({ "label": "species", "gate": { "metric": "rmse", "max": 1.0 } })
        ));
        // `label` is rejected on classification and regression
        assert!(!ok(&cls, json!({ "label": "species" })));
        assert!(!ok(&reg, json!({ "label": "species" })));
    }

    #[tokio::test]
    async fn evaluate_clustering_rejects_bad_predictions_and_labels() {
        let b = Evaluate::clustering(registry(false));

        // Missing label in config -> Error::Config
        let e = run_with(&b, &cluster_batch(), None, json!({})).await;
        assert!(matches!(e, Err(Error::Config(_))), "{e:?}");

        // Missing label column in test parquet -> Error::Runtime
        let e = run_with(&b, &cluster_batch(), None, json!({ "label": "nope" })).await;
        assert!(matches!(e, Err(Error::Runtime(m)) if m.contains("`nope` not found")));

        // Float label column -> Error::Runtime
        let float_lbl = RecordBatch::try_from_iter([
            ("p", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
            ("lbl", Arc::new(Float64Array::from(vec![0.0, 1.0])) as _),
        ])
        .unwrap();
        let e = run_with(&b, &float_lbl, None, json!({ "label": "lbl" })).await;
        assert!(matches!(e, Err(Error::Runtime(_))), "{e:?}");

        // Non-integer predictions (float, string, bool) -> clear Error::Runtime
        let float_pred = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Float64Array::from(vec![0.0, 1.5])) as ArrayRef,
            ),
            ("lbl", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let e = run_with(&b, &float_pred, None, json!({ "label": "lbl" })).await;
        assert!(
            matches!(&e, Err(Error::Runtime(m)) if m.contains("integer cluster id")),
            "{e:?}"
        );

        let str_pred = RecordBatch::try_from_iter([
            ("p", Arc::new(StringArray::from(vec!["0", "1"])) as ArrayRef),
            ("lbl", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let e = run_with(&b, &str_pred, None, json!({ "label": "lbl" })).await;
        assert!(
            matches!(&e, Err(Error::Runtime(m)) if m.contains("integer cluster id")),
            "{e:?}"
        );

        let bool_pred = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef,
            ),
            ("lbl", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let e = run_with(&b, &bool_pred, None, json!({ "label": "lbl" })).await;
        assert!(
            matches!(&e, Err(Error::Runtime(m)) if m.contains("integer cluster id")),
            "{e:?}"
        );
    }

    #[tokio::test]
    async fn evaluate_clustering_gate_pass_skip_and_fail() {
        let b = Evaluate::clustering(registry(false));

        // v_measure = 0.8 -> passes min 0.7
        let out = run_with(
            &b,
            &cluster_batch(),
            None,
            json!({ "label": "species", "gate": { "metric": "v_measure", "min": 0.7 } }),
        )
        .await
        .unwrap();
        let d = drafts(out);
        assert_eq!(
            d.get(METRICS).unwrap().manifest.metadata["gate"]["passed"],
            true
        );

        // v_measure = 0.8 < min 0.9 -> default on_fail = skip, keeps metrics draft
        let out = run_with(
            &b,
            &cluster_batch(),
            None,
            json!({ "label": "species", "gate": { "metric": "v_measure", "min": 0.9 } }),
        )
        .await
        .unwrap();
        let BlockOutcome::Skipped { reason, outputs } = out else {
            panic!("expected Skipped, got {out:?}");
        };
        assert_eq!(reason, "gate failed: v_measure = 0.8 < min 0.9");
        assert_eq!(
            outputs.get(METRICS).unwrap().manifest.metadata["gate"]["passed"],
            false
        );

        // on_fail = fail -> Error::Block
        let e = run_with(
            &b,
            &cluster_batch(),
            None,
            json!({
                "label": "species",
                "gate": { "metric": "completeness", "min": 0.9, "on_fail": "fail" }
            }),
        )
        .await;
        assert!(
            matches!(&e, Err(Error::Block { id, .. }) if id == "std/evaluate.clustering"),
            "{e:?}"
        );
    }

    // ---- AC4: a real trained model, scored through the real predictor ----

    #[cfg(all(feature = "train-smartcore", feature = "predict-smartcore"))]
    #[tokio::test]
    async fn evaluate_with_smartcore_predictor() {
        use crate::train::smartcore::tests::{
            run_block, separable_logistic_batch_int64, store_features,
        };

        let store = Arc::new(MemoryStore::new());
        let batch = separable_logistic_batch_int64();
        let train_in = store_features(&store, &batch, Some("y")).await;
        // A binary native classifier also emits `probability`: `roc_auc` is computed and gateable.
        for (algorithm, gate) in [
            ("logistic_regression", "accuracy"),
            ("decision_tree_classifier", "roc_auc"),
        ] {
            let (_w, trained) = run_block(&store, &train_in, json!({ "algorithm": algorithm }))
                .await
                .unwrap();
            let d = trained.get("model").unwrap();
            let mid = store
                .put(d.manifest.clone(), d.payload.as_source())
                .await
                .unwrap();
            let model = Artifact::new(mid, d.manifest.clone());
            // same data as the held-out set: the problem is separable, so the fit is near perfect
            let test = train_in.get("train").unwrap().clone();
            let inputs = Inputs::new().with(MODEL, model).with(TEST, test);

            let mut preds = PredictorRegistry::new();
            crate::predictor::register_std_predictors(&mut preds).unwrap();
            let b = Evaluate::classification(Arc::new(preds));
            let wd = tempfile::tempdir().unwrap();
            let (ctx, _c) = ctx(
                &store,
                wd.path().to_path_buf(),
                json!({ "gate": { "metric": gate, "min": 0.9 } }),
            );
            let out = drafts(b.run(&ctx, inputs).await.unwrap());
            let m = metrics_of(&out);
            assert!(m["accuracy"] >= 0.9, "{algorithm}: {m:?}");
            assert!(m["roc_auc"] >= 0.95, "{algorithm}: {m:?}");
            assert_eq!(out.get(METRICS).unwrap().manifest.metadata["positive"], 1);
        }
    }

    #[cfg(all(feature = "train-smartcore", feature = "predict-smartcore"))]
    #[tokio::test]
    async fn evaluate_multiclass_with_smartcore_predictor() {
        use crate::train::smartcore::tests::{
            run_block, separable_multiclass_batch_string, store_features,
        };

        let store = Arc::new(MemoryStore::new());
        let batch = separable_multiclass_batch_string();
        let train_in = store_features(&store, &batch, Some("y")).await;
        let (_w, trained) = run_block(
            &store,
            &train_in,
            json!({ "algorithm": "logistic_regression" }),
        )
        .await
        .unwrap();
        let d = trained.get("model").unwrap();
        let mid = store
            .put(d.manifest.clone(), d.payload.as_source())
            .await
            .unwrap();
        let model = Artifact::new(mid, d.manifest.clone());
        let test = train_in.get("train").unwrap().clone();
        let inputs = Inputs::new().with(MODEL, model).with(TEST, test);

        let mut preds = PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut preds).unwrap();
        let b = Evaluate::classification(Arc::new(preds));
        let wd = tempfile::tempdir().unwrap();
        let (ctx, _c) = ctx(
            &store,
            wd.path().to_path_buf(),
            json!({ "gate": { "metric": "f1", "min": 0.9 } }),
        );
        let out = drafts(b.run(&ctx, inputs).await.unwrap());
        let m = metrics_of(&out);
        assert!((0.9..=1.0).contains(&m["accuracy"]), "{m:?}");
        assert!((0.9..=1.0).contains(&m["precision"]), "{m:?}");
        assert!((0.9..=1.0).contains(&m["recall"]), "{m:?}");
        assert!((0.9..=1.0).contains(&m["f1"]), "{m:?}");
        assert!(
            !m.contains_key("roc_auc"),
            "multiclass has no roc_auc: {m:?}"
        );
    }

    /// AC3: k-means trained on unlabeled features, scored against a label column the model never sees.
    #[cfg(all(feature = "train-smartcore", feature = "predict-smartcore"))]
    #[tokio::test]
    async fn evaluate_clustering_with_smartcore_kmeans() {
        use crate::train::smartcore::tests::{run_block, store_features};

        // three well separated blobs of four points
        let x1: Vec<f64> = [0.0, 10.0, 20.0]
            .iter()
            .flat_map(|c| [0.0, 0.2, 0.1, 0.3].map(|d| c + d))
            .collect();
        let x2: Vec<f64> = [0.0, 10.0, 0.0]
            .iter()
            .flat_map(|c| [0.1, 0.0, 0.3, 0.2].map(|d| c + d))
            .collect();
        let labels: Vec<&str> = ["a", "b", "c"].iter().flat_map(|l| [*l; 4]).collect();
        let train = RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1.clone())) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2.clone())) as _),
        ])
        .unwrap();
        let test = RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2)) as _),
            ("species", Arc::new(StringArray::from(labels)) as _),
        ])
        .unwrap();

        let store = Arc::new(MemoryStore::new());
        let train_in = store_features(&store, &train, None).await;
        let (_w, trained) = run_block(
            &store,
            &train_in,
            json!({ "algorithm": "kmeans", "seed": 7, "hyperparameters": { "k": 3 } }),
        )
        .await
        .unwrap();
        let d = trained.get("model").unwrap();
        assert!(!d.manifest.metadata.contains_key("target"));
        let mid = store
            .put(d.manifest.clone(), d.payload.as_source())
            .await
            .unwrap();
        let model = Artifact::new(mid, d.manifest.clone());
        let test_art = store_features(&store, &test, None)
            .await
            .get("train")
            .unwrap()
            .clone();

        let mut preds = PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut preds).unwrap();
        let b = Evaluate::clustering(Arc::new(preds));
        let run = |config: Value| {
            let inputs = Inputs::new()
                .with(MODEL, model.clone())
                .with(TEST, test_art.clone());
            let store = Arc::clone(&store);
            let b = &b;
            async move {
                let wd = tempfile::tempdir().unwrap().keep();
                let (ctx, _c) = ctx(&store, wd, config);
                b.run(&ctx, inputs).await.unwrap()
            }
        };

        let out = drafts(run(json!({ "label": "species" })).await);
        let m = metrics_of(&out);
        // perfect clusters score 1 whatever ids k-means gave them
        close(&m, "homogeneity", 1.0);
        close(&m, "completeness", 1.0);
        close(&m, "v_measure", 1.0);
        let man = &out.get(METRICS).unwrap().manifest;
        assert_eq!(man.kind, ArtifactKind::Metrics);
        assert_eq!(man.metadata["task"], "clustering");
        assert_eq!(man.metadata["label"], "species");
        assert_eq!(man.metadata["rows"], 12);
        assert!(!man.metadata.contains_key("gate"));

        let out = drafts(
            run(json!({ "label": "species", "gate": { "metric": "v_measure", "min": 0.9 } })).await,
        );
        assert_eq!(
            out.get(METRICS).unwrap().manifest.metadata["gate"]["passed"],
            true
        );
    }

    // ---- Predictions output (0.2.0) ----

    fn predictions_batch(d: &OutputDrafts) -> RecordBatch {
        let DraftPayload::File(p) = &d.get(PREDICTIONS).unwrap().payload else {
            panic!("expected a file payload for predictions");
        };
        assert_eq!(p.file_name().unwrap(), DATA_FILE);
        read_parquet_batch(p, &CancelSource::new().token()).unwrap()
    }

    fn col_names(b: &RecordBatch) -> Vec<&str> {
        b.schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect()
    }

    #[tokio::test]
    async fn evaluate_predictions_types_values_and_order() {
        // Classification (int64) with probability + extra predictor keys that must never appear.
        let cls_i64 = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Int64Array::from(vec![1, 0, 1, 0])) as ArrayRef,
            ),
            (
                "q",
                Arc::new(Float64Array::from(vec![0.8, 0.2, 0.9, 0.1])) as _,
            ),
            ("extra", Arc::new(Int64Array::from(vec![1, 1, 1, 1])) as _),
            ("y", Arc::new(Int64Array::from(vec![1, 0, 0, 1])) as _),
        ])
        .unwrap();
        let cls = Evaluate::classification(registry(false));
        let d = drafts(
            run_with(&cls, &cls_i64, Some("y"), json!({}))
                .await
                .unwrap(),
        );
        let man = &d.get(PREDICTIONS).unwrap().manifest;
        assert_eq!(
            (man.kind, man.format.as_str(), man.flavor.as_deref()),
            (ArtifactKind::Dataset, "parquet", None)
        );
        assert_eq!(man.metadata["role"], "predictions");
        assert_eq!(man.metadata["rows"], 4);
        let out = predictions_batch(&d);
        assert_eq!(col_names(&out), [PREDICTION, PROBABILITY]);
        assert_eq!(out.column(0).as_ref(), &Int64Array::from(vec![1, 0, 1, 0]));
        assert_eq!(
            out.column(1).as_ref(),
            &Float64Array::from(vec![0.8, 0.2, 0.9, 0.1])
        );

        // Classification (bool) without probability.
        let cls_bool = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(BooleanArray::from(vec![true, true, false])) as _,
            ),
        ])
        .unwrap();
        let d = drafts(
            run_with(&cls, &cls_bool, Some("y"), json!({}))
                .await
                .unwrap(),
        );
        let out = predictions_batch(&d);
        assert_eq!(col_names(&out), [PREDICTION]);
        assert_eq!(
            out.column(0).as_ref(),
            &BooleanArray::from(vec![true, false, true])
        );
        assert_eq!(d.get(PREDICTIONS).unwrap().manifest.metadata["rows"], 3);

        // Classification (string) without probability.
        let cls_str = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(StringArray::from(vec!["cat", "dog", "bird"])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(StringArray::from(vec!["dog", "dog", "cat"])) as _,
            ),
        ])
        .unwrap();
        let d = drafts(
            run_with(&cls, &cls_str, Some("y"), json!({}))
                .await
                .unwrap(),
        );
        let out = predictions_batch(&d);
        assert_eq!(col_names(&out), [PREDICTION]);
        assert_eq!(
            out.column(0).as_ref(),
            &StringArray::from(vec!["cat", "dog", "bird"])
        );

        // Regression (float64) without probability.
        let reg = Evaluate::regression(registry(false));
        let reg_in = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Float64Array::from(vec![3.5, 1.0, 2.25])) as ArrayRef,
            ),
            ("y", Arc::new(Float64Array::from(vec![3.0, 1.0, 2.0])) as _),
        ])
        .unwrap();
        let d = drafts(run_with(&reg, &reg_in, Some("y"), json!({})).await.unwrap());
        let man = &d.get(PREDICTIONS).unwrap().manifest;
        assert_eq!(man.metadata["role"], "predictions");
        assert_eq!(man.metadata["rows"], 3);
        let out = predictions_batch(&d);
        assert_eq!(col_names(&out), [PREDICTION]);
        assert_eq!(
            out.column(0).as_ref(),
            &Float64Array::from(vec![3.5, 1.0, 2.25])
        );

        // Clustering (int64) without probability.
        let clu = Evaluate::clustering(registry(false));
        let clu_in = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Int64Array::from(vec![2, 0, 1, 2])) as ArrayRef,
            ),
            (
                "species",
                Arc::new(StringArray::from(vec!["a", "b", "c", "a"])) as _,
            ),
        ])
        .unwrap();
        let d = drafts(
            run_with(&clu, &clu_in, None, json!({ "label": "species" }))
                .await
                .unwrap(),
        );
        let man = &d.get(PREDICTIONS).unwrap().manifest;
        assert_eq!(man.metadata["role"], "predictions");
        assert_eq!(man.metadata["rows"], 4);
        let out = predictions_batch(&d);
        assert_eq!(col_names(&out), [PREDICTION]);
        assert_eq!(out.column(0).as_ref(), &Int64Array::from(vec![2, 0, 1, 2]));
    }

    #[tokio::test]
    async fn evaluate_predictions_wrong_type_omits_value() {
        let cls = Evaluate::classification(registry(false));
        // int64 target, string prediction
        let bad_i64 = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(StringArray::from(vec!["secret_a", "secret_b"])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let e = run_with(&cls, &bad_i64, Some("y"), json!({}))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(matches!(e, Error::Runtime(_)), "{msg}");
        assert!(msg.contains("0") && msg.contains("int64"), "{msg}");
        assert!(!msg.contains("secret_a"), "{msg}");

        // int64 target, null at row 1
        let null_at_1 = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(Int64Array::from(vec![Some(0), None])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let e = run_with(&cls, &null_at_1, Some("y"), json!({}))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(matches!(e, Error::Runtime(_)), "{msg}");
        assert!(msg.contains("1") && msg.contains("int64"), "{msg}");
        assert!(!msg.contains("null"), "{msg}");

        // bool target, int64 prediction
        let bad_bool = RecordBatch::try_from_iter([
            ("p", Arc::new(Int64Array::from(vec![99, 100])) as ArrayRef),
            ("y", Arc::new(BooleanArray::from(vec![false, true])) as _),
        ])
        .unwrap();
        let e = run_with(&cls, &bad_bool, Some("y"), json!({}))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(matches!(e, Error::Runtime(_)), "{msg}");
        assert!(msg.contains("0") && msg.contains("bool"), "{msg}");
        assert!(!msg.contains("99"), "{msg}");

        // string target, bool prediction
        let bad_str = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
            ),
            ("y", Arc::new(StringArray::from(vec!["a", "b"])) as _),
        ])
        .unwrap();
        let e = run_with(&cls, &bad_str, Some("y"), json!({}))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(matches!(e, Error::Runtime(_)), "{msg}");
        assert!(msg.contains("0") && msg.contains("string"), "{msg}");
        assert!(!msg.contains("true"), "{msg}");

        // regression, string prediction
        let reg = Evaluate::regression(registry(false));
        let bad_reg = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(StringArray::from(vec!["secret_reg", "other"])) as ArrayRef,
            ),
            ("y", Arc::new(Float64Array::from(vec![1.0, 2.0])) as _),
        ])
        .unwrap();
        let e = run_with(&reg, &bad_reg, Some("y"), json!({}))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(matches!(e, Error::Runtime(_)), "{msg}");
        assert!(msg.contains("0") && msg.contains("float64"), "{msg}");
        assert!(!msg.contains("secret_reg"), "{msg}");

        // clustering, string prediction
        let clu = Evaluate::clustering(registry(false));
        let bad_clu = RecordBatch::try_from_iter([
            (
                "p",
                Arc::new(StringArray::from(vec!["secret_clu", "other"])) as ArrayRef,
            ),
            ("lbl", Arc::new(Int64Array::from(vec![0, 1])) as _),
        ])
        .unwrap();
        let e = run_with(&clu, &bad_clu, None, json!({ "label": "lbl" }))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(matches!(e, Error::Runtime(_)), "{msg}");
        assert!(msg.contains("0") && msg.contains("int64"), "{msg}");
        assert!(!msg.contains("secret_clu"), "{msg}");
    }

    async fn pred_consumer_run(
        store: &Arc<MemoryStore>,
        eval: Arc<dyn Block>,
        with: Value,
        connect_predictions: bool,
    ) -> mallops_core::RunSummary {
        let mut reg = BlockRegistry::new();
        let src = |id: &'static str, kind, fmt: Option<&'static str>, batch| {
            let mut port = Port::new("out", kind);
            if let Some(f) = fmt {
                port = port.with_format(f);
            }
            Arc::new(Src {
                spec: BlockSpec::new(id, "1", Stage::Preprocess).with_output(port),
                batch,
            })
        };
        reg.register(src("t/model", ArtifactKind::Model, None, None))
            .unwrap();
        reg.register(src(
            "t/test",
            ArtifactKind::Features,
            Some("parquet"),
            Some(cls_batch()),
        ))
        .unwrap();
        reg.register(eval).unwrap();
        reg.register(Arc::new(Down(
            BlockSpec::new("t/down", "1", Stage::Monitor)
                .with_input(Port::new("data", ArtifactKind::Dataset).with_format("parquet"))
                .with_output(Port::new("out", ArtifactKind::Blob)),
        )))
        .unwrap();
        let mut b = PipelineBuilder::new("pred");
        b.block("src_model", "t/model".parse().unwrap());
        b.block("src_test", "t/test".parse().unwrap());
        b.block("eval", "std/evaluate.classification".parse().unwrap())
            .input("model", "src_model.out")
            .input("test", "src_test.out")
            .with(with);
        if connect_predictions {
            b.block("down", "t/down".parse().unwrap())
                .input("data", "eval.predictions");
        }
        let p = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&p).await.unwrap()
    }

    #[tokio::test]
    async fn evaluate_gate_skip_saves_predictions_and_skips_consumer() {
        let store = Arc::new(MemoryStore::new());
        let eval = || Arc::new(Evaluate::classification(registry(false))) as Arc<dyn Block>;

        // on_fail: skip -> predictions artifact is saved, consumer is skipped
        let s = pred_consumer_run(
            &store,
            eval(),
            json!({ "gate": { "metric": "f1", "min": 0.9 } }),
            true,
        )
        .await;
        assert!(s.is_success());
        assert_eq!(s.nodes["eval"].status, Status::Skipped);
        assert_eq!(s.nodes["down"].status, Status::Skipped);
        let id = s.nodes["eval"].outputs[PREDICTIONS];
        let a = store.get(&id).await.unwrap().unwrap();
        assert_eq!(a.manifest().metadata["role"], "predictions");
        assert_eq!(a.manifest().metadata["rows"], 4);
        let wd = tempfile::tempdir().unwrap();
        let dir = store.fetch(&id, &wd.path().join("p")).await.unwrap();
        let out = read_parquet_batch(&dir.join(DATA_FILE), &CancelSource::new().token()).unwrap();
        assert_eq!(col_names(&out), [PREDICTION, PROBABILITY]);
        assert_eq!(out.column(0).as_ref(), &Int64Array::from(vec![0, 1, 1, 1]));

        // on_fail: fail -> nothing committed, consumer cancelled
        let s = pred_consumer_run(
            &store,
            eval(),
            json!({ "gate": { "metric": "f1", "min": 0.9, "on_fail": "fail" } }),
            true,
        )
        .await;
        assert!(!s.is_success());
        assert_eq!(s.nodes["eval"].status, Status::Failed);
        assert!(s.nodes["eval"].outputs.is_empty());
        assert_eq!(s.nodes["down"].status, Status::Cancelled);
    }

    struct OldEvaluate(BlockSpec);

    impl Block for OldEvaluate {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async {
                let d = OutputDraft::new(
                    Manifest::new(ArtifactKind::Metrics, "json"),
                    DraftPayload::Bytes(b"{}".to_vec()),
                );
                Ok(BlockOutcome::Produced(OutputDrafts::new().with(METRICS, d)))
            })
        }
    }

    #[tokio::test]
    async fn evaluate_reruns_over_a_cache_entry_of_0_1_0() {
        let old = || {
            let spec = BlockSpec::new("std/evaluate.classification", "0.1.0", Stage::Evaluate)
                .with_input(Port::new(MODEL, ArtifactKind::Model))
                .with_input(Port::new(TEST, ArtifactKind::Features).with_format("parquet"))
                .with_output(Port::new(METRICS, ArtifactKind::Metrics).with_format("json"));
            Arc::new(OldEvaluate(spec)) as Arc<dyn Block>
        };
        let store = Arc::new(MemoryStore::new());
        let cfg = json!({});
        let s = pred_consumer_run(&store, old(), cfg.clone(), false).await;
        assert!(s.is_success() && !s.nodes["eval"].outputs.contains_key(PREDICTIONS));
        let s = pred_consumer_run(&store, old(), cfg.clone(), false).await;
        assert!(s.nodes["eval"].cached, "the entry of 0.1.0 is in the cache");

        let new = || Arc::new(Evaluate::classification(registry(false))) as Arc<dyn Block>;
        let s = pred_consumer_run(&store, new(), cfg.clone(), true).await;
        assert!(s.is_success());
        assert!(
            s.nodes["src_model"].cached && s.nodes["src_test"].cached,
            "same inputs as the entry of 0.1.0"
        );
        assert!(!s.nodes["eval"].cached);
        assert!(s.nodes["eval"].outputs.contains_key(PREDICTIONS));
        assert_eq!(s.nodes["down"].status, Status::Succeeded);

        let s = pred_consumer_run(&store, new(), cfg, true).await;
        assert!(s.nodes["eval"].cached && s.nodes["eval"].outputs.contains_key(PREDICTIONS));
        assert_eq!(s.nodes["down"].status, Status::Succeeded);
    }
}
