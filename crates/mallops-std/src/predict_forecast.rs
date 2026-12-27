//! `std/predict.forecast`: recursive multi-step forecast with a package trained on `lag`, `window`
//! or `diff` features of the target.
//!
//! Inputs: `package` (from `std/package`, with the fitted transform) and `history` (a raw
//! `dataset`, parquet: the latest observations of every series, target included). At each of the
//! `with.horizon` steps the block appends one row per series (`order_by` + `with.step_size`, target
//! null) to the history, replays the package's transform on it (series steps read only past rows),
//! predicts the new rows in one `predict_batch` and writes the predictions as their target, so they
//! feed the next step. `order_by` and `group_by` come from the transform's series steps.
//!
//! Output `forecast`: a `dataset` (`format: parquet`, `data.parquet`) with metadata
//! `role: "forecast"`, `rows` and `horizon`, columns `[group_by…, order_by, step, prediction]`
//! sorted by series then `step` (`1..=horizon`).
//!
//! Rules: regression only (float64 target); the transform input must be only the target,
//! `order_by` and `group_by` (no exogenous regressors: their future values are unknown); every
//! series needs the rows the transform reads ([`FittedTransform::series_plan`]) without gaps in
//! `order_by`. `step_size`: an integer for an int64 `order_by`, `<n>d` for a date, `<n>{s,min,h,d}`
//! for a timestamp (no months or years: variable length).
//!
//! ponytail: the transform is replayed on the growing `history + forecasts` batch at every step,
//! O(horizon · (rows + horizon · series)) (quadratic in `horizon`, bounded by `MAX_HORIZON`); fine
//! for edge-sized histories, keep only the last `required_rows` per series if it gets slow.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchIterator, UInt64Array,
};
use arrow_cast::cast::{CastOptions, cast, cast_with_options};
use arrow_cast::display::array_value_to_string;
use arrow_ord::sort::{LexicographicalComparator, SortColumn, lexsort_to_indices};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::take::{take, take_record_batch};
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, Context, DraftPayload, Error, Inputs,
    Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::has_secret_ref;
use crate::ingest::{
    ColumnType, DATA_FILE, blocking, parse_config, read_parquet_batch, write_parquet,
};
use crate::package::Package;
use crate::predictor::{PredictInput, PredictorRegistry, parse_outputs, resolve_for_block};
use crate::preprocess::transform::FittedTransform;
use crate::rows::feature_rows;

const PACKAGE: &str = "package";
const HISTORY: &str = "history";
const FORECAST: &str = "forecast";
/// Reserved output column names.
const STEP: &str = "step";
const PREDICTION: &str = "prediction";
const DAY_MS: i64 = 86_400_000;
/// Upper bound on `with.horizon` (the recursive replay is quadratic in `horizon`).
const MAX_HORIZON: usize = 10_000;

/// `step_size`: a plain count (int64 `order_by`) or `n` units of `unit_ms` milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepSize {
    Count(i64),
    Span(i64, i64),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
struct Config {
    /// Steps to forecast after the end of every series.
    #[cfg_attr(feature = "schema", schemars(range(min = 1, max = MAX_HORIZON)))]
    horizon: usize,
    /// Distance between steps: an integer for an int64 `order_by`, or `<n><unit>` with unit
    /// `s`, `min`, `h` or `d` for a date (only `d`) or a timestamp, such as `30min`.
    #[cfg_attr(feature = "schema", schemars(schema_with = "step_size_schema"))]
    step_size: Value,
}

#[cfg(feature = "schema")]
fn step_size_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "anyOf": [{ "type": "integer", "minimum": 1 }, { "type": "string" }]
    })
}

impl Config {
    /// `(horizon, step_size)`. Checks the shape only: whether `step_size` fits `order_by` is known
    /// at run time.
    fn parse(config: &Value) -> Result<(usize, StepSize), Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in `std/predict.forecast` config".into(),
            ));
        }
        let raw: Self = parse_config(config)?;
        if !(1..=MAX_HORIZON).contains(&raw.horizon) {
            return Err(Error::Config(format!(
                "horizon must be between 1 and {MAX_HORIZON}"
            )));
        }
        let bad = || {
            Error::Config(format!(
                "step_size {}: expected an integer > 0 or `<n><unit>` with n > 0 and unit s, min, h or d",
                raw.step_size
            ))
        };
        let step_size = match &raw.step_size {
            Value::Number(n) => StepSize::Count(n.as_i64().filter(|&n| n > 0).ok_or_else(bad)?),
            Value::String(s) => {
                let (n, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(0));
                let n = n.parse::<i64>().ok().filter(|&n| n > 0).ok_or_else(bad)?;
                let unit_ms = match unit {
                    "s" => 1_000,
                    "min" => 60_000,
                    "h" => 3_600_000,
                    "d" => DAY_MS,
                    _ => return Err(bad()),
                };
                StepSize::Span(n, unit_ms)
            }
            _ => return Err(bad()),
        };
        Ok((raw.horizon, step_size))
    }
}

/// `step_size` in the unit of `order_by`: int64 value, days (date) or milliseconds (timestamp).
fn step_delta(step: StepSize, order_by: &str, ty: &DataType) -> Result<i64, Error> {
    match (ty, step) {
        (DataType::Int64, StepSize::Count(n)) | (DataType::Date32, StepSize::Span(n, DAY_MS)) => {
            Ok(n)
        }
        (DataType::Timestamp(TimeUnit::Millisecond, _), StepSize::Span(n, ms)) => n
            .checked_mul(ms)
            .ok_or_else(|| Error::Config("step_size overflows a timestamp".into())),
        _ => Err(Error::Config(format!(
            "step_size does not fit order_by `{order_by}` ({ty}): use an integer for int64, `<n>d` for date, `<n>{{s,min,h,d}}` for timestamp (other order_by types are not supported)"
        ))),
    }
}

/// `order_by` values as i64 in their own unit (days for a date); the type was checked by
/// [`step_delta`].
fn order_values(a: &ArrayRef) -> Result<Vec<i64>, Error> {
    let a = cast(a, &DataType::Int64).map_err(|e| Error::Runtime(format!("forecast: {e}")))?;
    Ok(a.as_primitive::<Int64Type>().values().to_vec())
}

/// Inverse of [`order_values`]; `None` when a date overflows.
fn order_array(ty: &DataType, values: &[i64]) -> Option<ArrayRef> {
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(&Int64Array::from(values.to_vec()), ty, &strict).ok()
}

/// `g=a, h=1` for row `row` of the `group` columns of `batch`, or `the series` without groups.
fn label(batch: &RecordBatch, group: &[usize], row: usize) -> String {
    if group.is_empty() {
        return "the series".into();
    }
    let parts: Vec<String> = group
        .iter()
        .map(|&c| {
            let v = array_value_to_string(batch.column(c), row).unwrap_or_default();
            format!("{}={v}", batch.schema().field(c).name())
        })
        .collect();
    format!("series {}", parts.join(", "))
}

/// `batch` with columns replaced.
fn replace(batch: &RecordBatch, cols: Vec<(usize, ArrayRef)>) -> Result<RecordBatch, Error> {
    let mut arrays = batch.columns().to_vec();
    for (i, a) in cols {
        arrays[i] = a;
    }
    RecordBatch::try_new(batch.schema(), arrays)
        .map_err(|e| Error::Runtime(format!("forecast: {e}")))
}

/// The checked history and the starting point of every series.
struct Plan {
    /// History projected on the transform input, every field nullable.
    history: RecordBatch,
    /// Newest history row of every series, series sorted by `group_by`.
    last: RecordBatch,
    /// Column indices (in `history`) of `group_by`, `order_by` and the target.
    group: Vec<usize>,
    order: usize,
    target: usize,
    /// `step_size` in the unit of `order_by`.
    delta: i64,
}

fn prepare(t: &FittedTransform, batch: &RecordBatch, step: StepSize) -> Result<Plan, Error> {
    let (order_by, group_by, required) = t.series_plan()?;
    let target = t.target();
    let err = |m: String| Error::Runtime(format!("predict.forecast: {m}"));
    if let Some(c) = group_by
        .iter()
        .chain([&order_by])
        .find(|c| [STEP, PREDICTION].contains(&c.as_str()))
    {
        return Err(err(format!("`{c}` is a reserved output column: rename it")));
    }
    let exogenous: Vec<&str> = t
        .input
        .iter()
        .map(|c| c.name.as_str())
        .filter(|n| *n != target && *n != order_by && !group_by.iter().any(|g| g == n))
        .collect();
    if !exogenous.is_empty() {
        let keep = [target, &order_by]
            .into_iter()
            .chain(group_by.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(err(format!(
            "the transform also reads {exogenous:?}, whose future values are unknown: add `select: {{ columns: [{keep}] }}` before the first lag/window/diff step and retrain"
        )));
    }
    match t.input.iter().find(|c| c.name == target).map(|c| c.ty) {
        Some(ColumnType::Float64) => {}
        Some(ColumnType::Int64) => {
            return Err(err(format!(
                "target `{target}` is int64 but predictions are numbers: cast the target to float64 at ingest and retrain"
            )));
        }
        _ => {
            return Err(err(format!(
                "target `{target}` must be float64 (regression only)"
            )));
        }
    }
    if batch.num_rows() == 0 {
        return Err(err("the history has no rows".into()));
    }
    // Types, null keys and duplicate `order_by` values, with the transform's own messages.
    t.apply_batch(batch)?;

    // Future rows have a null target: every field must be nullable.
    let projected = t.project_input(batch)?;
    let fields: Vec<Field> = (projected.schema().fields().iter())
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let history = RecordBatch::try_new(Arc::new(Schema::new(fields)), projected.columns().to_vec())
        .map_err(|e| err(e.to_string()))?;
    let index = |c: &str| history.schema().index_of(c).map_err(|e| err(e.to_string()));
    let (order, target_idx) = (index(&order_by)?, index(target)?);
    let group = group_by
        .iter()
        .map(|g| index(g))
        .collect::<Result<Vec<_>, _>>()?;

    let y = history.column(target_idx).as_primitive::<Float64Type>();
    if let Some(r) = (0..y.len()).find(|&r| y.is_null(r) || !y.value(r).is_finite()) {
        return Err(err(format!(
            "target `{target}` is null or not finite in history row {r}"
        )));
    }
    let delta = step_delta(step, &order_by, history.column(order).data_type())?;

    let keys: Vec<SortColumn> = group
        .iter()
        .chain([&order])
        .map(|&c| SortColumn {
            values: Arc::clone(history.column(c)),
            options: None,
        })
        .collect();
    let sorted = lexsort_to_indices(&keys, None).map_err(|e| err(e.to_string()))?;
    let sorted: Vec<usize> = sorted.values().iter().map(|&i| i as usize).collect();
    let same_series =
        LexicographicalComparator::try_new(&keys[..group.len()]).map_err(|e| err(e.to_string()))?;
    let ord = order_values(history.column(order))?;
    let mut last = Vec::new();
    for series in sorted.chunk_by(|&a, &b| same_series.compare(a, b).is_eq()) {
        let row = series[series.len() - 1];
        if series.len() < required {
            return Err(err(format!(
                "{} has {} history rows, needs at least {required} (the largest lag/window/diff of the transform)",
                label(&history, &group, row),
                series.len()
            )));
        }
        // Only the rows the features read must be evenly spaced (S4).
        for pair in series[series.len() - required..].windows(2) {
            if ord[pair[0]].checked_add(delta) != Some(ord[pair[1]]) {
                let show = |r| array_value_to_string(history.column(order), r).unwrap_or_default();
                return Err(err(format!(
                    "{}: gap in `{order_by}` between {} and {}: history rows must be one step_size apart (no fill rule)",
                    label(&history, &group, row),
                    show(pair[0]),
                    show(pair[1])
                )));
            }
        }
        last.push(row as u64);
    }
    let last =
        take_record_batch(&history, &UInt64Array::from(last)).map_err(|e| err(e.to_string()))?;
    Ok(Plan {
        history,
        last,
        group,
        order,
        target: target_idx,
        delta,
    })
}

/// The `std/predict.forecast` block.
pub(crate) struct PredictForecast {
    spec: BlockSpec,
    predictors: Arc<PredictorRegistry>,
}

impl PredictForecast {
    /// Creates `std/predict.forecast`.
    ///
    /// Note: bump `BlockSpec.version` when the output semantics change.
    pub(crate) fn new(predictors: Arc<PredictorRegistry>) -> Self {
        let spec = BlockSpec::new("std/predict.forecast", "0.1.0", Stage::Deploy)
            .with_input(Port::new(PACKAGE, ArtifactKind::Package).with_format("dir"))
            .with_input(Port::new(HISTORY, ArtifactKind::Dataset).with_format("parquet"))
            .with_output(Port::new(FORECAST, ArtifactKind::Dataset).with_format("parquet"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<Config>());
        Self { spec, predictors }
    }
}

/// Output batch: `[group_by…, order_by, step, prediction]`, sorted by series then step.
fn forecast_batch(plan: &Plan, all: &RecordBatch) -> Result<RecordBatch, Error> {
    let err = |e: arrow_schema::ArrowError| Error::Runtime(format!("forecast: {e}"));
    let g = plan.last.num_rows();
    let h = all.num_rows() / g;
    // `all` (the forecast rows) is step-major: row `step·g + series`.
    let idx =
        UInt64Array::from_iter_values((0..g).flat_map(|s| (0..h).map(move |k| (k * g + s) as u64)));
    let schema = all.schema();
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for &c in plan.group.iter().chain([&plan.order]) {
        fields.push(schema.field(c).clone());
        cols.push(take(all.column(c).as_ref(), &idx, None).map_err(err)?);
    }
    fields.push(Field::new(STEP, DataType::Int64, false));
    cols.push(Arc::new(Int64Array::from_iter_values(
        (0..g).flat_map(|_| 1..=h as i64),
    )));
    fields.push(Field::new(PREDICTION, DataType::Float64, false));
    cols.push(take(all.column(plan.target).as_ref(), &idx, None).map_err(err)?);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(err)
}

impl Block for PredictForecast {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        Config::parse(config).map(|_| ())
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
            let (horizon, step_size) = Config::parse(ctx.config())?;
            let package = inputs.get(PACKAGE)?;
            let history = inputs.get(HISTORY)?;
            let predictor = resolve_for_block(&self.predictors, package)?;

            let dir = ctx
                .store()
                .fetch(&history.id(), &ctx.workdir().join(HISTORY))
                .await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (file, cancel) = (dir.join(DATA_FILE), ctx.cancel().clone());
            let batch = blocking(move || read_parquet_batch(&file, &cancel)).await?;

            let pkg = Package::load(
                ctx.store().as_ref(),
                &package.id(),
                &ctx.workdir().join(PACKAGE),
            )
            .await?;
            let model = Arc::new(pkg.model().manifest().clone());
            let transform = pkg
                .transform()
                .map(|(_, d)| FittedTransform::from_dir(&d).map(Arc::new))
                .transpose()?
                .ok_or_else(|| {
                    Error::Runtime(
                        "predict.forecast needs a package trained with lag/window/diff steps"
                            .into(),
                    )
                })?;
            let t = Arc::clone(&transform);
            let plan = Arc::new(blocking(move || prepare(&t, &batch, step_size)).await?);
            let loaded = predictor.load(pkg.model(), &pkg.model_dir()).await?;

            let g = plan.last.num_rows();
            let order_ty = plan.history.schema().field(plan.order).data_type().clone();
            let mut order = order_values(plan.last.column(plan.order))?;
            let mut all = plan.history.clone();
            let history_rows = plan.history.num_rows();
            for h in 1..=horizon {
                // M5: one predict_batch per step, cancellable between steps
                if ctx.cancel().is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let overflow =
                    || Error::Runtime(format!("predict.forecast: step {h}: order_by overflows"));
                order = order
                    .iter()
                    .map(|v| v.checked_add(plan.delta))
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(overflow)?;
                let order_col = order_array(&order_ty, &order).ok_or_else(overflow)?;
                let next = replace(
                    &plan.last,
                    vec![
                        (plan.order, order_col),
                        (plan.target, Arc::new(Float64Array::new_null(g))),
                    ],
                )?;
                let (a, n, m, t) = (
                    all.clone(),
                    next.clone(),
                    Arc::clone(&model),
                    Arc::clone(&transform),
                );
                let json_rows = blocking(move || {
                    let b = concat_batches(&a.schema(), [&a, &n])
                        .map_err(|e| Error::Runtime(format!("forecast: {e}")))?;
                    let target = m
                        .metadata
                        .get("target")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let mut r = feature_rows(&b, &m, target, Some(&t))?;
                    Ok(r.split_off(r.len() - n.num_rows()))
                })
                .await?;
                let outputs = loaded
                    .predict_batch(json_rows.into_iter().map(PredictInput::Json).collect())
                    .await?;
                let pred = parse_outputs(outputs, g)?;
                let values = pred
                    .values
                    .iter()
                    .enumerate()
                    .map(|(s, v)| {
                        v.as_f64().filter(|f| f.is_finite()).ok_or_else(|| {
                            Error::Runtime(format!(
                                "predict.forecast: step {h}, {}: prediction {v} is not a finite number (regression only)",
                                label(&plan.last, &plan.group, s)
                            ))
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let next = replace(
                    &next,
                    vec![(plan.target, Arc::new(Float64Array::from(values)))],
                )?;
                all = concat_batches(&all.schema(), [&all, &next])
                    .map_err(|e| Error::Runtime(format!("forecast: {e}")))?;
            }

            let path = ctx.workdir().join(DATA_FILE);
            let (p, cancel) = (path.clone(), ctx.cancel().clone());
            let written = blocking(move || {
                let out = forecast_batch(&plan, &all.slice(history_rows, g * horizon))?;
                let schema = out.schema();
                write_parquet(RecordBatchIterator::new([Ok(out)], schema), &p, &p, &cancel)
            })
            .await?;
            let manifest = Manifest::new(ArtifactKind::Dataset, "parquet")
                .with_metadata_entry("role", json!("forecast"))
                .with_metadata_entry("rows", json!(written))
                .with_metadata_entry("horizon", json!(horizon));
            Ok(BlockOutcome::Produced(OutputDrafts::new().with(
                FORECAST,
                OutputDraft::new(manifest, DraftPayload::File(path)),
            )))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Mutex;

    use arrow_array::types::{Date32Type, TimestampMillisecondType};
    use arrow_array::{Date32Array, StringArray, TimestampMillisecondArray};
    use mallops_core::{
        ArtifactStore, BlockRegistry, CachePolicy, CancelSource, MemoryStore, PipelineBuilder,
        RunSummary, Runtime, RuntimeConfig, Status,
    };

    use super::*;
    use crate::package::PackageBlock;
    use crate::predictor::{LoadedPredictor, Predictor};
    use crate::preprocess::PreprocessTabular;
    use crate::rows::{feature_names, rows};

    const FLAVOR: &str = "mock";
    type Calls = Arc<Mutex<Vec<Vec<Value>>>>;

    /// Predicts `y_lag1 + 1` and records the rows of every `predict_batch` call.
    struct Mock(Calls);
    struct MockLoaded(Calls);

    impl Predictor for Mock {
        fn flavors(&self) -> &[&str] {
            &[FLAVOR]
        }
        fn executes_code(&self) -> bool {
            false
        }
        fn load<'a>(
            &'a self,
            _: &'a mallops_core::Artifact,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            let calls = Arc::clone(&self.0);
            Box::pin(async move { Ok(Box::new(MockLoaded(calls)) as Box<dyn LoadedPredictor>) })
        }
    }

    impl LoadedPredictor for MockLoaded {
        fn predict(&self, _: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            Box::pin(async { Err(Error::Runtime("batch only".into())) })
        }
        fn predict_batch(
            &self,
            inputs: Vec<PredictInput>,
        ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
            Box::pin(async move {
                let rows: Vec<Value> = inputs
                    .into_iter()
                    .map(|i| match i {
                        PredictInput::Json(v) => v,
                        _ => Value::Null,
                    })
                    .collect();
                if rows.iter().any(|r| r.get("y").is_some()) {
                    return Err(Error::Runtime("the target reached the predictor".into()));
                }
                self.0.lock().unwrap().push(rows.clone());
                Ok(rows
                    .iter()
                    .map(|r| {
                        let p = r["y_lag1"].as_f64().map(|v| v + 1.0);
                        PredictInput::Json(json!({ "prediction": p }))
                    })
                    .collect())
            })
        }
    }

    fn mock() -> (Arc<PredictorRegistry>, Calls) {
        let calls = Calls::default();
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(Mock(Arc::clone(&calls)))).unwrap();
        (Arc::new(r), calls)
    }

    /// Test source of a dataset or of a mock model.
    struct Src {
        spec: BlockSpec,
        data: Option<RecordBatch>,
    }

    impl Block for Src {
        fn spec(&self) -> &BlockSpec {
            &self.spec
        }
        // The cache key ignores `data`: always re-run (same bytes -> same artifact id).
        fn cache_policy<'a>(&'a self, _: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
            Box::pin(async { Ok(CachePolicy::Uncacheable) })
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move {
                let draft = match &self.data {
                    Some(b) => {
                        let path = ctx.workdir().join(DATA_FILE);
                        let cancel = CancelSource::new().token();
                        let iter = RecordBatchIterator::new([Ok(b.clone())], b.schema());
                        write_parquet(iter, &path, &path, &cancel)?;
                        OutputDraft::new(
                            Manifest::new(ArtifactKind::Dataset, "parquet"),
                            DraftPayload::File(path),
                        )
                    }
                    None => OutputDraft::new(
                        Manifest::new(ArtifactKind::Model, "json").with_flavor(FLAVOR),
                        DraftPayload::Bytes(b"m".to_vec()),
                    ),
                };
                Ok(BlockOutcome::Produced(
                    OutputDrafts::new().with("out", draft),
                ))
            })
        }
    }

    /// `train -> preprocess (prep) -> model -> package` and `history -> forecast (with)`; the model is
    /// the mock one, or `std/train.smartcore` with `train_cfg`.
    async fn run_pipeline(
        store: &Arc<MemoryStore>,
        predictors: Arc<PredictorRegistry>,
        train: RecordBatch,
        history: RecordBatch,
        prep: Value,
        with: Value,
        train_cfg: Option<Value>,
    ) -> RunSummary {
        let src = |id: &'static str, kind, data: Option<RecordBatch>| {
            let mut port = Port::new("out", kind);
            if data.is_some() {
                port = port.with_format("parquet");
            }
            Arc::new(Src {
                spec: BlockSpec::new(id, "1", Stage::Ingest).with_output(port),
                data,
            })
        };
        let mut reg = BlockRegistry::new();
        reg.register(src("t/train", ArtifactKind::Dataset, Some(train)))
            .unwrap();
        reg.register(src("t/history", ArtifactKind::Dataset, Some(history)))
            .unwrap();
        reg.register(src("t/model", ArtifactKind::Model, None))
            .unwrap();
        reg.register(Arc::new(PreprocessTabular::new())).unwrap();
        reg.register(Arc::new(PackageBlock::new())).unwrap();
        reg.register(Arc::new(PredictForecast::new(predictors)))
            .unwrap();
        let mut b = PipelineBuilder::new("forecast");
        b.block("train", "t/train".parse().unwrap());
        b.block("history", "t/history".parse().unwrap());
        b.block("prep", "std/preprocess.tabular".parse().unwrap())
            .input("data", "train.out")
            .with(prep);
        let model = match train_cfg {
            None => {
                b.block("model", "t/model".parse().unwrap());
                "model.out"
            }
            #[cfg(feature = "train-smartcore")]
            Some(cfg) => {
                reg.register(Arc::new(crate::train::smartcore::TrainSmartcore::new()))
                    .unwrap();
                b.block("model", "std/train.smartcore".parse().unwrap())
                    .input("train", "prep.train")
                    .with(cfg);
                "model.model"
            }
            #[cfg(not(feature = "train-smartcore"))]
            Some(_) => unreachable!("needs train-smartcore"),
        };
        b.block("pkg", "std/package".parse().unwrap())
            .input("model", model)
            .input("preprocess", "prep.transform");
        b.block("forecast", "std/predict.forecast".parse().unwrap())
            .input("package", "pkg.package")
            .input("history", "history.out")
            .with(with);
        let p = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&p).await.unwrap()
    }

    /// Mock pipeline, history also used as training data.
    async fn run_mock(history: RecordBatch, prep: Value, with: Value) -> (RunSummary, Calls) {
        let (predictors, calls) = mock();
        let store = Arc::new(MemoryStore::new());
        let s = run_pipeline(
            &store,
            predictors,
            history.clone(),
            history,
            prep,
            with,
            None,
        )
        .await;
        (s, calls)
    }

    async fn read_output(store: &MemoryStore, s: &RunSummary) -> RecordBatch {
        let dir = tempfile::tempdir().unwrap();
        let out = store
            .fetch(
                &s.nodes["forecast"].outputs[FORECAST],
                &dir.path().join("f"),
            )
            .await
            .unwrap();
        read_parquet_batch(&out.join(DATA_FILE), &CancelSource::new().token()).unwrap()
    }

    fn failure(s: &RunSummary) -> String {
        assert_eq!(s.nodes["forecast"].status, Status::Failed, "{s:?}");
        s.nodes["forecast"].error.as_ref().unwrap().to_string()
    }

    fn names(b: &RecordBatch) -> Vec<String> {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    fn f64s(b: &RecordBatch, name: &str) -> Vec<f64> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<Float64Type>()
            .values()
            .to_vec()
    }

    fn i64s(b: &RecordBatch, name: &str) -> Vec<i64> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    /// `t` (int64) and `y` (float64, null where `None`).
    fn series(t: &[i64], y: &[Option<f64>]) -> RecordBatch {
        RecordBatch::try_from_iter([
            ("t", Arc::new(Int64Array::from(t.to_vec())) as ArrayRef),
            ("y", Arc::new(Float64Array::from(y.to_vec())) as _),
        ])
        .unwrap()
    }

    /// `y = 2t` for `t` in `ts`.
    fn line(ts: &[i64]) -> RecordBatch {
        let y: Vec<Option<f64>> = ts.iter().map(|&t| Some(2.0 * t as f64)).collect();
        series(ts, &y)
    }

    /// lag 1, 2 and window 3 on `y` (required rows: 3), keyed by `order_by` / `group_by`; the model
    /// sees only these features.
    fn prep(order_by: &str, group_by: Option<&[&str]>) -> Value {
        let mut keys = json!({ "column": "y", "order_by": order_by });
        if let Some(g) = group_by {
            keys["group_by"] = json!(g);
        }
        let with = |extra: Value| {
            let mut s = keys.clone();
            s.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            s
        };
        json!({ "target": "y", "steps": [
            { "lag": with(json!({ "lags": [1, 2] })) },
            { "window": with(json!({ "size": 3, "aggs": ["mean"] })) },
            { "split": { "test": 0.25, "by": order_by } },
            // features only, as a real model: order_by and group_by are not features
            { "select": { "columns": ["y_lag1", "y_lag2", "y_mean3", "y"] } },
        ] })
    }

    #[tokio::test]
    async fn predict_forecast_step1_features_match_transform() {
        // AC2: the rows sent at step 1 are the transform output on history + the future row.
        let (predictors, calls) = mock();
        let store = Arc::new(MemoryStore::new());
        let history = line(&(0..10).collect::<Vec<_>>());
        let s = run_pipeline(
            &store,
            predictors,
            history.clone(),
            history,
            prep("t", None),
            json!({ "horizon": 3, "step_size": 1 }),
            None,
        )
        .await;
        assert!(s.is_success(), "{s:?}");
        let out = read_output(&store, &s).await;
        assert_eq!(names(&out), ["t", "step", "prediction"]);
        assert_eq!(i64s(&out, "t"), [10, 11, 12]);
        assert_eq!(i64s(&out, "step"), [1, 2, 3]);
        // mock = y_lag1 + 1, fed back: 18 + 1, then 19 + 1, ...
        assert_eq!(f64s(&out, "prediction"), [19.0, 20.0, 21.0]);
        let a = store
            .get(&s.nodes["forecast"].outputs[FORECAST])
            .await
            .unwrap()
            .unwrap();
        let m = a.manifest();
        assert_eq!(
            (m.kind, m.format.as_str()),
            (ArtifactKind::Dataset, "parquet")
        );
        assert_eq!(m.metadata["role"], "forecast");
        assert_eq!(m.metadata["rows"], 3);
        assert_eq!(m.metadata["horizon"], 3);

        let calls = calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 3, "one predict_batch per step");
        let dir = tempfile::tempdir().unwrap();
        let pkg = Package::load(
            store.as_ref(),
            &s.nodes["pkg"].outputs["package"],
            &dir.path().join("pkg"),
        )
        .await
        .unwrap();
        let t = FittedTransform::from_dir(&pkg.transform().unwrap().1).unwrap();
        let mut ys: Vec<Option<f64>> = (0..10).map(|t| Some(2.0 * f64::from(t))).collect();
        ys.push(None);
        let raw = series(&(0..11).collect::<Vec<_>>(), &ys);
        let tb = t.apply_batch(&raw).unwrap();
        let names = feature_names(pkg.model().manifest(), &tb, "y").unwrap();
        let want = rows(&tb.slice(10, 1), &names).unwrap();
        assert_eq!(calls[0], want);
        assert_eq!(want[0]["y_lag1"], 18.0);
        assert_eq!(want[0]["y_mean3"], 16.0);
        // step 2 sees the step 1 prediction as its lag 1
        assert_eq!(calls[1][0]["y_lag1"], 19.0);
        assert_eq!(calls[1][0]["y_lag2"], 18.0);
    }

    #[tokio::test]
    async fn predict_forecast_group_by() {
        // two interleaved series, "b" first in file order: output sorted by series then step
        let (mut g, mut t, mut y) = (vec![], vec![], vec![]);
        for i in 0..12 {
            let (name, step) = (if i % 2 == 0 { "b" } else { "a" }, i / 2);
            g.push(name);
            t.push(step);
            y.push(if name == "a" {
                step as f64
            } else {
                100.0 + step as f64
            });
        }
        let batch = |g: Vec<&str>, t: Vec<i64>, y: Vec<f64>| {
            RecordBatch::try_from_iter([
                ("g", Arc::new(StringArray::from(g)) as ArrayRef),
                ("t", Arc::new(Int64Array::from(t)) as _),
                ("y", Arc::new(Float64Array::from(y)) as _),
            ])
            .unwrap()
        };
        let with = json!({ "horizon": 2, "step_size": 1 });
        let (predictors, calls) = mock();
        let store = Arc::new(MemoryStore::new());
        let full = batch(g.clone(), t.clone(), y.clone());
        let s = run_pipeline(
            &store,
            predictors,
            full.clone(),
            full.clone(),
            prep("t", Some(&["g"])),
            with.clone(),
            None,
        )
        .await;
        assert!(s.is_success(), "{s:?}");
        let out = read_output(&store, &s).await;
        assert_eq!(names(&out), ["g", "t", "step", "prediction"]);
        let gs = out.column(0).as_string::<i32>();
        assert_eq!(
            gs.iter().flatten().collect::<Vec<_>>(),
            ["a", "a", "b", "b"]
        );
        assert_eq!(i64s(&out, "t"), [6, 7, 6, 7]);
        assert_eq!(i64s(&out, "step"), [1, 2, 1, 2]);
        assert_eq!(f64s(&out, "prediction"), [6.0, 7.0, 106.0, 107.0]);
        // one predict_batch per step, one row per series
        let calls = calls.lock().unwrap().clone();
        assert_eq!(calls.iter().map(Vec::len).collect::<Vec<_>>(), [2, 2]);

        // series "b" with only 2 rows: error names the series and the rows
        let keep: Vec<usize> = (0..12).filter(|&i| i % 2 == 1 || i >= 8).collect();
        let short = batch(
            keep.iter().map(|&i| g[i]).collect(),
            keep.iter().map(|&i| t[i]).collect(),
            keep.iter().map(|&i| y[i]).collect(),
        );
        let (predictors, _) = mock();
        let s = run_pipeline(
            &store,
            predictors,
            full,
            short,
            prep("t", Some(&["g"])),
            with,
            None,
        )
        .await;
        let e = failure(&s);
        assert!(
            e.contains("g=b") && e.contains("2 history rows") && e.contains("at least 3"),
            "{e}"
        );
    }

    #[tokio::test]
    async fn predict_forecast_short_history_names_required_rows() {
        // AC3
        let (predictors, _) = mock();
        let store = Arc::new(MemoryStore::new());
        let s = run_pipeline(
            &store,
            predictors,
            line(&(0..10).collect::<Vec<_>>()),
            line(&[8, 9]),
            prep("t", None),
            json!({ "horizon": 1, "step_size": 1 }),
            None,
        )
        .await;
        let e = failure(&s);
        assert!(e.contains("has 2 history rows, needs at least 3"), "{e}");
    }

    #[tokio::test]
    async fn predict_forecast_cached() {
        // AC4
        let (predictors, _) = mock();
        let store = Arc::new(MemoryStore::new());
        let h = line(&(0..10).collect::<Vec<_>>());
        let with = json!({ "horizon": 2, "step_size": 1 });
        let run = |with: Value| {
            run_pipeline(
                &store,
                Arc::clone(&predictors),
                h.clone(),
                h.clone(),
                prep("t", None),
                with,
                None,
            )
        };
        let first = run(with.clone()).await;
        assert!(first.is_success(), "{first:?}");
        assert!(!first.nodes["forecast"].cached);
        let second = run(with).await;
        assert_eq!(second.nodes["forecast"].status, Status::Succeeded);
        assert!(second.nodes["forecast"].cached);
        assert_eq!(
            first.nodes["forecast"].outputs[FORECAST],
            second.nodes["forecast"].outputs[FORECAST]
        );
        let third = run(json!({ "horizon": 3, "step_size": 1 })).await;
        assert!(!third.nodes["forecast"].cached);
    }

    #[tokio::test]
    async fn predict_forecast_gaps_only_checked_where_features_read() {
        let with = json!({ "horizon": 1, "step_size": 1 });
        // old gap (2 -> 4), outside the last 3 rows: fine
        let (s, _) = run_mock(line(&[0, 1, 2, 4, 5, 6]), prep("t", None), with.clone()).await;
        assert!(s.is_success(), "{s:?}");
        // gap 3 -> 5 among the last 3 rows
        let (s, _) = run_mock(line(&[0, 1, 2, 3, 5, 6]), prep("t", None), with.clone()).await;
        let e = failure(&s);
        assert!(e.contains("gap in `t` between 3 and 5"), "{e}");
        // step_size 2 makes the evenly spaced history valid again
        let (s, _) = run_mock(
            line(&[0, 2, 4, 6, 8]),
            prep("t", None),
            json!({ "horizon": 1, "step_size": 2 }),
        )
        .await;
        assert!(s.is_success(), "{s:?}");
    }

    #[tokio::test]
    async fn predict_forecast_rejects_exogenous_and_bad_targets() {
        let with = json!({ "horizon": 1, "step_size": 1 });
        let ts: Vec<i64> = (0..8).collect();
        let with_x = RecordBatch::try_from_iter([
            ("t", Arc::new(Int64Array::from(ts.clone())) as ArrayRef),
            ("x", Arc::new(Float64Array::from(vec![1.0; 8])) as _),
            ("y", Arc::new(Float64Array::from(vec![1.0; 8])) as _),
        ])
        .unwrap();
        let (s, _) = run_mock(with_x.clone(), prep("t", None), with.clone()).await;
        let e = failure(&s);
        assert!(
            e.contains("\"x\"") && e.contains("select: { columns: [y, t] }"),
            "{e}"
        );
        // the suggested select fixes it
        let mut fixed = prep("t", None);
        fixed["steps"]
            .as_array_mut()
            .unwrap()
            .insert(0, json!({ "select": { "columns": ["y", "t"] } }));
        let (s, _) = run_mock(with_x, fixed, with.clone()).await;
        assert!(s.is_success(), "{s:?}");

        // int64 target
        let int_y = RecordBatch::try_from_iter([
            ("t", Arc::new(Int64Array::from(ts.clone())) as ArrayRef),
            ("y", Arc::new(Int64Array::from(ts.clone())) as _),
        ])
        .unwrap();
        let (s, _) = run_mock(int_y, prep("t", None), with.clone()).await;
        assert!(failure(&s).contains("cast the target to float64"));

        // null target in the history
        let (predictors, _) = mock();
        let store = Arc::new(MemoryStore::new());
        let mut ys: Vec<Option<f64>> = ts.iter().map(|&t| Some(t as f64)).collect();
        ys[7] = None;
        let s = run_pipeline(
            &store,
            predictors,
            line(&ts),
            series(&ts, &ys),
            prep("t", None),
            with,
            None,
        )
        .await;
        assert!(failure(&s).contains("null or not finite in history row 7"));
    }

    #[tokio::test]
    async fn predict_forecast_date_and_timestamp_step_size() {
        // date order_by, step "1d"
        let days: Vec<i32> = (20_000..20_008).collect();
        let dated = RecordBatch::try_from_iter([
            ("d", Arc::new(Date32Array::from(days.clone())) as ArrayRef),
            ("y", Arc::new(Float64Array::from(vec![1.0; 8])) as _),
        ])
        .unwrap();
        let (predictors, _) = mock();
        let store = Arc::new(MemoryStore::new());
        let s = run_pipeline(
            &store,
            Arc::clone(&predictors),
            dated.clone(),
            dated.clone(),
            prep("d", None),
            json!({ "horizon": 2, "step_size": "1d" }),
            None,
        )
        .await;
        assert!(s.is_success(), "{s:?}");
        let out = read_output(&store, &s).await;
        let d = out
            .column_by_name("d")
            .unwrap()
            .as_primitive::<Date32Type>();
        assert_eq!(d.values().to_vec(), [20_008, 20_009]);

        // timestamp order_by, step "30min"
        let ms: Vec<i64> = (0..8).map(|i| 1_700_000_000_000 + i * 1_800_000).collect();
        let stamped = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(ms.clone()).with_timezone("UTC"))
                    as ArrayRef,
            ),
            ("y", Arc::new(Float64Array::from(vec![1.0; 8])) as _),
        ])
        .unwrap();
        let s = run_pipeline(
            &store,
            predictors,
            stamped.clone(),
            stamped.clone(),
            prep("ts", None),
            json!({ "horizon": 2, "step_size": "30min" }),
            None,
        )
        .await;
        assert!(s.is_success(), "{s:?}");
        let out = read_output(&store, &s).await;
        let ts = out.column_by_name("ts").unwrap();
        assert_eq!(ts.data_type(), &ColumnType::Timestamp.data_type());
        let ts = ts.as_primitive::<TimestampMillisecondType>();
        assert_eq!(ts.values().to_vec(), [ms[7] + 1_800_000, ms[7] + 3_600_000]);
    }

    #[tokio::test]
    async fn predict_forecast_non_finite_prediction_names_step_and_series() {
        // lag 2 only: the mock reads `y_lag1`, finds none and predicts null (JSON has no NaN)
        let mut p = prep("t", None);
        p["steps"][0]["lag"]["lags"] = json!([2]);
        p["steps"][3]["select"]["columns"] = json!(["y_lag2", "y_mean3", "y"]);
        let (s, _) = run_mock(
            line(&(0..8).collect::<Vec<_>>()),
            p,
            json!({ "horizon": 2, "step_size": 1 }),
        )
        .await;
        let e = failure(&s);
        assert!(
            e.contains("step 1, the series") && e.contains("not a finite number"),
            "{e}"
        );
    }

    #[test]
    fn predict_forecast_config() {
        let b = PredictForecast::new(mock().0);
        for bad in [
            Value::Null,
            json!({}),
            json!({ "horizon": 1 }),
            json!({ "step_size": 1 }),
            json!({ "horizon": 0, "step_size": 1 }),
            json!({ "horizon": 10_001, "step_size": 1 }),
            json!({ "horizon": 1, "step_size": 0 }),
            json!({ "horizon": 1, "step_size": 1.5 }),
            json!({ "horizon": 1, "step_size": "5" }),
            json!({ "horizon": 1, "step_size": "1mo" }),
            json!({ "horizon": 1, "step_size": true }),
            json!({ "horizon": 1, "step_size": 1, "order_by": "t" }),
            json!({ "horizon": 1, "step_size": "${secret:K}" }),
        ] {
            assert!(
                matches!(b.validate_config(&bad), Err(Error::Config(_))),
                "{bad}"
            );
        }
        for (ok, want) in [
            (json!(3), StepSize::Count(3)),
            (json!("2s"), StepSize::Span(2, 1_000)),
            (json!("15min"), StepSize::Span(15, 60_000)),
            (json!("1h"), StepSize::Span(1, 3_600_000)),
            (json!("7d"), StepSize::Span(7, DAY_MS)),
        ] {
            let c = Config::parse(&json!({ "horizon": 7, "step_size": ok })).unwrap();
            assert_eq!(c, (7, want));
        }
        assert_eq!(
            Config::parse(&json!({ "horizon": 10_000, "step_size": 1 })).unwrap(),
            (10_000, StepSize::Count(1))
        );
        // runtime fit of step_size to the order_by type, overflow checked
        let ts = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        assert_eq!(
            step_delta(StepSize::Span(2, 3_600_000), "ts", &ts).unwrap(),
            7_200_000
        );
        assert!(step_delta(StepSize::Span(i64::MAX, DAY_MS), "ts", &ts).is_err());
        assert!(step_delta(StepSize::Count(1), "f", &DataType::Float64).is_err());
        // a date does not take hours, an int64 does not take a duration
        assert!(step_delta(StepSize::Span(24, 3_600_000), "d", &DataType::Date32).is_err());
        assert!(step_delta(StepSize::Span(1, DAY_MS), "t", &DataType::Int64).is_err());
    }

    /// AC1: smartcore linear regression on `y_lag1..3`, 7-step recursive forecast == the offline
    /// recursion with the same model.
    #[cfg(all(feature = "train-smartcore", feature = "predict-smartcore"))]
    #[tokio::test]
    async fn predict_forecast_matches_offline_recursion() {
        // linear trend + small seasonality (keeps the lags from being collinear)
        let f = |t: i64| 2.0 + 0.3 * t as f64 + 0.5 * (t as f64).sin();
        let ts: Vec<i64> = (0..60).collect();
        let train = series(&ts, &ts.iter().map(|&t| Some(f(t))).collect::<Vec<_>>());
        let history = train.slice(50, 10);
        let mut predictors = PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut predictors).unwrap();
        let predictors = Arc::new(predictors);
        let store = Arc::new(MemoryStore::new());
        let prep = json!({ "target": "y", "steps": [
            { "lag": { "column": "y", "lags": [1, 2, 3], "order_by": "t" } },
            { "filter": { "column": "y_lag3", "op": "not_null" } },
            { "split": { "test": 0.2, "by": "t" } },
            { "select": { "columns": ["y_lag1", "y_lag2", "y_lag3", "y"] } },
        ] });
        let s = run_pipeline(
            &store,
            Arc::clone(&predictors),
            train,
            history,
            prep,
            json!({ "horizon": 7, "step_size": 1 }),
            Some(json!({ "algorithm": "linear_regression" })),
        )
        .await;
        assert!(s.is_success(), "{s:#?}");
        let out = read_output(&store, &s).await;
        assert_eq!(i64s(&out, "t"), (60..67).collect::<Vec<_>>());
        let got = f64s(&out, "prediction");

        // offline: same model, one row at a time, each prediction fed back as lag 1
        let dir = tempfile::tempdir().unwrap();
        let pkg = Package::load(
            store.as_ref(),
            &s.nodes["pkg"].outputs["package"],
            &dir.path().join("pkg"),
        )
        .await
        .unwrap();
        let loaded = predictors
            .get(pkg.flavor(), true)
            .unwrap()
            .load(pkg.model(), &pkg.model_dir())
            .await
            .unwrap();
        let mut y: Vec<f64> = (50..60).map(f).collect();
        for _ in 0..7 {
            let n = y.len();
            let row = json!({ "y_lag1": y[n - 1], "y_lag2": y[n - 2], "y_lag3": y[n - 3] });
            let out = loaded.predict(PredictInput::Json(row)).await.unwrap();
            let p = parse_outputs(vec![out], 1).unwrap().values[0]
                .as_f64()
                .unwrap();
            y.push(p);
        }
        let want = &y[10..];
        for (g, w) in got.iter().zip(want) {
            assert!((g - w).abs() < 1e-9, "{got:?} != {want:?}");
        }
        // the linear model follows the series: a sanity bound, not the criterion
        assert!((got[0] - f(60)).abs() < 1.0, "{got:?}");
    }

    #[tokio::test]
    async fn predict_forecast_with_calendar_on_order_by() {
        use crate::ingest::parse_rfc3339_ms;

        // Hourly history ending at 2024-01-01T22:00:00Z (8 points: 15:00..=22:00).
        let start = parse_rfc3339_ms("2024-01-01T15:00:00Z").unwrap();
        let ms: Vec<i64> = (0..8).map(|i| start + i * 3_600_000).collect();
        let history = RecordBatch::try_from_iter([
            (
                "t",
                Arc::new(TimestampMillisecondArray::from(ms).with_timezone("UTC")) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Float64Array::from(
                    (0..8).map(|i| i as f64).collect::<Vec<_>>(),
                )) as _,
            ),
        ])
        .unwrap();
        let prep = json!({ "target": "y", "steps": [
            { "lag": { "column": "y", "lags": [1], "order_by": "t" } },
            { "calendar": { "column": "t", "parts": ["hour"] } },
            { "split": { "test": 0.25, "by": "t" } },
            { "select": { "columns": ["y_lag1", "t_hour", "y"] } },
        ] });
        let (s, calls) = run_mock(history, prep, json!({ "horizon": 3, "step_size": "1h" })).await;
        assert!(s.is_success(), "{s:#?}");
        let calls = calls.lock().unwrap().clone();
        let hours: Vec<i64> = calls
            .iter()
            .map(|step| step[0]["t_hour"].as_i64().unwrap())
            .collect();
        assert_eq!(hours, [23, 0, 1]);
    }
}
