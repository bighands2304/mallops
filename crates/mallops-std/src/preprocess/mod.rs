//! `std/preprocess.tabular`: tabular transforms on a Parquet `dataset` into feature splits plus a
//! fitted, serializable `transform` artifact (FR-PRE-1, FR-PRE-3).
//!
//! Steps run in declared order. `split` appears exactly once; only stateless steps (`select`,
//! `filter`, `calendar`) and time-series steps (`lag`, `window`, `diff`, which need a time-ordered
//! `split.by`) may precede it, so stateful steps (`impute`, `scale`, `encode`) are always fitted
//! on the training partition only (no leakage) and applied to every partition.

mod calendar;
mod series;
mod split;
pub(crate) mod steps;
pub mod transform;

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::Schema;
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CancelToken, Context, DraftPayload,
    Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, ResolvedPorts, Stage,
};
use serde::Deserialize;
use serde_json::json;

use crate::ingest::{
    Column, ColumnType, DATA_FILE, blocking, parse_config, read_parquet_batch, write_parquet,
};
use calendar::CalendarStep;
use series::{DiffStep, LagStep, WindowStep};
use transform::{FittedStep, FittedTransform, TRANSFORM_FILE};

/// Input port: the dataset to transform.
pub(crate) const INPUT: &str = "data";
/// Output port: training features.
pub(crate) const TRAIN: &str = "train";
/// Output port: validation features (only when `split.validation` is set).
pub(crate) const VALIDATION: &str = "validation";
/// Output port: test features.
pub(crate) const TEST: &str = "test";
/// Output port: fitted transform.
pub(crate) const TRANSFORM: &str = "transform";

/// `with:` config of `std/preprocess.tabular`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct PreprocessConfig {
    /// Target column: kept by `select`, never transformed, recorded in `metadata["target"]`.
    pub(crate) target: String,
    /// Steps in execution order.
    pub(crate) steps: Vec<Step>,
}

/// One preprocessing step (`- <name>: { … }` in YAML).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum Step {
    /// Keep only these feature columns (the target is always kept).
    Select(SelectStep),
    /// Keep rows matching a predicate (not replayed at serving time).
    Filter(FilterStep),
    /// Replace nulls with a value fitted on the training partition.
    Impute(ImputeStep),
    /// Scale numeric columns with parameters fitted on the training partition.
    Scale(ScaleStep),
    /// Encode string columns with categories fitted on the training partition.
    Encode(EncodeStep),
    /// Row split into train / validation / test (seeded shuffle, or ordered by a column).
    Split(SplitStep),
    /// Past values of a column per series (before `split` only).
    Lag(LagStep),
    /// Rolling aggregates over past rows per series (before `split` only).
    Window(WindowStep),
    /// Differences over past rows per series (before `split` only).
    Diff(DiffStep),
    /// UTC calendar components from a timestamp or date column (before or after `split`).
    Calendar(CalendarStep),
}

impl Step {
    fn name(&self) -> &'static str {
        match self {
            Self::Select(_) => "select",
            Self::Filter(_) => "filter",
            Self::Impute(_) => "impute",
            Self::Scale(_) => "scale",
            Self::Encode(_) => "encode",
            Self::Split(_) => "split",
            Self::Lag(_) => "lag",
            Self::Window(_) => "window",
            Self::Diff(_) => "diff",
            Self::Calendar(_) => "calendar",
        }
    }

    fn is_fitted(&self) -> bool {
        matches!(self, Self::Impute(_) | Self::Scale(_) | Self::Encode(_))
    }

    /// The replayed form of a non-fitted step that creates columns (`None` for every other step).
    fn replayed(&self) -> Option<FittedStep> {
        match self {
            Self::Lag(s) => Some(FittedStep::Lag(s.clone())),
            Self::Window(s) => Some(FittedStep::Window(s.clone())),
            Self::Diff(s) => Some(FittedStep::Diff(s.clone())),
            Self::Calendar(s) => Some(FittedStep::Calendar(s.clone())),
            _ => None,
        }
    }
}

/// `select: { columns: [..] }`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct SelectStep {
    /// Feature columns to keep.
    pub(crate) columns: Vec<String>,
}

/// `filter: { column, op, value? }`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct FilterStep {
    /// Column to test.
    pub(crate) column: String,
    /// Comparison to apply.
    pub(crate) op: FilterOp,
    /// Value to compare with; required for comparisons, not allowed with `is_null` / `not_null`.
    pub(crate) value: Option<serde_json::Value>,
}

/// Comparison of a `filter` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum FilterOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsNull,
    NotNull,
}

/// `impute: { strategy, value?, columns? }`; default columns: numeric non-target.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct ImputeStep {
    /// How the replacement value is chosen.
    pub(crate) strategy: ImputeStrategy,
    /// Replacement number or string; required with `constant`, not allowed otherwise.
    pub(crate) value: Option<serde_json::Value>,
    /// Columns to transform; default: every numeric column except the target.
    pub(crate) columns: Option<Vec<String>>,
}

/// Strategy of an `impute` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum ImputeStrategy {
    Mean,
    Median,
    Constant,
}

/// `scale: { method, columns? }`; default columns: numeric non-target.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct ScaleStep {
    /// Scaling method.
    pub(crate) method: ScaleMethod,
    /// Columns to transform; default: every numeric column except the target.
    pub(crate) columns: Option<Vec<String>>,
}

/// Method of a `scale` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum ScaleMethod {
    Standard,
    Minmax,
}

/// `encode: { method, columns? }`; default columns: string non-target.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct EncodeStep {
    /// Encoding method.
    pub(crate) method: EncodeMethod,
    /// Columns to transform; default: every string column except the target.
    pub(crate) columns: Option<Vec<String>>,
}

/// Method of an `encode` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum EncodeMethod {
    Ordinal,
    OneHot,
}

/// `split: { test, validation?, seed }` (shuffled) or `split: { by, test, validation? }` (by time).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct SplitStep {
    /// Fraction of rows in `test`, between 0 and 1.
    pub(crate) test: f64,
    /// Fraction of rows in `validation`, between 0 and 1; omit for no `validation` output.
    pub(crate) validation: Option<f64>,
    /// Shuffle seed; required without `by`, not allowed with it.
    pub(crate) seed: Option<u64>,
    /// Order rows by this column (oldest in `train`, newest in `test`) instead of shuffling.
    pub(crate) by: Option<String>,
}

impl PreprocessConfig {
    /// Parses and checks the config; every error is an [`Error::Config`].
    pub(crate) fn parse(config: &serde_json::Value) -> Result<Self, Error> {
        let cfg: Self = parse_config(config)?;
        cfg.check()?;
        Ok(cfg)
    }

    /// The single `split` step (present after [`Self::parse`]).
    pub(crate) fn split(&self) -> Option<&SplitStep> {
        self.steps.iter().find_map(|s| match s {
            Step::Split(s) => Some(s),
            _ => None,
        })
    }

    fn check(&self) -> Result<(), Error> {
        let step_err = |i: usize, msg: String| Error::Config(format!("steps[{i}]: {msg}"));
        let err = |i: usize, msg: String| Err(step_err(i, msg));
        if self.target.is_empty() {
            return Err(Error::Config("target must not be empty".into()));
        }
        let mut split_at = None;
        for (i, step) in self.steps.iter().enumerate() {
            match step {
                Step::Split(s) => {
                    if split_at.is_some() {
                        return err(i, "`split` must appear exactly once".into());
                    }
                    split_at = Some(i);
                    match (&s.by, s.seed) {
                        (Some(_), Some(_)) => {
                            return err(
                                i,
                                "split.seed is not allowed with split.by (the split is not shuffled)"
                                    .into(),
                            );
                        }
                        (None, None) => {
                            return err(i, "split.seed is required without split.by".into());
                        }
                        (Some(b), None) if b.is_empty() => {
                            return err(i, "split.by must not be empty".into());
                        }
                        _ => {}
                    }
                    let ratio_ok = |r: f64| r > 0.0 && r < 1.0;
                    if !ratio_ok(s.test) {
                        return err(i, format!("split.test {} must be in (0, 1)", s.test));
                    }
                    if let Some(v) = s.validation
                        && (!ratio_ok(v) || s.test + v >= 1.0)
                    {
                        return err(
                            i,
                            format!(
                                "split.validation {v} must be in (0, 1) with test + validation < 1"
                            ),
                        );
                    }
                }
                s if matches!(s, Step::Lag(_) | Step::Window(_) | Step::Diff(_))
                    && split_at.is_some() =>
                {
                    return err(
                        i,
                        format!(
                            "`{}` must come before `split`: series steps see the whole history",
                            s.name()
                        ),
                    );
                }
                s if s.is_fitted() && split_at.is_none() => {
                    return err(
                        i,
                        format!(
                            "`{}` must come after `split`: fitted steps are fitted on the training split only",
                            s.name()
                        ),
                    );
                }
                Step::Select(s) => {
                    if s.columns.is_empty() {
                        return err(i, "select.columns must not be empty".into());
                    }
                    let mut seen = HashSet::with_capacity(s.columns.len());
                    for col in &s.columns {
                        if !seen.insert(col.as_str()) {
                            return err(
                                i,
                                format!("select.columns contains duplicate column `{col}`"),
                            );
                        }
                    }
                }
                Step::Filter(f) => {
                    let unary = matches!(f.op, FilterOp::IsNull | FilterOp::NotNull);
                    match (&f.value, unary) {
                        (Some(_), true) => {
                            return err(
                                i,
                                "filter.value is not allowed with is_null/not_null".into(),
                            );
                        }
                        (None, false) => return err(i, "filter.value is required".into()),
                        (Some(v), false) if !(v.is_number() || v.is_string() || v.is_boolean()) => {
                            return err(i, "filter.value must be a number, string or bool".into());
                        }
                        _ => {}
                    }
                }
                Step::Impute(s) => match (s.strategy, &s.value) {
                    (ImputeStrategy::Constant, None) => {
                        return err(i, "impute.value is required with strategy constant".into());
                    }
                    (ImputeStrategy::Constant, Some(v)) if !(v.is_number() || v.is_string()) => {
                        return err(i, "impute.value must be a number or string".into());
                    }
                    (ImputeStrategy::Mean | ImputeStrategy::Median, Some(_)) => {
                        return err(
                            i,
                            "impute.value is only allowed with strategy constant".into(),
                        );
                    }
                    _ => {}
                },
                Step::Lag(s) => s.check().map_err(|m| step_err(i, m))?,
                Step::Window(s) => s.check().map_err(|m| step_err(i, m))?,
                Step::Diff(s) => s.check().map_err(|m| step_err(i, m))?,
                Step::Calendar(s) => s.check(&self.target).map_err(|m| step_err(i, m))?,
                _ => {}
            }
        }
        let Some(split) = self.split() else {
            return Err(Error::Config("steps: a `split` step is required".into()));
        };
        if split.by.is_none()
            && self
                .steps
                .iter()
                .any(|s| matches!(s, Step::Lag(_) | Step::Window(_) | Step::Diff(_)))
        {
            return Err(Error::Config(
                "steps: `lag`, `window` and `diff` need a time-ordered `split.by` (a shuffled split leaks test targets into train features)".into(),
            ));
        }
        Ok(())
    }
}

/// Features output port (`kind: features`, `format: parquet`).
fn features_port(name: &'static str) -> Port {
    Port::new(name, ArtifactKind::Features).with_format("parquet")
}

/// `std/preprocess.tabular` block.
pub(crate) struct PreprocessTabular(BlockSpec);

impl PreprocessTabular {
    pub(crate) fn new() -> Self {
        let spec = BlockSpec::new("std/preprocess.tabular", "0.2.0", Stage::Preprocess)
            .with_input(Port::new(INPUT, ArtifactKind::Dataset).with_format("parquet"))
            .with_output(features_port(TRAIN))
            .with_output(features_port(TEST))
            .with_output(Port::new(TRANSFORM, ArtifactKind::Transform).with_format("json"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<PreprocessConfig>());
        Self(spec)
    }
}

/// Column types the preprocess steps support, as listed in error messages.
const SUPPORTED_TYPES: &str = "bool, int64, float64, string, date32, timestamp";

/// Maps every Arrow field of `schema` into the supported [`Column`] subset.
fn columns_from_schema(schema: &Schema, target: &str) -> Result<Vec<Column>, Error> {
    schema
        .fields()
        .iter()
        .map(|f| {
            let ty = ColumnType::from_data_type(f.data_type()).ok_or_else(|| {
                if f.name() == target {
                    Error::Runtime(format!(
                        "target column `{}` has unsupported type `{}`; supported types are {SUPPORTED_TYPES}",
                        f.name(),
                        f.data_type()
                    ))
                } else {
                    Error::Runtime(format!(
                        "column `{}` has unsupported type `{}`; supported types are {SUPPORTED_TYPES} — use a `select` step before the first time-series step or `split` to exclude it",
                        f.name(),
                        f.data_type()
                    ))
                }
            })?;
            Ok(Column {
                name: f.name().clone(),
                ty,
            })
        })
        .collect()
}

/// Writes a single partition batch to `<workdir>/<port>/data.parquet`.
fn write_partition(
    workdir: &Path,
    port: &str,
    batch: RecordBatch,
    source: &Path,
    cancel: &CancelToken,
) -> Result<PathBuf, Error> {
    let dir = workdir.join(port);
    std::fs::create_dir_all(&dir).map_err(|e| Error::Runtime(format!("{}: {e}", dir.display())))?;
    let path = dir.join(DATA_FILE);
    let schema = batch.schema();
    let iter = RecordBatchIterator::new([Ok(batch)], schema);
    write_parquet(iter, &path, source, cancel)?;
    Ok(path)
}

fn features_manifest(target: &str, io_schema: &serde_json::Value) -> Manifest {
    Manifest::new(ArtifactKind::Features, "parquet")
        .with_metadata_entry("target", json!(target))
        .with_io_schema(io_schema.clone())
}

fn execute_blocking(
    cfg: PreprocessConfig,
    in_file: PathBuf,
    workdir: PathBuf,
    cancel: CancelToken,
) -> Result<OutputDrafts, Error> {
    let mut batch = read_parquet_batch(&in_file, &cancel)?;
    if batch.schema().index_of(&cfg.target).is_err() {
        return Err(Error::Runtime(format!(
            "target column `{}` not found in input dataset",
            cfg.target
        )));
    }

    let Some((split_pos, split_step)) = cfg.steps.iter().enumerate().find_map(|(i, s)| match s {
        Step::Split(sp) => Some((i, sp)),
        _ => None,
    }) else {
        return Err(Error::Config("steps: a `split` step is required".into()));
    };
    let (before_split, after_split) = (&cfg.steps[..split_pos], &cfg.steps[split_pos + 1..]);

    let mut fitted_steps = Vec::new();
    // Replay starts at the first replayed step: its outputs are not in the raw inference input.
    let mut transform_input = None;

    for step in before_split {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(fitted) = step.replayed() {
            if transform_input.is_none() {
                transform_input = Some(columns_from_schema(batch.schema().as_ref(), &cfg.target)?);
            }
            batch = fitted.apply(&batch)?;
            fitted_steps.push(fitted);
            continue;
        }
        match step {
            Step::Select(_) => {
                let fitted = steps::fit(step, &cfg.target, &batch)?;
                batch = fitted.apply(&batch)?;
                fitted_steps.push(fitted);
            }
            Step::Filter(f) => {
                batch = steps::filter(f, &batch)?;
            }
            _ => {}
        }
    }

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let transform_input = match transform_input {
        Some(cols) => cols,
        None => columns_from_schema(batch.schema().as_ref(), &cfg.target)?,
    };
    let mut splits = split::split_batch(&batch, split_step)?;

    for step in after_split {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        match step {
            Step::Filter(f) => {
                splits.map(|b| steps::filter(f, b))?;
                splits.check_non_empty()?;
            }
            Step::Select(_) | Step::Impute(_) | Step::Scale(_) | Step::Encode(_) => {
                let fitted = steps::fit(step, &cfg.target, &splits.train)?;
                splits.map(|b| fitted.apply(b))?;
                fitted_steps.push(fitted);
            }
            Step::Calendar(s) => {
                let fitted = FittedStep::Calendar(s.clone());
                splits.map(|b| fitted.apply(b))?;
                fitted_steps.push(fitted);
            }
            Step::Split(_) | Step::Lag(_) | Step::Window(_) | Step::Diff(_) => {}
        }
    }

    let output_cols = columns_from_schema(splits.train.schema().as_ref(), &cfg.target)?;
    let (targets, features): (Vec<_>, Vec<_>) = output_cols
        .iter()
        .cloned()
        .partition(|c| c.name == cfg.target);
    let target_col = targets.into_iter().next().ok_or_else(|| {
        Error::Runtime(format!(
            "target column `{}` missing after preprocessing",
            cfg.target
        ))
    })?;

    let features_io = json!({
        "features": features,
        "target": target_col,
    });

    let mut drafts = OutputDrafts::new();
    for (port, part) in [
        (TRAIN, Some(splits.train)),
        (TEST, Some(splits.test)),
        (VALIDATION, splits.validation),
    ] {
        let Some(part) = part else { continue };
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let path = write_partition(&workdir, port, part, &in_file, &cancel)?;
        drafts = drafts.with(
            port,
            OutputDraft::new(
                features_manifest(&cfg.target, &features_io),
                DraftPayload::File(path),
            ),
        );
    }

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let transform_dir = workdir.join(TRANSFORM);
    std::fs::create_dir_all(&transform_dir)
        .map_err(|e| Error::Runtime(format!("{}: {e}", transform_dir.display())))?;
    let transform_path = transform_dir.join(TRANSFORM_FILE);
    let transform = FittedTransform::new(cfg.target.clone(), transform_input.clone(), fitted_steps);
    let transform_bytes = transform.to_json()?;
    std::fs::write(&transform_path, transform_bytes)
        .map_err(|e| Error::Runtime(format!("{}: {e}", transform_path.display())))?;

    let transform_manifest = Manifest::new(ArtifactKind::Transform, "json").with_io_schema(json!({
        "input": transform_input,
        "output": output_cols,
    }));

    Ok(drafts.with(
        TRANSFORM,
        OutputDraft::new(transform_manifest, DraftPayload::File(transform_path)),
    ))
}

impl Block for PreprocessTabular {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> {
        PreprocessConfig::parse(config).map(|_| ())
    }

    fn resolve_ports(&self, config: &serde_json::Value) -> Result<ResolvedPorts, Error> {
        let cfg = PreprocessConfig::parse(config)?;
        let mut ports = ResolvedPorts::from(self.spec());
        if cfg.split().and_then(|s| s.validation).is_some() {
            ports.outputs.push(features_port(VALIDATION));
        }
        Ok(ports)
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
            let cfg = PreprocessConfig::parse(ctx.config())?;
            let data = inputs.get(INPUT)?;
            let in_dir = ctx.workdir().join("in");
            ctx.store().fetch(&data.id(), &in_dir).await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let in_file = in_dir.join(DATA_FILE);
            let workdir = ctx.workdir().to_path_buf();
            let cancel = ctx.cancel().clone();
            let drafts = blocking(move || execute_blocking(cfg, in_file, workdir, cancel)).await?;
            Ok(BlockOutcome::Produced(drafts))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use arrow_array::{
        Array, ArrayRef, Float64Array, Int32Array, Int64Array, StringArray,
        TimestampMillisecondArray,
    };
    use arrow_schema::{DataType, TimeUnit};
    use mallops_core::{
        Artifact, ArtifactId, ArtifactStore, CachePolicy, CancelSource, MemorySecretProvider,
        MemoryStore, PayloadFile, PayloadSource, RelPath, RunId,
    };
    use serde_json::json;

    use super::*;

    fn cfg(steps: serde_json::Value) -> Result<PreprocessConfig, Error> {
        PreprocessConfig::parse(&json!({ "target": "y", "steps": steps }))
    }

    fn config_err(steps: serde_json::Value) -> String {
        match cfg(steps) {
            Err(Error::Config(m)) => m,
            other => panic!("expected Error::Config, got {other:?}"),
        }
    }

    fn sample_batch(n: usize) -> RecordBatch {
        let ids: Vec<i64> = (0..n as i64).collect();
        let scores: Vec<f64> = (0..n).map(|i| (i as f64) * 1.5).collect();
        let cats: Vec<String> = (0..n).map(|i| format!("c{}", i % 3)).collect();
        let targets: Vec<i64> = (0..n as i64).map(|i| i % 2).collect();
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("score", Arc::new(Float64Array::from(scores)) as _),
            ("cat", Arc::new(StringArray::from(cats)) as _),
            ("y", Arc::new(Int64Array::from(targets)) as _),
        ])
        .unwrap()
    }

    async fn store_dataset(store: &Arc<MemoryStore>, batch: &RecordBatch) -> Inputs {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATA_FILE);
        let cancel = CancelSource::new().token();
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, &path, &path, &cancel).unwrap();

        let manifest = Manifest::new(ArtifactKind::Dataset, "parquet");
        let id = store
            .put(manifest.clone(), PayloadSource::File(&path))
            .await
            .unwrap();
        Inputs::new().with(INPUT, Artifact::new(id, manifest))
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

    fn read_ids(draft: &OutputDraft) -> Vec<i64> {
        let DraftPayload::File(path) = &draft.payload else {
            panic!("expected DraftPayload::File");
        };
        let cancel = CancelSource::new().token();
        let batch = read_parquet_batch(path, &cancel).unwrap();
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        col.values().to_vec()
    }

    async fn run_block(
        store: &Arc<MemoryStore>,
        inputs: &Inputs,
        config: serde_json::Value,
    ) -> (tempfile::TempDir, OutputDrafts) {
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(workdir.path().to_path_buf(), Arc::clone(store), config);
        let BlockOutcome::Produced(drafts) = PreprocessTabular::new()
            .run(&ctx, inputs.clone())
            .await
            .unwrap()
        else {
            panic!("expected Produced");
        };
        (workdir, drafts)
    }

    #[tokio::test]
    async fn preprocess_timestamp_column_filtered_and_kept_in_output() {
        let store = Arc::new(MemoryStore::new());
        let ts: Vec<i64> = (0..10)
            .map(|i| 1_704_067_200_000 + i * 86_400_000)
            .collect();
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from((0..10).collect::<Vec<i64>>())) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")) as _,
            ),
            ("score", Arc::new(Float64Array::from(vec![1.0; 10])) as _),
            ("y", Arc::new(Int64Array::from(vec![0; 10])) as _),
        ])
        .unwrap();
        let inputs = store_dataset(&store, &batch).await;
        let config = json!({
            "target": "y",
            "steps": [
                { "filter": { "column": "ts", "op": "ge", "value": "2024-01-03T00:00:00+00:00" } },
                { "split": { "test": 0.25, "seed": 7 } },
                { "scale": { "method": "standard", "columns": ["score"] } },
            ]
        });
        let (_w, drafts) = run_block(&store, &inputs, config).await;
        let mut ids = Vec::new();
        for port in [TRAIN, TEST] {
            let DraftPayload::File(path) = &drafts.get(port).unwrap().payload else {
                panic!("expected DraftPayload::File");
            };
            let out = read_parquet_batch(path, &CancelSource::new().token()).unwrap();
            let idx = out.schema().index_of("ts").unwrap();
            assert_eq!(
                out.schema().field(idx).data_type(),
                &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
            );
            ids.extend(read_ids(drafts.get(port).unwrap()));
        }
        ids.sort_unstable();
        assert_eq!(ids, (2..10).collect::<Vec<i64>>());
    }

    #[test]
    fn preprocess_steps_config_parses_every_step() {
        let c = cfg(json!([
            { "select": { "columns": ["a", "b"] } },
            { "filter": { "column": "a", "op": "gt", "value": 0 } },
            { "filter": { "column": "b", "op": "not_null" } },
            { "split": { "test": 0.2, "validation": 0.1, "seed": 42 } },
            { "impute": { "strategy": "median" } },
            { "impute": { "strategy": "constant", "value": "n/a", "columns": ["b"] } },
            { "scale": { "method": "minmax" } },
            { "encode": { "method": "one_hot", "columns": ["b"] } },
        ]))
        .unwrap();
        assert_eq!(c.steps.len(), 8);
        assert_eq!(
            c.split(),
            Some(&SplitStep {
                test: 0.2,
                validation: Some(0.1),
                seed: Some(42),
                by: None
            })
        );
    }

    #[test]
    fn preprocess_steps_config_rejects_invalid() {
        let split = json!({ "split": { "test": 0.2, "seed": 1 } });
        for (steps, needle) in [
            (json!([]), "`split` step is required"),
            (json!([split, split]), "exactly once"),
            (
                json!([{ "scale": { "method": "standard" } }, split]),
                "after `split`",
            ),
            (
                json!([{ "split": { "test": 1.0, "seed": 1 } }]),
                "split.test",
            ),
            (
                json!([{ "split": { "test": 0.5, "validation": 0.5, "seed": 1 } }]),
                "split.validation",
            ),
            (
                json!([split, { "impute": { "strategy": "constant" } }]),
                "required with strategy constant",
            ),
            (
                json!([split, { "impute": { "strategy": "mean", "value": 1 } }]),
                "only allowed",
            ),
            (
                json!([{ "filter": { "column": "a", "op": "eq" } }, split]),
                "filter.value is required",
            ),
            (
                json!([{ "filter": { "column": "a", "op": "is_null", "value": 1 } }, split]),
                "not allowed",
            ),
            (
                json!([{ "select": { "columns": [] } }, split]),
                "must not be empty",
            ),
            (
                json!([{ "select": { "columns": ["a", "a"] } }, split]),
                "duplicate column",
            ),
            (
                json!([split, { "scale": { "method": "robust" } }]),
                "unknown variant",
            ),
            (
                json!([split, { "encode": { "method": "ordinal", "extra": 1 } }]),
                "unknown field",
            ),
        ] {
            let msg = config_err(steps.clone());
            assert!(msg.contains(needle), "{steps}: {msg}");
        }
        assert!(matches!(
            PreprocessConfig::parse(&json!({ "steps": [split] })),
            Err(Error::Config(_))
        ));
    }

    #[test]
    fn preprocess_split_seed_by_exclusive_in_config() {
        for (split, msg) in [
            (
                json!({ "test": 0.2, "by": "ts", "seed": 1 }),
                "not allowed with split.by",
            ),
            (json!({ "test": 0.2 }), "split.seed is required"),
            (
                json!({ "test": 0.2, "by": "" }),
                "split.by must not be empty",
            ),
        ] {
            let e =
                PreprocessConfig::parse(&json!({ "target": "y", "steps": [{ "split": split }] }))
                    .unwrap_err();
            assert!(matches!(&e, Error::Config(m) if m.contains(msg)), "{e}");
        }
        PreprocessConfig::parse(
            &json!({ "target": "y", "steps": [{ "split": { "test": 0.2, "by": "ts" } }] }),
        )
        .unwrap();
    }

    #[test]
    fn preprocess_validation_split_port_only_when_configured() {
        let block = PreprocessTabular::new();
        let outputs = |split: serde_json::Value| -> Vec<String> {
            let c = json!({ "target": "y", "steps": [{ "split": split }] });
            block
                .resolve_ports(&c)
                .unwrap()
                .outputs
                .iter()
                .map(|p| p.name.to_string())
                .collect()
        };
        assert_eq!(
            outputs(json!({ "test": 0.2, "seed": 1 })),
            [TRAIN, TEST, TRANSFORM]
        );
        assert_eq!(
            outputs(json!({ "test": 0.2, "validation": 0.1, "seed": 1 })),
            [TRAIN, TEST, TRANSFORM, VALIDATION]
        );
    }

    #[tokio::test]
    async fn preprocess_deterministic_seed() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_dataset(&store, &sample_batch(20)).await;

        let cfg_seed_42 = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "seed": 42 } }]
        });
        let cfg_seed_99 = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "seed": 99 } }]
        });

        let (_w1, d1) = run_block(&store, &inputs, cfg_seed_42.clone()).await;
        let (_w2, d2) = run_block(&store, &inputs, cfg_seed_42).await;
        let (_w3, d3) = run_block(&store, &inputs, cfg_seed_99).await;

        for port in [TRAIN, TEST, TRANSFORM] {
            assert_eq!(
                draft_artifact_id(d1.get(port).unwrap()),
                draft_artifact_id(d2.get(port).unwrap()),
                "same seed must produce identical ArtifactId for {port}"
            );
        }
        assert_ne!(
            draft_artifact_id(d1.get(TRAIN).unwrap()),
            draft_artifact_id(d3.get(TRAIN).unwrap()),
            "different seed must produce different train split"
        );
        assert_ne!(
            draft_artifact_id(d1.get(TEST).unwrap()),
            draft_artifact_id(d3.get(TEST).unwrap()),
            "different seed must produce different test split"
        );

        // With validation configured as well.
        let cfg_val_42 = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "validation": 0.2, "seed": 42 } }]
        });
        let cfg_val_99 = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "validation": 0.2, "seed": 99 } }]
        });
        let (_wv1, dv1) = run_block(&store, &inputs, cfg_val_42.clone()).await;
        let (_wv2, dv2) = run_block(&store, &inputs, cfg_val_42).await;
        let (_wv3, dv3) = run_block(&store, &inputs, cfg_val_99).await;

        for port in [TRAIN, VALIDATION, TEST, TRANSFORM] {
            assert_eq!(
                draft_artifact_id(dv1.get(port).unwrap()),
                draft_artifact_id(dv2.get(port).unwrap()),
                "same seed with validation must produce identical ArtifactId for {port}"
            );
        }
        assert_ne!(
            draft_artifact_id(dv1.get(VALIDATION).unwrap()),
            draft_artifact_id(dv3.get(VALIDATION).unwrap()),
            "different seed must produce different validation split"
        );
    }

    #[tokio::test]
    async fn preprocess_manifest_metadata() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_dataset(&store, &sample_batch(10)).await;
        let config = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "validation": 0.2, "seed": 7 } }]
        });

        let block = PreprocessTabular::new();
        let ports = block.resolve_ports(&config).unwrap();
        let (_w, drafts) = run_block(&store, &inputs, config).await;

        let expected_features_io = json!({
            "features": [
                { "name": "id", "type": "int64" },
                { "name": "score", "type": "float64" },
                { "name": "cat", "type": "string" }
            ],
            "target": { "name": "y", "type": "int64" }
        });
        for port in [TRAIN, VALIDATION, TEST] {
            let draft = drafts.get(port).expect("partition draft");
            assert_eq!(draft.manifest.kind, ArtifactKind::Features);
            assert_eq!(draft.manifest.format, "parquet");
            assert_eq!(draft.manifest.metadata.get("target"), Some(&json!("y")));
            assert_eq!(draft.manifest.io_schema, Some(expected_features_io.clone()));
            let p = ports.outputs.iter().find(|p| p.name == port).unwrap();
            assert!(p.accepts_manifest(&draft.manifest));
        }

        let transform = drafts.get(TRANSFORM).expect("transform draft");
        assert_eq!(transform.manifest.kind, ArtifactKind::Transform);
        assert_eq!(transform.manifest.format, "json");
        let expected_cols = json!([
            { "name": "id", "type": "int64" },
            { "name": "score", "type": "float64" },
            { "name": "cat", "type": "string" },
            { "name": "y", "type": "int64" }
        ]);
        assert_eq!(
            transform.manifest.io_schema,
            Some(json!({
                "input": expected_cols,
                "output": expected_cols
            }))
        );
        let t_port = ports.outputs.iter().find(|p| p.name == TRANSFORM).unwrap();
        assert!(t_port.accepts_manifest(&transform.manifest));

        let DraftPayload::File(t_path) = &transform.payload else {
            panic!("expected DraftPayload::File");
        };
        let t_json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(t_path).unwrap()).unwrap();
        assert_eq!(t_json["v"], json!(1));
        assert_eq!(t_json["target"], json!("y"));
        assert_eq!(t_json["input"], expected_cols);
        assert_eq!(t_json["steps"], json!([]));
    }

    #[tokio::test]
    async fn preprocess_validation_split() {
        let store = Arc::new(MemoryStore::new());
        let n = 20usize;
        let inputs = store_dataset(&store, &sample_batch(n)).await;
        let all_ids: BTreeSet<i64> = (0..n as i64).collect();

        // Without validation: validation port absent, train+test disjoint and complete.
        let cfg_no_val = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "seed": 42 } }]
        });
        let (_w1, d_no_val) = run_block(&store, &inputs, cfg_no_val).await;
        assert!(d_no_val.get(VALIDATION).is_none());

        let train_no_val = read_ids(d_no_val.get(TRAIN).unwrap());
        let test_no_val = read_ids(d_no_val.get(TEST).unwrap());
        assert_eq!(test_no_val.len(), 4);
        assert_eq!(train_no_val.len(), 16);
        assert!(train_no_val.windows(2).all(|w| w[0] < w[1]));
        assert!(test_no_val.windows(2).all(|w| w[0] < w[1]));
        let union_no_val: BTreeSet<i64> = train_no_val
            .iter()
            .chain(test_no_val.iter())
            .copied()
            .collect();
        assert_eq!(union_no_val, all_ids);

        // With validation and the same seed: test is unchanged, all three partitions are disjoint
        // and sorted by original index, covering every row.
        let cfg_with_val = json!({
            "target": "y",
            "steps": [{ "split": { "test": 0.2, "validation": 0.25, "seed": 42 } }]
        });
        let (_w2, d_with_val) = run_block(&store, &inputs, cfg_with_val).await;
        let train_v = read_ids(d_with_val.get(TRAIN).unwrap());
        let val_v = read_ids(d_with_val.get(VALIDATION).unwrap());
        let test_v = read_ids(d_with_val.get(TEST).unwrap());

        assert_eq!(test_v, test_no_val);
        assert_eq!(
            draft_artifact_id(d_with_val.get(TEST).unwrap()),
            draft_artifact_id(d_no_val.get(TEST).unwrap())
        );
        assert_eq!(val_v.len(), 5);
        assert_eq!(train_v.len(), 11);
        assert!(train_v.windows(2).all(|w| w[0] < w[1]));
        assert!(val_v.windows(2).all(|w| w[0] < w[1]));
        assert!(test_v.windows(2).all(|w| w[0] < w[1]));

        let mut union_v = BTreeSet::new();
        for id in train_v.iter().chain(val_v.iter()).chain(test_v.iter()) {
            assert!(union_v.insert(*id), "duplicate row id {id}");
        }
        assert_eq!(union_v, all_ids);

        // Empty partition errors.
        let small_inputs = store_dataset(&store, &sample_batch(3)).await;
        let block = PreprocessTabular::new();
        for (data, split_cfg, needle) in [
            (
                small_inputs.clone(),
                json!({ "test": 0.2, "seed": 1 }),
                "empty `test`",
            ),
            (
                small_inputs,
                json!({ "test": 0.4, "validation": 0.2, "seed": 1 }),
                "empty `validation`",
            ),
            (
                store_dataset(&store, &sample_batch(0)).await,
                json!({ "test": 0.2, "seed": 1 }),
                "empty dataset",
            ),
        ] {
            let workdir = tempfile::tempdir().unwrap();
            let (ctx, _c) = make_ctx(
                workdir.path().to_path_buf(),
                Arc::clone(&store),
                json!({ "target": "y", "steps": [{ "split": split_cfg }] }),
            );
            let err = block.run(&ctx, data).await.unwrap_err();
            assert!(
                matches!(&err, Error::Runtime(m) if m.contains(needle)),
                "expected Runtime containing {needle:?}, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn preprocess_run_errors_cancellation_and_cache_policy() {
        let store = Arc::new(MemoryStore::new());
        let block = PreprocessTabular::new();

        // Default cache policy: Deterministic without extra_hash.
        let workdir = tempfile::tempdir().unwrap();
        let cfg = json!({ "target": "y", "steps": [{ "split": { "test": 0.2, "seed": 1 } }] });
        let (ctx, cancel) = make_ctx(
            workdir.path().to_path_buf(),
            Arc::clone(&store),
            cfg.clone(),
        );
        assert_eq!(
            block.cache_policy(&ctx).await.unwrap(),
            CachePolicy::Deterministic { extra_hash: None }
        );

        // Cancellation before run returns Error::Cancelled.
        let inputs = store_dataset(&store, &sample_batch(10)).await;
        cancel.cancel();
        let err = block.run(&ctx, inputs.clone()).await.unwrap_err();
        assert!(matches!(err, Error::Cancelled), "got {err:?}");

        // Missing target column.
        let workdir2 = tempfile::tempdir().unwrap();
        let (ctx2, _c2) = make_ctx(
            workdir2.path().to_path_buf(),
            Arc::clone(&store),
            json!({ "target": "missing", "steps": [{ "split": { "test": 0.2, "seed": 1 } }] }),
        );
        let err = block.run(&ctx2, inputs).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("missing")),
            "got {err:?}"
        );

        // Unsupported Arrow type suggests `select`.
        let bad_batch = RecordBatch::try_from_iter([
            (
                "i32col",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0, 1, 0, 1, 0])) as _),
        ])
        .unwrap();
        let bad_inputs = store_dataset(&store, &bad_batch).await;
        let workdir3 = tempfile::tempdir().unwrap();
        let (ctx3, _c3) = make_ctx(
            workdir3.path().to_path_buf(),
            Arc::clone(&store),
            cfg.clone(),
        );
        let err = block.run(&ctx3, bad_inputs).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("select") && m.contains("i32col")),
            "got {err:?}"
        );

        // Unsupported target type gets a dedicated message (does not suggest `select`).
        let bad_target = RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            ),
            ("y", Arc::new(Int32Array::from(vec![0, 1, 0, 1, 0])) as _),
        ])
        .unwrap();
        let bad_target_inputs = store_dataset(&store, &bad_target).await;
        let workdir4 = tempfile::tempdir().unwrap();
        let (ctx4, _c4) = make_ctx(workdir4.path().to_path_buf(), Arc::clone(&store), cfg);
        let err = block.run(&ctx4, bad_target_inputs).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("target column `y`") && !m.contains("select")),
            "got {err:?}"
        );

        // Post-split filter that empties a partition errors with the shared message.
        let inputs2 = store_dataset(&store, &sample_batch(10)).await;
        let workdir5 = tempfile::tempdir().unwrap();
        let (ctx5, _c5) = make_ctx(
            workdir5.path().to_path_buf(),
            Arc::clone(&store),
            json!({
                "target": "y",
                "steps": [
                    { "split": { "test": 0.2, "seed": 1 } },
                    { "filter": { "column": "id", "op": "gt", "value": 999 } }
                ]
            }),
        );
        let err = block.run(&ctx5, inputs2).await.unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("empty `train` partition")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn preprocess_scale_fits_on_train_only() {
        let store = Arc::new(MemoryStore::new());
        // Skewed values so train-only mean differs from full-dataset mean.
        let x_vals: Vec<f64> = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 1000.0];
        let y_vals: Vec<i64> = vec![0, 1, 0, 1, 0, 1, 0, 1, 0, 1];
        let batch = RecordBatch::try_from_iter([
            ("x", Arc::new(Float64Array::from(x_vals)) as ArrayRef),
            ("y", Arc::new(Int64Array::from(y_vals)) as _),
        ])
        .unwrap();
        let inputs = store_dataset(&store, &batch).await;

        // Raw split with the same seed gives the exact train values used for fitting.
        let (_w_raw, d_raw) = run_block(
            &store,
            &inputs,
            json!({
                "target": "y",
                "steps": [{ "split": { "test": 0.2, "seed": 42 } }]
            }),
        )
        .await;
        let DraftPayload::File(raw_train_path) = &d_raw.get(TRAIN).unwrap().payload else {
            panic!("expected file");
        };
        let raw_train = read_parquet_batch(raw_train_path, &CancelSource::new().token()).unwrap();
        let raw_x = raw_train
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let train_vals: Vec<f64> = raw_x.values().to_vec();
        let mean = train_vals.iter().sum::<f64>() / train_vals.len() as f64;
        let var =
            train_vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / train_vals.len() as f64;
        let std = var.sqrt();

        // Now run with standard scaling after split.
        let (_w_scaled, d_scaled) = run_block(
            &store,
            &inputs,
            json!({
                "target": "y",
                "steps": [
                    { "split": { "test": 0.2, "seed": 42 } },
                    { "scale": { "method": "standard" } }
                ]
            }),
        )
        .await;

        let DraftPayload::File(t_path) = &d_scaled.get(TRANSFORM).unwrap().payload else {
            panic!("expected file");
        };
        let t_json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(t_path).unwrap()).unwrap();
        let params = &t_json["steps"][0]["scale"]["params"]["x"];
        let offset = params["offset"].as_f64().unwrap();
        let scale = params["scale"].as_f64().unwrap();
        assert!((offset - mean).abs() < 1e-9, "offset={offset}, mean={mean}");
        assert!((scale - std).abs() < 1e-9, "scale={scale}, std={std}");
    }

    fn assert_feature_batches_close(expected: &RecordBatch, actual: &RecordBatch, target: &str) {
        assert_eq!(actual.num_rows(), expected.num_rows());
        let exp_cols: Vec<usize> = expected
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() != target)
            .map(|(i, _)| i)
            .collect();
        let act_cols: Vec<usize> = actual
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() != target)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(act_cols.len(), exp_cols.len());

        for (&ei, &ai) in exp_cols.iter().zip(&act_cols) {
            let ef = expected.schema().field(ei).clone();
            let af = actual.schema().field(ai).clone();
            assert_eq!(af.name(), ef.name());
            assert_eq!(af.data_type(), ef.data_type());
            let ea = expected.column(ei);
            let aa = actual.column(ai);
            match ef.data_type() {
                arrow_schema::DataType::Float64 => {
                    let e = ea.as_any().downcast_ref::<Float64Array>().unwrap();
                    let a = aa.as_any().downcast_ref::<Float64Array>().unwrap();
                    for row in 0..expected.num_rows() {
                        assert_eq!(
                            a.is_null(row),
                            e.is_null(row),
                            "col {} row {row}",
                            ef.name()
                        );
                        if e.is_valid(row) {
                            assert!(
                                (a.value(row) - e.value(row)).abs() <= 1e-12,
                                "col {} row {row}: actual={} expected={}",
                                ef.name(),
                                a.value(row),
                                e.value(row)
                            );
                        }
                    }
                }
                arrow_schema::DataType::Int64 => {
                    let e = ea.as_any().downcast_ref::<Int64Array>().unwrap();
                    let a = aa.as_any().downcast_ref::<Int64Array>().unwrap();
                    for row in 0..expected.num_rows() {
                        assert_eq!(
                            a.is_null(row),
                            e.is_null(row),
                            "col {} row {row}",
                            ef.name()
                        );
                        if e.is_valid(row) {
                            assert_eq!(a.value(row), e.value(row), "col {} row {row}", ef.name());
                        }
                    }
                }
                dt => panic!("unexpected feature column type {dt:?}"),
            }
        }
    }

    #[tokio::test]
    async fn transform_roundtrip_matches_block_test_split() {
        let store = Arc::new(MemoryStore::new());
        let ages = Int64Array::from(vec![
            Some(20),
            None,
            Some(30),
            Some(40),
            None,
            Some(50),
            Some(25),
            Some(35),
            None,
            Some(45),
            Some(22),
            Some(38),
            None,
            Some(28),
            Some(33),
        ]);
        let scores = Float64Array::from(vec![
            Some(1.5),
            Some(2.5),
            None,
            Some(4.0),
            Some(5.5),
            None,
            Some(3.0),
            Some(7.5),
            Some(2.0),
            None,
            Some(6.0),
            Some(8.5),
            Some(4.5),
            None,
            Some(9.0),
        ]);
        let cities = StringArray::from(vec![
            Some("rome"),
            Some("paris"),
            Some("berlin"),
            None,
            Some("rome"),
            Some("paris"),
            Some("rome"),
            None,
            Some("berlin"),
            Some("paris"),
            Some("rome"),
            Some("berlin"),
            Some("paris"),
            None,
            Some("rome"),
        ]);
        let targets = Int64Array::from(vec![0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0]);
        let dataset = RecordBatch::try_from_iter([
            ("age", Arc::new(ages) as ArrayRef),
            ("score", Arc::new(scores) as _),
            ("city", Arc::new(cities) as _),
            ("y", Arc::new(targets) as _),
        ])
        .unwrap();

        let inputs = store_dataset(&store, &dataset).await;
        let split_step = SplitStep {
            test: 0.2,
            validation: None,
            seed: Some(42),
            by: None,
        };
        let config = json!({
            "target": "y",
            "steps": [
                { "split": { "test": split_step.test, "seed": split_step.seed } },
                { "impute": { "strategy": "median" } },
                { "scale": { "method": "standard" } },
                { "encode": { "method": "one_hot" } }
            ]
        });

        let (_workdir, drafts) = run_block(&store, &inputs, config).await;

        // Commit the transform draft into MemoryStore and materialize it into a fresh directory.
        let transform_draft = drafts.get(TRANSFORM).unwrap();
        let DraftPayload::File(transform_file) = &transform_draft.payload else {
            panic!("expected DraftPayload::File for transform");
        };
        let transform_id = store
            .put(
                transform_draft.manifest.clone(),
                PayloadSource::File(transform_file),
            )
            .await
            .unwrap();
        let fetch_dir = tempfile::tempdir().unwrap();
        store.fetch(&transform_id, fetch_dir.path()).await.unwrap();
        let loaded = FittedTransform::from_dir(fetch_dir.path()).unwrap();

        // Read the preprocessed test split produced by the block.
        let DraftPayload::File(test_file) = &drafts.get(TEST).unwrap().payload else {
            panic!("expected DraftPayload::File for test");
        };
        let block_test = read_parquet_batch(test_file, &CancelSource::new().token()).unwrap();

        // Reconstruct the exact raw test rows using the same split parameters.
        let raw_test = split::split_batch(&dataset, &split_step).unwrap().test;
        assert!(
            (0..3).any(|c| raw_test.column(c).null_count() > 0),
            "raw test split should contain at least one null"
        );

        // 1. Replay via apply_batch on the raw test batch.
        let from_batch = loaded.apply_batch(&raw_test).unwrap();
        assert_feature_batches_close(&block_test, &from_batch, "y");

        // 2. Replay via apply_json on the same raw test rows without the target column.
        let raw_age = raw_test
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let raw_score = raw_test
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let raw_city = raw_test
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let json_rows: Vec<serde_json::Value> = (0..raw_test.num_rows())
            .map(|r| {
                json!({
                    "age": raw_age.is_valid(r).then(|| raw_age.value(r)),
                    "score": raw_score.is_valid(r).then(|| raw_score.value(r)),
                    "city": raw_city.is_valid(r).then(|| raw_city.value(r)),
                })
            })
            .collect();
        let from_json = loaded
            .apply_json(&serde_json::Value::Array(json_rows))
            .unwrap();
        assert!(
            from_json.schema().index_of("y").is_err(),
            "serving JSON output must not contain target column"
        );
        assert_feature_batches_close(&block_test, &from_json, "y");
    }

    #[test]
    fn preprocess_series_config_rejects_invalid() {
        let by = json!({ "split": { "test": 0.2, "by": "t" } });
        let lag = |extra: serde_json::Value| {
            let mut l = json!({ "column": "x", "lags": [1], "order_by": "t" });
            l.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            json!({ "lag": l })
        };
        let window = |size: u64, aggs: serde_json::Value| json!({ "window": { "column": "x", "size": size, "aggs": aggs, "order_by": "t" } });
        let diff = |periods: serde_json::Value, order: u64| json!({ "diff": { "column": "x", "periods": periods, "order": order, "order_by": "t" } });
        for (steps, needle) in [
            (json!([by, lag(json!({}))]), "must come before `split`"),
            (
                json!([lag(json!({})), { "split": { "test": 0.2, "seed": 1 } }]),
                "time-ordered `split.by`",
            ),
            (
                json!([lag(json!({ "lags": [] })), by]),
                "lag.lags must not be empty",
            ),
            (json!([lag(json!({ "lags": [0] })), by]), ">= 1"),
            (
                json!([lag(json!({ "lags": [2, 2] })), by]),
                "duplicate value 2",
            ),
            (json!([lag(json!({ "order_by": "x" })), by]), "must differ"),
            (
                json!([lag(json!({ "group_by": ["g", "t"] })), by]),
                "must not contain",
            ),
            (
                json!([window(0, json!(["mean"])), by]),
                "window.size must be >= 1",
            ),
            (json!([window(1, json!(["std"])), by]), ">= 2 with `std`"),
            (
                json!([window(3, json!([])), by]),
                "window.aggs must not be empty",
            ),
            (
                json!([window(3, json!(["min", "min"])), by]),
                "duplicate `min`",
            ),
            (
                json!([diff(json!([]), 1), by]),
                "diff.periods must not be empty",
            ),
            (json!([diff(json!([1]), 3), by]), "must be 1 or 2"),
        ] {
            let msg = config_err(steps.clone());
            assert!(msg.contains(needle), "{steps}: {msg}");
        }
        let ok = cfg(json!([
            lag(json!({ "lags": [1, 7], "group_by": ["g"] })),
            window(2, json!(["mean", "std"])),
            diff(json!([1, 2]), 2),
            { "diff": { "column": "x", "periods": [1], "order_by": "t" } },
            by,
        ]))
        .unwrap();
        assert!(matches!(&ok.steps[3], Step::Diff(d) if d.order == 1));
    }

    /// `t` descending in file order (row order must be kept), `y = t^2` (target), `x = t / 2`.
    fn series_dataset(n: i64) -> RecordBatch {
        let t: Vec<i64> = (0..n).rev().collect();
        RecordBatch::try_from_iter([
            ("t", Arc::new(Int64Array::from(t.clone())) as ArrayRef),
            (
                "x",
                Arc::new(Float64Array::from_iter_values(
                    t.iter().map(|&v| v as f64 / 2.0),
                )) as _,
            ),
            (
                "y",
                Arc::new(Int64Array::from_iter_values(t.iter().map(|&v| v * v))) as _,
            ),
        ])
        .unwrap()
    }

    fn series_config() -> serde_json::Value {
        json!({
            "target": "y",
            "steps": [
                { "lag": { "column": "y", "lags": [1], "order_by": "t" } },
                { "window": { "column": "y", "size": 2, "aggs": ["mean", "std"], "order_by": "t" } },
                { "diff": { "column": "x", "periods": [1], "order_by": "t" } },
                { "split": { "test": 0.25, "by": "t" } },
                { "scale": { "method": "standard", "columns": ["x", "x_diff1"] } }
            ]
        })
    }

    #[tokio::test]
    async fn preprocess_series_window_on_target_never_uses_current_row() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_dataset(&store, &series_dataset(12)).await;
        let (_w, drafts) = run_block(&store, &inputs, series_config()).await;
        let cancel = CancelSource::new().token();
        let mut seen = 0;
        for port in [TRAIN, TEST] {
            let DraftPayload::File(path) = &drafts.get(port).unwrap().payload else {
                panic!("expected file");
            };
            let b = read_parquet_batch(path, &cancel).unwrap();
            let col = |n: &str| Arc::clone(b.column_by_name(n).unwrap());
            let (t, y, lag1) = (col("t"), col("y"), col("y_lag1"));
            let (t, y, lag1) = (
                t.as_any().downcast_ref::<Int64Array>().unwrap(),
                y.as_any().downcast_ref::<Int64Array>().unwrap(),
                lag1.as_any().downcast_ref::<Int64Array>().unwrap(),
            );
            let mean2 = col("y_mean2");
            let mean2 = mean2.as_any().downcast_ref::<Float64Array>().unwrap();
            for r in 0..b.num_rows() {
                let tv = t.value(r);
                assert_eq!(y.value(r), tv * tv);
                assert_eq!(lag1.is_valid(r), tv >= 1, "t={tv}");
                if tv >= 1 {
                    assert_eq!(lag1.value(r), (tv - 1) * (tv - 1));
                }
                assert_eq!(mean2.is_valid(r), tv >= 2, "t={tv}");
                if tv >= 2 {
                    let past = ((tv - 1).pow(2) + (tv - 2).pow(2)) as f64 / 2.0;
                    assert_eq!(mean2.value(r), past, "t={tv}: window must stop at t-1");
                }
            }
            // Row order inside each partition is the original one (t descending).
            assert!(t.values().windows(2).all(|w| w[0] > w[1]));
            seen += b.num_rows();
        }
        assert_eq!(seen, 12);
    }

    #[tokio::test]
    async fn transform_replay_with_series_steps_matches_block_test_split() {
        let store = Arc::new(MemoryStore::new());
        let dataset = series_dataset(12);
        let inputs = store_dataset(&store, &dataset).await;
        let (_w, drafts) = run_block(&store, &inputs, series_config()).await;

        let transform = drafts.get(TRANSFORM).unwrap();
        let DraftPayload::File(t_path) = &transform.payload else {
            panic!("expected file");
        };
        let loaded = FittedTransform::from_dir(t_path.parent().unwrap()).unwrap();
        // The replay input is the raw schema, captured before the first series step.
        let raw_cols = json!([
            { "name": "t", "type": "int64" },
            { "name": "x", "type": "float64" },
            { "name": "y", "type": "int64" }
        ]);
        assert_eq!(
            transform.manifest.io_schema.as_ref().unwrap()["input"],
            raw_cols
        );

        let DraftPayload::File(test_file) = &drafts.get(TEST).unwrap().payload else {
            panic!("expected file");
        };
        let block_test = read_parquet_batch(test_file, &CancelSource::new().token()).unwrap();
        // Test = the 3 newest rows (t = 11, 10, 9), first in file order: history is the rest.
        let tail = |b: &RecordBatch| b.slice(0, block_test.num_rows());

        // 1. apply_batch on the raw rows (history + test rows).
        let from_batch = loaded.apply_batch(&dataset).unwrap();
        assert_feature_batches_close(&block_test, &tail(&from_batch), "y");

        // 2. apply_json on the same raw rows, with the target as history.
        let rows: Vec<serde_json::Value> = (0..dataset.num_rows())
            .map(|r| {
                let t = 11 - r as i64;
                json!({ "t": t, "x": t as f64 / 2.0, "y": t * t })
            })
            .collect();
        let from_json = loaded
            .apply_json(&serde_json::Value::Array(rows.clone()))
            .unwrap();
        assert_feature_batches_close(&block_test, &tail(&from_json), "y");

        // 2b. The newest row (the one to predict) carries `"y": null`; its history keeps `y`.
        let mut masked = rows.clone();
        masked[0]["y"] = serde_json::Value::Null;
        let from_masked = loaded
            .apply_json(&serde_json::Value::Array(masked))
            .unwrap();
        assert_feature_batches_close(&block_test, &tail(&from_masked), "y");

        // 3. Without the target there is no history for `lag` on `y`: explicit error, not nulls.
        let no_target: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|mut r| {
                r.as_object_mut().unwrap().remove("y");
                r
            })
            .collect();
        let err = loaded
            .apply_json(&serde_json::Value::Array(no_target))
            .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("lag on target `y` needs history rows")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn preprocess_steps_sequence_full_block_pipeline() {
        let store = Arc::new(MemoryStore::new());
        let dataset = RecordBatch::try_from_iter([
            (
                "drop_me",
                Arc::new(Int32Array::from(vec![1; 12])) as ArrayRef,
            ),
            (
                "num",
                Arc::new(Int64Array::from(vec![
                    Some(-5), // filtered out before split
                    Some(10),
                    Some(20),
                    None,
                    Some(30),
                    Some(40),
                    Some(50),
                    None,
                    Some(60),
                    Some(70),
                    Some(80),
                    Some(90),
                ])) as _,
            ),
            (
                "cat",
                Arc::new(StringArray::from(vec![
                    Some("drop"),
                    Some("b"),
                    Some("a"),
                    None,
                    Some("a"),
                    Some("b"),
                    Some("a"),
                    Some("b"),
                    None,
                    Some("a"),
                    Some("b"),
                    Some("a"),
                ])) as _,
            ),
            (
                "y",
                Arc::new(Int64Array::from(vec![0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1])) as _,
            ),
        ])
        .unwrap();

        let inputs = store_dataset(&store, &dataset).await;
        // Full sequence: select (drops unsupported i32) -> filter -> split -> impute -> scale -> encode.
        let config = json!({
            "target": "y",
            "steps": [
                { "select": { "columns": ["num", "cat"] } },
                { "filter": { "column": "num", "op": "ne", "value": -5 } },
                { "split": { "test": 0.2, "seed": 7 } },
                { "impute": { "strategy": "mean" } },
                { "impute": { "strategy": "constant", "value": "a" } },
                { "scale": { "method": "minmax" } },
                { "encode": { "method": "one_hot" } }
            ]
        });

        let (_workdir, drafts) = run_block(&store, &inputs, config).await;
        let cancel = CancelSource::new().token();
        let DraftPayload::File(train_file) = &drafts.get(TRAIN).unwrap().payload else {
            panic!("expected file");
        };
        let DraftPayload::File(test_file) = &drafts.get(TEST).unwrap().payload else {
            panic!("expected file");
        };
        let train = read_parquet_batch(train_file, &cancel).unwrap();
        let test = read_parquet_batch(test_file, &cancel).unwrap();

        // Filter dropped row 0 (num == -5) and the two null-num rows (null never satisfies `ne`),
        // leaving 9 rows: floor(9 * 0.2) = 1 test, 8 train.
        assert_eq!(test.num_rows(), 1);
        assert_eq!(train.num_rows(), 8);

        let cols: Vec<String> = train
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(cols, vec!["num", "cat=a", "cat=b", "y"]);
        assert_eq!(train.column(0).null_count(), 0);
        assert_eq!(test.column(0).null_count(), 0);
    }

    #[test]
    fn preprocess_calendar_config_validation_and_split_placement() {
        let split = json!({ "split": { "test": 0.2, "seed": 1 } });
        let cal = json!({ "calendar": { "column": "ts", "parts": ["hour", "weekday"] } });
        // Allowed both before and after split without `split.by`.
        assert!(cfg(json!([cal, split])).is_ok());
        assert!(cfg(json!([split, cal])).is_ok());

        for (step, needle) in [
            (
                json!({ "calendar": { "column": "ts", "parts": [] } }),
                "calendar.parts must not be empty",
            ),
            (
                json!({ "calendar": { "column": "ts", "parts": ["hour", "hour"] } }),
                "calendar.parts contains duplicate value hour",
            ),
            (
                json!({ "calendar": { "column": "y", "parts": ["hour"] } }),
                "calendar.column must not be the target",
            ),
            (
                json!({ "calendar": { "column": "", "parts": ["hour"] } }),
                "calendar.column must not be empty",
            ),
        ] {
            let msg = config_err(json!([step, split]));
            assert!(msg.contains(needle), "{msg}");
        }
    }

    #[tokio::test]
    async fn preprocess_calendar_before_and_after_split() {
        let store = Arc::new(MemoryStore::new());
        let ts: Vec<i64> = (0..10).map(|i| 1_704_067_200_000 + i * 3_600_000).collect();
        let batch = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")) as ArrayRef,
            ),
            ("y", Arc::new(Int64Array::from(vec![0; 10])) as _),
        ])
        .unwrap();
        let inputs = store_dataset(&store, &batch).await;

        // Before split with drop_source: transform input still expects raw `ts`.
        let before_cfg = json!({
            "target": "y",
            "steps": [
                { "calendar": { "column": "ts", "parts": ["hour", "weekday"], "drop_source": true } },
                { "split": { "test": 0.2, "seed": 5 } }
            ]
        });
        let (_w1, drafts1) = run_block(&store, &inputs, before_cfg).await;
        let transform1 = drafts1.get(TRANSFORM).unwrap();
        assert_eq!(
            transform1.manifest.io_schema.as_ref().unwrap()["input"],
            json!([
                { "name": "ts", "type": "timestamp" },
                { "name": "y", "type": "int64" }
            ])
        );
        let DraftPayload::File(train_file) = &drafts1.get(TRAIN).unwrap().payload else {
            panic!("expected file");
        };
        let train_batch = read_parquet_batch(train_file, &CancelSource::new().token()).unwrap();
        let cols: Vec<String> = train_batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(cols, ["y", "ts_hour", "ts_weekday"]);

        // After split: also applied to every partition and replayed in transform.
        let after_cfg = json!({
            "target": "y",
            "steps": [
                { "split": { "test": 0.2, "seed": 5 } },
                { "calendar": { "column": "ts", "parts": ["hour"], "drop_source": true } }
            ]
        });
        let (_w2, drafts2) = run_block(&store, &inputs, after_cfg).await;
        let DraftPayload::File(t2_path) = &drafts2.get(TRANSFORM).unwrap().payload else {
            panic!("expected file");
        };
        let loaded = FittedTransform::from_dir(t2_path.parent().unwrap()).unwrap();
        let out = loaded
            .apply_json(&json!([{ "ts": "2024-01-01T07:00:00Z" }]))
            .unwrap();
        assert_eq!(out.schema().fields().len(), 1);
        assert_eq!(out.schema().field(0).name(), "ts_hour");
    }
}
