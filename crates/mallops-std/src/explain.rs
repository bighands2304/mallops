//! `std/explain.permutation`: permutation feature importance of a model on a held-out `features`
//! artifact (FR-EVL-4).
//!
//! The unit of importance is a group of `with.groups` or an input column outside every group.
//! Baseline = one `predict_batch` on the test set. For every unit and repeat the rows of its
//! columns are shuffled together (one Fisher-Yates permutation, on a SplitMix64 stream seeded from
//! `seed` and the unit name, so results do not depend on the unit order), the model is scored
//! again and the importance is the degradation of `metric` against the baseline. The output is a
//! flat `metrics` artifact: `baseline`, `<unit>.importance_mean`, `<unit>.importance_std`.
//!
//! Cost: `(1 + U * R)` `predict_batch` calls (`U` units, `R` repeats). Columns are the model's
//! inputs: without a group, a one-hot encoded feature is split across its columns.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, Context, DraftPayload, Error, Inputs,
    Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::evaluate::{Task, Truth, load_test_set, resolve_target, score};
use crate::has_secret_ref;
use crate::ingest::{DATA_FILE, blocking, parse_config};
use crate::metrics::{CLASSIFICATION_METRICS, LOWER_IS_BETTER, Label, REGRESSION_METRICS};
use crate::predictor::{
    LoadedPredictor, PredictInput, PredictorRegistry, parse_outputs, resolve_for_block,
};
use crate::rng::SplitMix64;

const MODEL: &str = "model";
const TEST: &str = "test";
const EXPLANATION: &str = "explanation";
const EXPLANATION_FILE: &str = "metrics.json";
const MAX_REPEATS: usize = 100;

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct RawConfig {
    /// Metric whose loss measures the importance of a feature. It also tells the task:
    /// `rmse`, `mae` and `r2` for regression, the others for classification.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("enum" = [CLASSIFICATION_METRICS, REGRESSION_METRICS].concat()))
    )]
    metric: String,
    /// Column with the true values; defaults to the target declared by the test set.
    target: Option<String>,
    /// Positive class of a binary classification; defaults to the greater class.
    #[cfg_attr(
        feature = "schema",
        schemars(extend("type" = ["integer", "boolean", "string", "null"]))
    )]
    positive: Option<Value>,
    /// Shuffles per unit (`1` to `100`, default `5`).
    #[serde(default = "default_repeats")]
    n_repeats: usize,
    /// Seed of the shuffles (default `0`).
    #[serde(default)]
    seed: u64,
    /// Units to explain (group names or ungrouped columns), without duplicates; defaults to all.
    features: Option<Vec<String>>,
    /// Named groups of input columns, shuffled together and scored as one unit. A column belongs
    /// to at most one group.
    groups: Option<BTreeMap<String, Vec<String>>>,
}

fn default_repeats() -> usize {
    5
}

/// Validated `with:` configuration.
#[derive(Debug)]
struct Config {
    raw: RawConfig,
    task: Task,
    positive: Option<Label>,
}

impl Config {
    /// Parses the `with:` of the block `block`.
    fn parse(block: &str, config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(format!(
                "`${{secret:...}}` is not supported in `{block}` config"
            )));
        }
        let raw: RawConfig = parse_config(config)?;
        let task = if CLASSIFICATION_METRICS.contains(&raw.metric.as_str()) {
            Task::Classification
        } else if REGRESSION_METRICS.contains(&raw.metric.as_str()) {
            Task::Regression
        } else {
            return Err(Error::Config(format!(
                "`metric` `{}` is unknown (one of: {}, {})",
                raw.metric,
                CLASSIFICATION_METRICS.join(", "),
                REGRESSION_METRICS.join(", ")
            )));
        };
        if raw.target.as_deref().is_some_and(str::is_empty) {
            return Err(Error::Config("target must not be empty".into()));
        }
        let positive = match &raw.positive {
            None => None,
            Some(_) if task != Task::Classification => {
                return Err(Error::Config(
                    "`positive` is only valid for a classification metric".into(),
                ));
            }
            Some(v) => Some(Label::from_json(v).ok_or_else(|| {
                Error::Config("`positive` must be an integer, boolean or string".into())
            })?),
        };
        if !(1..=MAX_REPEATS).contains(&raw.n_repeats) {
            return Err(Error::Config(format!(
                "`n_repeats` must be between 1 and {MAX_REPEATS}"
            )));
        }
        if let Some(f) = &raw.features {
            if f.is_empty() {
                return Err(Error::Config("`features` must not be empty".into()));
            }
            if f.iter().collect::<BTreeSet<_>>().len() != f.len() {
                return Err(Error::Config("`features` has duplicates".into()));
            }
        }
        let mut grouped = BTreeSet::new();
        for (name, columns) in raw.groups.iter().flatten() {
            if name.is_empty() || columns.is_empty() || columns.iter().any(String::is_empty) {
                return Err(Error::Config(format!(
                    "`groups`: group `{name}` needs a name and non-empty column names"
                )));
            }
            if let Some(c) = columns.iter().find(|c| !grouped.insert(c.as_str())) {
                return Err(Error::Config(format!(
                    "`groups`: column `{c}` is listed more than once"
                )));
            }
        }
        Ok(Self {
            raw,
            task,
            positive,
        })
    }
}

/// The `std/explain.permutation` block.
pub(crate) struct ExplainPermutation {
    spec: BlockSpec,
    predictors: Arc<PredictorRegistry>,
}

impl ExplainPermutation {
    /// Creates `std/explain.permutation`.
    ///
    /// Note: bump `BlockSpec.version` when the shuffling or the importance definition changes.
    pub(crate) fn new(predictors: Arc<PredictorRegistry>) -> Self {
        let spec = BlockSpec::new("std/explain.permutation", "0.2.0", Stage::Evaluate)
            .with_input(Port::new(MODEL, ArtifactKind::Model))
            .with_input(Port::new(TEST, ArtifactKind::Features).with_format("parquet"))
            .with_output(Port::new(EXPLANATION, ArtifactKind::Metrics).with_format("json"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<RawConfig>());
        Self { spec, predictors }
    }
}

/// The units to score, by name, with their columns: every group of `with.groups` and every other
/// column of `columns`, restricted to `with.features`.
fn units(
    cfg: &RawConfig,
    columns: &[String],
    target: &str,
) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let mut units = cfg.groups.clone().unwrap_or_default();
    let mut grouped = BTreeSet::new();
    for c in units.values().flatten() {
        if c == target {
            return Err(Error::Config(format!(
                "`groups` names the target `{target}`"
            )));
        }
        if !columns.contains(c) {
            return Err(Error::Config(format!(
                "`groups` names `{c}`, which is not an input column of the model"
            )));
        }
        grouped.insert(c.clone());
    }
    for c in columns.iter().filter(|c| !grouped.contains(*c)) {
        if units.insert(c.clone(), vec![c.clone()]).is_some() {
            return Err(Error::Config(format!(
                "`groups`: group `{c}` has the name of a column outside every group"
            )));
        }
    }
    if let Some(wanted) = &cfg.features {
        if let Some(bad) = wanted.iter().find(|f| !units.contains_key(*f)) {
            return Err(Error::Config(if bad == target {
                format!("`features` names the target `{target}`")
            } else {
                format!(
                    "`features` names `{bad}`, which is neither a group nor an ungrouped input column of the model"
                )
            }));
        }
        units.retain(|name, _| wanted.contains(name));
    }
    if units.is_empty() {
        return Err(Error::Config(
            "nothing to explain: the model has no input column".into(),
        ));
    }
    Ok(units)
}

/// Per-unit stream seed: first 8 bytes of blake3(`seed` LE ‖ unit name).
fn feature_seed(seed: u64, feature: &str) -> u64 {
    let h = blake3::hash(&[&seed.to_le_bytes()[..], feature.as_bytes()].concat());
    u64::from_le_bytes(h.as_bytes()[..8].try_into().unwrap_or_default())
}

/// Units by `importance_mean` descending; ties keep the (lexicographic) key order.
fn rank<'a>(means: &BTreeMap<&'a str, f64>) -> Vec<&'a str> {
    let mut names: Vec<&str> = means.keys().copied().collect();
    names.sort_by(|a, b| means[b].total_cmp(&means[a]));
    names
}

/// Mean and population standard deviation (ddof = 0, like scikit-learn).
fn mean_std(v: &[f64]) -> (f64, f64) {
    let n = v.len() as f64;
    let mean = v.iter().sum::<f64>() / n;
    let var = v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
    (mean, var.sqrt())
}

/// Scores `inputs` with the loaded model; `positive` fixes the positive class of a binary task.
async fn score_rows(
    model: &dyn LoadedPredictor,
    truth: &Truth,
    inputs: Vec<PredictInput>,
    metric: &str,
    positive: Option<&Label>,
) -> Result<(f64, Option<Label>), Error> {
    let n = inputs.len();
    let outputs = model.predict_batch(inputs).await?;
    let pred = parse_outputs(outputs, n)?;
    let scored = score(truth, positive, &pred)?;
    // Error::Config (not Runtime): the configured metric cannot be computed for this model/test
    // contract (same convention as `with.features` / `keep_columns`).
    let value = scored.values.get(metric).copied().ok_or_else(|| {
        Error::Config(format!(
            "metric `{metric}` is not available for this run (e.g. `roc_auc` needs `probability` and both classes)"
        ))
    })?;
    Ok((value, scored.positive))
}

/// Scores `baseline`, then every unit `n_repeats` times on the inputs that `permuted` builds from
/// the unit's columns and a row permutation; writes the explanation in the work directory and
/// returns its manifest and path.
#[expect(clippy::too_many_arguments)] // a params struct would only rename them
async fn explain<F, Fut>(
    ctx: &Context,
    cfg: &Config,
    model: &dyn LoadedPredictor,
    truth: &Truth,
    target: &str,
    baseline: Vec<PredictInput>,
    units: &BTreeMap<String, Vec<String>>,
    permuted: F,
) -> Result<(Manifest, PathBuf), Error>
where
    F: Fn(&[String], &[usize]) -> Fut + Send,
    Fut: Future<Output = Result<Vec<PredictInput>, Error>> + Send,
{
    if ctx.cancel().is_cancelled() {
        return Err(Error::Cancelled);
    }
    let rows = baseline.len();
    let (baseline, positive) = score_rows(
        model,
        truth,
        baseline,
        &cfg.raw.metric,
        cfg.positive.as_ref(),
    )
    .await?;

    let lower_is_better = LOWER_IS_BETTER.contains(&cfg.raw.metric.as_str());
    let mut values = BTreeMap::from([("baseline".to_owned(), baseline)]);
    let mut means: BTreeMap<&str, f64> = BTreeMap::new();
    for (unit, columns) in units {
        let mut perm: Vec<usize> = (0..rows).collect();
        let mut rng = SplitMix64::new(feature_seed(cfg.raw.seed, unit));
        let mut drops = Vec::with_capacity(cfg.raw.n_repeats);
        for _ in 0..cfg.raw.n_repeats {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            for i in (1..rows).rev() {
                perm.swap(i, rng.gen_range(i + 1));
            }
            let inputs = permuted(columns, &perm).await?;
            let (score, _) = score_rows(model, truth, inputs, &cfg.raw.metric, positive.as_ref())
                .await
                .map_err(|e| match e {
                    Error::Runtime(m) => Error::Runtime(format!("feature `{unit}`: {m}")),
                    e => e,
                })?;
            drops.push(if lower_is_better {
                score - baseline
            } else {
                baseline - score
            });
        }
        let (mean, std) = mean_std(&drops);
        if !mean.is_finite() || !std.is_finite() {
            return Err(Error::Runtime(format!(
                "feature `{unit}`: importance is not finite"
            )));
        }
        values.insert(format!("{unit}.importance_mean"), mean);
        values.insert(format!("{unit}.importance_std"), std);
        means.insert(unit, mean);
    }
    let ranking = rank(&means);

    let payload = serde_json::to_vec(&values)
        .map_err(|e| Error::Runtime(format!("failed to serialize explanation: {e}")))?;
    let path = ctx.workdir().join(EXPLANATION_FILE);
    std::fs::write(&path, payload)
        .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))?;
    let mut manifest = Manifest::new(ArtifactKind::Metrics, "json")
        .with_metadata_entry("role", json!("explanation"))
        .with_metadata_entry("method", json!("permutation"))
        .with_metadata_entry("metric", json!(cfg.raw.metric))
        .with_metadata_entry("n_repeats", json!(cfg.raw.n_repeats))
        .with_metadata_entry("seed", json!(cfg.raw.seed))
        .with_metadata_entry("target", json!(target))
        .with_metadata_entry("rows", json!(rows))
        .with_metadata_entry("ranking", json!(ranking));
    if let Some(p) = &positive {
        manifest = manifest.with_metadata_entry("positive", p.to_json());
    }
    Ok((manifest, path))
}

impl Block for ExplainPermutation {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        Config::parse(&self.spec.id, config).map(|_| ())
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
            let cfg = Config::parse(&self.spec.id, ctx.config())?;
            let model = inputs.get(MODEL)?;
            let test = inputs.get(TEST)?;
            let model_manifest = model.manifest().clone();
            let target = resolve_target(cfg.raw.target.as_deref(), test.manifest())?;

            let predictor = resolve_for_block(&self.predictors, model)?;
            let model_dir = ctx
                .store()
                .fetch(&model.id(), &ctx.workdir().join(MODEL))
                .await?;
            let test_dir = ctx
                .store()
                .fetch(&test.id(), &ctx.workdir().join(TEST))
                .await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let loaded = predictor.load(model, &model_dir).await?;

            let (task, cancel) = (cfg.task, ctx.cancel().clone());
            let (file, col) = (test_dir.join(DATA_FILE), target.clone());
            let set = blocking(move || load_test_set(task, &file, &model_manifest, &col, &cancel))
                .await?;
            // Row objects are keyed by the model's input columns (sorted by name).
            let columns: Vec<String> = set.rows[0]
                .as_object()
                .map(|o| o.keys().cloned().collect())
                .unwrap_or_default();
            let units = units(&cfg.raw, &columns, &target)?;

            // ponytail: `LoadedPredictor::predict_batch` takes owned JSON rows, so each repeat
            // clones `set.rows` with the unit's columns overwritten; a typed/borrowed predictor
            // path would avoid the per-repeat deep copy.
            let (manifest, path) = explain(
                ctx,
                &cfg,
                loaded.as_ref(),
                &set.truth,
                &target,
                set.rows.iter().cloned().map(PredictInput::Json).collect(),
                &units,
                |columns: &[String], perm: &[usize]| {
                    let inputs = set
                        .rows
                        .iter()
                        .zip(perm)
                        .map(|(row, &src)| {
                            let mut r = row.clone();
                            for c in columns {
                                r[c] = set.rows[src][c].clone();
                            }
                            PredictInput::Json(r)
                        })
                        .collect();
                    std::future::ready(Ok(inputs))
                },
            )
            .await?;
            Ok(BlockOutcome::Produced(OutputDrafts::new().with(
                EXPLANATION,
                OutputDraft::new(manifest, DraftPayload::File(path)),
            )))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchIterator};
    use mallops_core::{
        Artifact, ArtifactStore, CancelSource, MemorySecretProvider, MemoryStore, PayloadSource,
        RunId,
    };

    use super::*;
    use crate::ingest::write_parquet;
    use crate::predictor::Predictor;

    const FLAVOR: &str = "mock";

    /// Predicts from column `a` (plus `c` when present): `a (+ c)` for an integer `a` (a label),
    /// else `3 * a`. Counts `predict_batch` calls and cancels `cancel` on the first one.
    #[derive(Default)]
    struct Mock {
        calls: Arc<AtomicUsize>,
        cancel: Option<Arc<CancelSource>>,
    }
    struct MockLoaded {
        calls: Arc<AtomicUsize>,
        cancel: Option<Arc<CancelSource>>,
    }

    impl Predictor for Mock {
        fn flavors(&self) -> &[&str] {
            &[FLAVOR]
        }
        fn executes_code(&self) -> bool {
            true
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            let (calls, cancel) = (self.calls.clone(), self.cancel.clone());
            Box::pin(async move {
                Ok(Box::new(MockLoaded { calls, cancel }) as Box<dyn LoadedPredictor>)
            })
        }
    }

    impl LoadedPredictor for MockLoaded {
        fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            Box::pin(async move {
                let PredictInput::Json(row) = input else {
                    return Err(Error::Runtime("json only".into()));
                };
                let a = &row["a"];
                let p = if let Some(g) = row["color_g"].as_i64() {
                    json!((10 * g + 20 * row["color_b"].as_i64().unwrap_or(0)) as f64)
                } else if a.is_i64() {
                    json!(a.as_i64().unwrap_or(0) + row["c"].as_i64().unwrap_or(0))
                } else {
                    json!(3.0 * a.as_f64().unwrap_or(0.0))
                };
                Ok(PredictInput::Json(json!({ "prediction": p })))
            })
        }
        fn predict_batch(
            &self,
            inputs: Vec<PredictInput>,
        ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if let Some(c) = &self.cancel {
                    c.cancel();
                }
                let mut out = Vec::new();
                for i in inputs {
                    out.push(self.predict(i).await?);
                }
                Ok(out)
            })
        }
    }

    fn block() -> ExplainPermutation {
        block_with(Mock::default())
    }

    fn block_with(mock: Mock) -> ExplainPermutation {
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(mock)).unwrap();
        ExplainPermutation::new(Arc::new(r))
    }

    /// `a` (used) and `b` (unused) are distinct per row; `y = 3a`.
    fn reg_batch() -> RecordBatch {
        let a: Vec<f64> = (0..24).map(f64::from).collect();
        let b: Vec<f64> = (0..24).map(|i| f64::from((i * 7) % 24)).collect();
        let y: Vec<f64> = a.iter().map(|x| 3.0 * x).collect();
        RecordBatch::try_from_iter([
            ("a", Arc::new(Float64Array::from(a)) as ArrayRef),
            ("b", Arc::new(Float64Array::from(b)) as _),
            ("y", Arc::new(Float64Array::from(y)) as _),
        ])
        .unwrap()
    }

    /// Labels `a` in {0, 1}; `b` is unused; `y = a`.
    fn cls_batch() -> RecordBatch {
        let a: Vec<i64> = (0..24).map(|i| i % 2).collect();
        let b: Vec<i64> = (0..24).collect();
        RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(a.clone())) as ArrayRef),
            ("b", Arc::new(Int64Array::from(b)) as _),
            ("y", Arc::new(Int64Array::from(a)) as _),
        ])
        .unwrap()
    }

    async fn stage(store: &Arc<MemoryStore>, batch: &RecordBatch) -> Inputs {
        let mm = Manifest::new(ArtifactKind::Model, "mock").with_flavor(FLAVOR);
        let mid = store
            .put(mm.clone(), PayloadSource::Bytes(b"m"))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DATA_FILE);
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, &path, &path, &CancelSource::new().token()).unwrap();
        let tm = Manifest::new(ArtifactKind::Features, "parquet")
            .with_metadata_entry("target", json!("y"));
        let tid = store
            .put(tm.clone(), PayloadSource::File(&path))
            .await
            .unwrap();
        Inputs::new()
            .with(MODEL, Artifact::new(mid, mm))
            .with(TEST, Artifact::new(tid, tm))
    }

    /// One direct run of the block (no Runtime, so no cache); returns the draft's manifest and
    /// the parsed `metrics.json`.
    async fn run(
        batch: &RecordBatch,
        config: Value,
    ) -> Result<(Manifest, BTreeMap<String, f64>, PathBuf), Error> {
        run_with(block(), &CancelSource::new(), batch, config).await
    }

    async fn run_with(
        block: ExplainPermutation,
        cancel: &CancelSource,
        batch: &RecordBatch,
        config: Value,
    ) -> Result<(Manifest, BTreeMap<String, f64>, PathBuf), Error> {
        let store = Arc::new(MemoryStore::new());
        let inputs = stage(&store, batch).await;
        let wd = tempfile::tempdir().unwrap().keep();
        let ctx = Context::new(
            RunId::new(),
            wd,
            Arc::clone(&store) as Arc<dyn ArtifactStore>,
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let BlockOutcome::Produced(d) = block.run(&ctx, inputs).await? else {
            panic!("expected Produced");
        };
        let draft = d.get(EXPLANATION).unwrap();
        let DraftPayload::File(p) = &draft.payload else {
            panic!("expected a file payload");
        };
        let m = serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap();
        Ok((draft.manifest.clone(), m, p.clone()))
    }

    #[tokio::test]
    async fn used_feature_ranks_first_unused_is_zero() {
        let (man, m, _) = run(&reg_batch(), json!({"metric": "rmse", "seed": 1}))
            .await
            .unwrap();
        assert!(m["baseline"].abs() < 1e-12);
        assert!(m["a.importance_mean"] > 1.0, "{m:?}");
        assert!(m["b.importance_mean"].abs() < 1e-12);
        assert!(m["b.importance_std"].abs() < 1e-12);
        assert_eq!(man.metadata["ranking"], json!(["a", "b"]));
        assert_eq!(man.metadata["role"], "explanation");
        assert_eq!(man.metadata["method"], "permutation");
        assert_eq!(man.metadata["metric"], "rmse");
        assert_eq!(man.metadata["n_repeats"], 5);
        assert_eq!(man.metadata["rows"], 24);
        assert_eq!(man.metadata["seed"], 1);
        assert_eq!(man.metadata["target"], "y");
        assert!(!man.metadata.contains_key("positive"));
        assert_eq!(man.kind, ArtifactKind::Metrics);
    }

    #[tokio::test]
    async fn classification_accuracy_drops_for_used_feature() {
        let (man, m, _) = run(&cls_batch(), json!({"metric": "accuracy", "n_repeats": 3}))
            .await
            .unwrap();
        assert!((m["baseline"] - 1.0).abs() < 1e-12);
        assert!(m["a.importance_mean"] > 0.1, "{m:?}");
        assert!(m["b.importance_mean"].abs() < 1e-12);
        assert_eq!(man.metadata["ranking"], json!(["a", "b"]));
        assert_eq!(man.metadata["positive"], 1);
    }

    /// `y = a` except rows 0, 2, 4 (so F1 differs per positive class); `c` is 1 on a few rows
    /// where `a = 0`, so permuting `c` can make `a + c = 2`, a class the baseline never predicts.
    fn imbalanced_batch(with_c: bool) -> RecordBatch {
        let a: Vec<i64> = (0..24).map(|i| i % 2).collect();
        let c: Vec<i64> = (0..24).map(|i| i64::from(i % 4 == 0 && i > 4)).collect();
        let y: Vec<i64> = a
            .iter()
            .enumerate()
            .map(|(i, &v)| if i < 5 && i % 2 == 0 { 1 } else { v })
            .collect();
        let b: ArrayRef = Arc::new(Int64Array::from((0..24).collect::<Vec<i64>>()));
        let mut cols = vec![("a", Arc::new(Int64Array::from(a)) as ArrayRef), ("b", b)];
        if with_c {
            cols.push(("c", Arc::new(Int64Array::from(c)) as _));
        }
        cols.push(("y", Arc::new(Int64Array::from(y)) as _));
        RecordBatch::try_from_iter(cols).unwrap()
    }

    #[tokio::test]
    async fn explicit_positive_is_kept_in_the_loop() {
        // With `positive` dropped in the loop, F1 would be computed for the larger class and the
        // unused `b` would show a non-zero importance. The batch has no `c`.
        let cfg = json!({"metric": "f1", "positive": 0, "features": ["a", "b"], "n_repeats": 3});
        let (man, m, _) = run(&imbalanced_batch(false), cfg).await.unwrap();
        assert!(m["b.importance_mean"].abs() < 1e-12, "{m:?}");
        assert!(m["a.importance_mean"] > 0.0, "{m:?}");
        assert_eq!(man.metadata["positive"], 0);
    }

    #[tokio::test]
    async fn new_class_in_permuted_run_is_a_clear_error() {
        let cfg = json!({"metric": "f1", "features": ["c"], "n_repeats": 20});
        let e = run(&imbalanced_batch(true), cfg).await.unwrap_err();
        assert!(
            matches!(&e, Error::Runtime(m) if m.starts_with("feature `c`: ")),
            "{e:?}"
        );
    }

    #[tokio::test]
    async fn cancellation_stops_before_the_next_predict_batch() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cancel = Arc::new(CancelSource::new());
        let mock = Mock {
            calls: Arc::clone(&calls),
            cancel: Some(Arc::clone(&cancel)),
        };
        // The mock cancels during the baseline call: no permuted batch may follow.
        let e = run_with(
            block_with(mock),
            &cancel,
            &reg_batch(),
            json!({"metric": "rmse"}),
        )
        .await
        .unwrap_err();
        assert!(matches!(e, Error::Cancelled), "{e:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn same_seed_same_values_and_artifact_id() {
        let cfg = json!({"metric": "mae", "seed": 7, "n_repeats": 3});
        let store = MemoryStore::new();
        let mut ids = Vec::new();
        let mut all = Vec::new();
        for c in [
            cfg.clone(),
            cfg,
            json!({"metric": "mae", "seed": 8, "n_repeats": 3}),
        ] {
            let (man, m, path) = run(&reg_batch(), c).await.unwrap();
            ids.push(store.put(man, PayloadSource::File(&path)).await.unwrap());
            all.push(m);
        }
        assert_eq!(all[0], all[1]);
        assert_eq!(ids[0], ids[1]);
        assert_ne!(ids[0], ids[2]);
        // Golden value for seed = 7, n_repeats = 3 (drops = [20.0, 23.25, 22.5]);
        // pins the cross-repeat Fisher-Yates state so cache keys stay stable across refactors.
        assert!((all[0]["a.importance_mean"] - 263.0 / 12.0).abs() < 1e-12);
    }

    #[tokio::test]
    async fn features_subset_and_errors() {
        let (man, m, _) = run(&reg_batch(), json!({"metric": "rmse", "features": ["a"]}))
            .await
            .unwrap();
        assert!(!m.contains_key("b.importance_mean"));
        let (_, full, _) = run(&reg_batch(), json!({"metric": "rmse"})).await.unwrap();
        assert_eq!(m["a.importance_mean"], full["a.importance_mean"]);
        assert_eq!(m["a.importance_std"], full["a.importance_std"]);
        assert_eq!(man.metadata["ranking"], json!(["a"]));

        let e = run(&reg_batch(), json!({"metric": "rmse", "features": ["zzz"]}))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Config(_)), "{e:?}");

        // roc_auc needs `probability`: absent in the baseline, a config error before the loop.
        let e = run(&cls_batch(), json!({"metric": "roc_auc"}))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Config(_)), "{e:?}");
    }

    /// One-hot `color` drives `y = 0 / 10 / 20`; `noise` is unused.
    fn one_hot_batch() -> RecordBatch {
        let hot = |k: i64| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..24).map(|i| i64::from(i % 3 == k)),
            ))
        };
        let y = Float64Array::from_iter_values((0..24).map(|i| f64::from(i % 3) * 10.0));
        RecordBatch::try_from_iter([
            ("color_r", hot(0)),
            ("color_g", hot(1)),
            ("color_b", hot(2)),
            (
                "noise",
                Arc::new(Int64Array::from_iter_values(0..24)) as ArrayRef,
            ),
            ("y", Arc::new(y) as _),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn group_of_one_hot_columns_ranks_first() {
        let cfg = json!({"metric": "rmse"});
        let (_, plain, _) = run(&one_hot_batch(), cfg).await.unwrap();
        let cfg = json!({"metric": "rmse",
            "groups": {"color": ["color_r", "color_g", "color_b"]}});
        let (man, m, _) = run(&one_hot_batch(), cfg).await.unwrap();
        assert_eq!(man.metadata["ranking"], json!(["color", "noise"]));
        assert!(m["color.importance_mean"] > 1.0, "{m:?}");
        assert!(!m.contains_key("color_g.importance_mean"), "{m:?}");
        assert_eq!(m["noise.importance_mean"], plain["noise.importance_mean"]);
    }

    #[tokio::test]
    async fn group_seed_comes_from_the_group_name() {
        let base = json!({"metric": "mae", "seed": 7, "n_repeats": 3});
        let (_, plain, _) = run(&reg_batch(), base.clone()).await.unwrap();
        let with = |groups: Value| {
            let mut c = base.clone();
            c["groups"] = groups;
            c
        };
        let (_, same, _) = run(&reg_batch(), with(json!({"a": ["a"]}))).await.unwrap();
        assert_eq!(same, plain);
        let (_, renamed, _) = run(&reg_batch(), with(json!({"z": ["a"]}))).await.unwrap();
        assert_ne!(renamed["z.importance_mean"], plain["a.importance_mean"]);
        // A group may take the name of one of its own columns, and `features` selects it.
        let mut c = with(json!({"a": ["a", "b"]}));
        c["features"] = json!(["a"]);
        let (man, _, _) = run(&reg_batch(), c).await.unwrap();
        assert_eq!(man.metadata["ranking"], json!(["a"]));
    }

    #[tokio::test]
    async fn group_errors() {
        for bad in [
            json!({"groups": {"g": ["zzz"]}}),
            json!({"groups": {"g": ["y"]}}),
            json!({"features": ["y"]}),
            json!({"groups": {"b": ["a"]}}),
            json!({"groups": {"g": ["a"]}, "features": ["a"]}),
        ] {
            let mut c = bad.clone();
            c["metric"] = json!("rmse");
            let e = run(&reg_batch(), c).await.unwrap_err();
            assert!(matches!(e, Error::Config(_)), "{bad}: {e:?}");
        }
        let only_target = reg_batch().project(&[2]).unwrap();
        let e = run(&only_target, json!({"metric": "rmse"}))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Config(_)), "{e:?}");
    }

    #[test]
    fn config_validation() {
        let b = block();
        assert!(b.validate_config(&json!({"metric": "r2"})).is_ok());
        for bad in [
            json!({}),
            json!({"metric": "nope"}),
            json!({"metric": "v_measure"}),
            json!({"metric": "rmse", "n_repeats": 0}),
            json!({"metric": "rmse", "n_repeats": 101}),
            json!({"metric": "rmse", "features": []}),
            json!({"metric": "rmse", "features": ["a", "a"]}),
            json!({"metric": "rmse", "groups": {"": ["a"]}}),
            json!({"metric": "rmse", "groups": {"g": []}}),
            json!({"metric": "rmse", "groups": {"g": [""]}}),
            json!({"metric": "rmse", "groups": {"g": ["a", "a"]}}),
            json!({"metric": "rmse", "groups": {"g": ["a"], "h": ["a"]}}),
            json!({"metric": "rmse", "positive": 1}),
            json!({"metric": "rmse", "target": ""}),
            json!({"metric": "rmse", "extra": 1}),
            json!({"metric": "rmse", "target": "${secret:t}"}),
        ] {
            assert!(
                matches!(b.validate_config(&bad), Err(Error::Config(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn std_is_population_and_ranking_breaks_ties_by_name() {
        assert_eq!(mean_std(&[1.0, 3.0]), (2.0, 1.0)); // ddof = 0 (ddof = 1 would be 1.414…)
        let means = BTreeMap::from([("b", 0.5), ("a", 0.5), ("c", 0.9), ("d", -0.1)]);
        assert_eq!(rank(&means), ["c", "a", "b", "d"]);
    }

    #[test]
    fn feature_seed_depends_on_seed_and_name() {
        assert_eq!(feature_seed(1, "a"), feature_seed(1, "a"));
        assert_ne!(feature_seed(1, "a"), feature_seed(2, "a"));
        assert_ne!(feature_seed(1, "a"), feature_seed(1, "b"));
    }
}
