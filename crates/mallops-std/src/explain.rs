//! `std/explain.permutation`: permutation feature importance of a model on a held-out `features`
//! artifact (FR-EVL-4).
//!
//! Baseline = one `predict_batch` on the test set. For every feature and repeat the feature's
//! column is shuffled (Fisher-Yates on a SplitMix64 stream seeded from `seed` and the feature
//! name, so results do not depend on the feature order), the model is scored again and the
//! importance is the degradation of `metric` against the baseline. The output is a flat
//! `metrics` artifact: `baseline`, `<feature>.importance_mean`, `<feature>.importance_std`.
//!
//! Cost: `(1 + F * R)` `predict_batch` calls (`F` features, `R` repeats). Importance is per model
//! input column: a one-hot encoded feature is split across its columns (known limit, v0.2).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, Context, DraftPayload, Error, Inputs,
    Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::evaluate::{Task, TestSet, load_test_set, resolve_target, score};
use crate::has_secret_ref;
use crate::ingest::{DATA_FILE, blocking, parse_config};
use crate::metrics::{CLASSIFICATION_METRICS, Label, REGRESSION_METRICS};
use crate::predictor::{LoadedPredictor, PredictInput, PredictorRegistry, parse_outputs};
use crate::rng::SplitMix64;

const MODEL: &str = "model";
const TEST: &str = "test";
const EXPLANATION: &str = "explanation";
const EXPLANATION_FILE: &str = "metrics.json";
const MAX_REPEATS: usize = 100;
/// Metrics where lower is better: importance = permuted - baseline.
const LOWER_IS_BETTER: &[&str] = &["rmse", "mae"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    metric: String,
    target: Option<String>,
    positive: Option<Value>,
    n_repeats: Option<usize>,
    seed: Option<u64>,
    features: Option<Vec<String>>,
}

/// Validated `with:` configuration.
#[derive(Debug)]
struct Config {
    metric: String,
    task: Task,
    target: Option<String>,
    positive: Option<Label>,
    n_repeats: usize,
    seed: u64,
    features: Option<Vec<String>>,
}

impl Config {
    fn parse(config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in `std/explain.permutation` config".into(),
            ));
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
        let positive = match raw.positive {
            None => None,
            Some(_) if task != Task::Classification => {
                return Err(Error::Config(
                    "`positive` is only valid for a classification metric".into(),
                ));
            }
            Some(v) => Some(Label::from_json(&v).ok_or_else(|| {
                Error::Config("`positive` must be an integer, boolean or string".into())
            })?),
        };
        let n_repeats = raw.n_repeats.unwrap_or(5);
        if !(1..=MAX_REPEATS).contains(&n_repeats) {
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
        Ok(Self {
            metric: raw.metric,
            task,
            target: raw.target,
            positive,
            n_repeats,
            seed: raw.seed.unwrap_or_default(),
            features: raw.features,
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
        let spec = BlockSpec::new("std/explain.permutation", "0.1.0", Stage::Evaluate)
            .with_input(Port::new(MODEL, ArtifactKind::Model))
            .with_input(Port::new(TEST, ArtifactKind::Features).with_format("parquet"))
            .with_output(Port::new(EXPLANATION, ArtifactKind::Metrics).with_format("json"));
        Self { spec, predictors }
    }
}

/// Per-feature stream seed: first 8 bytes of blake3(`seed` LE ‖ feature name).
fn feature_seed(seed: u64, feature: &str) -> u64 {
    let mut h = blake3::Hasher::new();
    h.update(&seed.to_le_bytes());
    h.update(feature.as_bytes());
    let mut b = [0u8; 8];
    b.copy_from_slice(&h.finalize().as_bytes()[..8]);
    u64::from_le_bytes(b)
}

/// Mean and population standard deviation (ddof = 0, like scikit-learn).
fn mean_std(v: &[f64]) -> (f64, f64) {
    let n = v.len() as f64;
    let mean = v.iter().sum::<f64>() / n;
    let var = v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
    (mean, var.sqrt())
}

/// Scores `rows` with the loaded model; `positive` fixes the positive class of a binary task.
async fn score_rows(
    model: &dyn LoadedPredictor,
    set: &TestSet,
    rows: Vec<Value>,
    metric: &str,
    positive: Option<&Label>,
) -> Result<(f64, Option<Label>), Error> {
    let n = rows.len();
    let outputs = model
        .predict_batch(rows.into_iter().map(PredictInput::Json).collect())
        .await?;
    let pred = parse_outputs(outputs, n)?;
    let scored = score(&set.truth, positive, &pred)?;
    let value = scored.values.get(metric).copied().ok_or_else(|| {
        Error::Config(format!(
            "metric `{metric}` is not available for this run (e.g. `roc_auc` needs `probability` and both classes)"
        ))
    })?;
    Ok((value, scored.positive))
}

impl Block for ExplainPermutation {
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
            let cfg = Config::parse(ctx.config())?;
            let model = inputs.get(MODEL)?;
            let test = inputs.get(TEST)?;
            let model_manifest = model.manifest().clone();
            let flavor = model_manifest
                .flavor
                .clone()
                .ok_or_else(|| Error::Runtime("model artifact has no `flavor`".into()))?;
            let target = resolve_target(cfg.target.as_deref(), test.manifest())?;

            // The pipeline is trusted at run time (ADR-0007 D7), as in evaluate.
            let predictor = self.predictors.get(&flavor, true)?;
            let model_dir = ctx
                .store()
                .fetch(&model.id(), &ctx.workdir().join(MODEL))
                .await?;
            let test_dir = ctx
                .store()
                .fetch(&test.id(), &ctx.workdir().join(TEST))
                .await?;
            let loaded = predictor.load(model, &model_dir).await?;

            let (task, cancel) = (cfg.task, ctx.cancel().clone());
            let (file, col) = (test_dir.join(DATA_FILE), target.clone());
            let set = blocking(move || load_test_set(task, &file, &model_manifest, &col, &cancel))
                .await?;
            let rows = set.rows.len();
            // Row objects are keyed by the model's input columns (sorted by name).
            let columns: Vec<String> = set.rows[0]
                .as_object()
                .map(|o| o.keys().cloned().collect())
                .unwrap_or_default();
            let features = match &cfg.features {
                None => columns,
                Some(wanted) => {
                    if let Some(bad) = wanted.iter().find(|f| !columns.contains(f)) {
                        return Err(Error::Config(format!(
                            "`features` names `{bad}`, which is not an input column of the model"
                        )));
                    }
                    columns.into_iter().filter(|c| wanted.contains(c)).collect()
                }
            };

            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (baseline, positive) = score_rows(
                loaded.as_ref(),
                &set,
                set.rows.clone(),
                &cfg.metric,
                cfg.positive.as_ref(),
            )
            .await?;

            let sign = if LOWER_IS_BETTER.contains(&cfg.metric.as_str()) {
                -1.0
            } else {
                1.0
            };
            let mut values = BTreeMap::from([("baseline".to_owned(), baseline)]);
            let mut ranking = Vec::with_capacity(features.len());
            let mut work = set.rows.clone();
            for feature in &features {
                let mut column: Vec<Value> = set.rows.iter().map(|r| r[feature].clone()).collect();
                let mut rng = SplitMix64::new(feature_seed(cfg.seed, feature));
                let mut drops = Vec::with_capacity(cfg.n_repeats);
                for _ in 0..cfg.n_repeats {
                    for i in (1..rows).rev() {
                        column.swap(i, rng.gen_range(i + 1));
                    }
                    for (row, v) in work.iter_mut().zip(&column) {
                        row[feature] = v.clone();
                    }
                    if ctx.cancel().is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let (permuted, _) = score_rows(
                        loaded.as_ref(),
                        &set,
                        work.clone(),
                        &cfg.metric,
                        positive.as_ref(),
                    )
                    .await
                    .map_err(|e| match e {
                        Error::Runtime(m) => Error::Runtime(format!("feature `{feature}`: {m}")),
                        e => e,
                    })?;
                    drops.push(sign * (baseline - permuted));
                }
                for (row, orig) in work.iter_mut().zip(&set.rows) {
                    row[feature] = orig[feature].clone();
                }
                let (mean, std) = mean_std(&drops);
                values.insert(format!("{feature}.importance_mean"), mean);
                values.insert(format!("{feature}.importance_std"), std);
                ranking.push((feature.clone(), mean));
            }
            ranking.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

            let payload = serde_json::to_vec(&values)
                .map_err(|e| Error::Runtime(format!("failed to serialize explanation: {e}")))?;
            let path = ctx.workdir().join(EXPLANATION_FILE);
            std::fs::write(&path, payload)
                .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))?;
            let mut manifest = Manifest::new(ArtifactKind::Metrics, "json")
                .with_metadata_entry("role", json!("explanation"))
                .with_metadata_entry("method", json!("permutation"))
                .with_metadata_entry("metric", json!(cfg.metric))
                .with_metadata_entry("n_repeats", json!(cfg.n_repeats))
                .with_metadata_entry("seed", json!(cfg.seed))
                .with_metadata_entry("target", json!(target))
                .with_metadata_entry("rows", json!(rows))
                .with_metadata_entry(
                    "ranking",
                    json!(ranking.into_iter().map(|(n, _)| n).collect::<Vec<_>>()),
                );
            if let Some(p) = &positive {
                manifest = manifest.with_metadata_entry("positive", p.to_json());
            }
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

    use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchIterator};
    use mallops_core::{
        Artifact, ArtifactStore, CancelSource, MemorySecretProvider, MemoryStore, PayloadSource,
        RunId,
    };

    use super::*;
    use crate::ingest::write_parquet;
    use crate::predictor::Predictor;

    const FLAVOR: &str = "mock";

    /// Predicts from column `a` only: `a` itself for an integer `a` (a label), else `3 * a`.
    struct Mock;
    struct MockLoaded;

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
            Box::pin(async { Ok(Box::new(MockLoaded) as Box<dyn LoadedPredictor>) })
        }
    }

    impl LoadedPredictor for MockLoaded {
        fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            Box::pin(async move {
                let PredictInput::Json(row) = input else {
                    return Err(Error::Runtime("json only".into()));
                };
                let a = &row["a"];
                let p = if a.is_i64() {
                    a.clone()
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
                let mut out = Vec::new();
                for i in inputs {
                    out.push(self.predict(i).await?);
                }
                Ok(out)
            })
        }
    }

    fn block() -> ExplainPermutation {
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(Mock)).unwrap();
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
        let store = Arc::new(MemoryStore::new());
        let inputs = stage(&store, batch).await;
        let wd = tempfile::tempdir().unwrap().keep();
        let ctx = Context::new(
            RunId::new(),
            wd,
            Arc::clone(&store) as Arc<dyn ArtifactStore>,
            config,
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let BlockOutcome::Produced(d) = block().run(&ctx, inputs).await? else {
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
    }

    #[tokio::test]
    async fn same_seed_same_artifact_id() {
        let cfg = json!({"metric": "mae", "seed": 7, "n_repeats": 3});
        let store = MemoryStore::new();
        let mut ids = Vec::new();
        for c in [
            cfg.clone(),
            cfg.clone(),
            json!({"metric": "mae", "seed": 8, "n_repeats": 3}),
        ] {
            let (man, _, path) = run(&reg_batch(), c).await.unwrap();
            ids.push(store.put(man, PayloadSource::File(&path)).await.unwrap());
        }
        assert_eq!(ids[0], ids[1]);
        assert_ne!(ids[0], ids[2]);
    }

    #[tokio::test]
    async fn features_subset_and_errors() {
        let (man, m, _) = run(&reg_batch(), json!({"metric": "rmse", "features": ["a"]}))
            .await
            .unwrap();
        assert!(!m.contains_key("b.importance_mean"));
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
    fn feature_seed_depends_on_seed_and_name() {
        assert_eq!(feature_seed(1, "a"), feature_seed(1, "a"));
        assert_ne!(feature_seed(1, "a"), feature_seed(2, "a"));
        assert_ne!(feature_seed(1, "a"), feature_seed(1, "b"));
    }
}
