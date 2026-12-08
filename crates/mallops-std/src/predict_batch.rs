//! `std/predict.batch`: apply a packaged model to a Parquet dataset and emit the predictions as a
//! dataset, so inference can sit inside a DAG (ADR-0007 D5: `serve` is not a DAG node).
//!
//! Inputs: `package` (from `std/package`) and `data` (a raw `dataset`, parquet). When the package
//! bundles a transform it is applied to `data` first (so `data` must be the *raw* columns, never
//! already-transformed features). Output `predictions`: a `dataset` (`format: parquet`,
//! `data.parquet`) with metadata `role: "predictions"` and `rows`, holding the `with.keep_columns`
//! copied from the original input (same type, same order), then `prediction` and, only when the
//! model returns it, `probability` (Float64).
//!
//! The pipeline is trusted at run time (ADR-0007 D7): code-executing flavors are allowed.
//!
//! Limits (v0.1): the whole dataset is read into memory and predicted in one `predict_batch`;
//! cancellation is checked before and after it, not during it. The cache key does not include the
//! predictor environment: bump the block version or clean the cache after changing it.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CancelToken, Context, DraftPayload,
    Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::has_secret_ref;
use crate::ingest::{DATA_FILE, blocking, parse_config, read_parquet_batch, write_parquet};
use crate::package::Package;
use crate::predictor::{PredictInput, Predictions, PredictorRegistry, parse_outputs};
#[cfg(feature = "preprocess-tabular")]
use crate::preprocess::transform::FittedTransform;
use crate::rows::{feature_names, rows};

const PACKAGE: &str = "package";
const DATA: &str = "data";
const PREDICTIONS: &str = "predictions";
/// Reserved output column names.
const PREDICTION: &str = "prediction";
const PROBABILITY: &str = "probability";

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// Input columns copied to the output (original type), before `prediction`.
    #[serde(default)]
    keep_columns: Vec<String>,
}

impl Config {
    fn parse(config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in `std/predict.batch` config".into(),
            ));
        }
        if config.is_null() {
            return Ok(Self::default());
        }
        let cfg: Self = parse_config(config)?;
        for (i, c) in cfg.keep_columns.iter().enumerate() {
            if c.is_empty() || c == PREDICTION || c == PROBABILITY {
                return Err(Error::Config(format!(
                    "keep_columns: `{c}` is empty or reserved (`{PREDICTION}`, `{PROBABILITY}`)"
                )));
            }
            if cfg.keep_columns[..i].contains(c) {
                return Err(Error::Config(format!("keep_columns: duplicate `{c}`")));
            }
        }
        Ok(cfg)
    }
}

/// The `std/predict.batch` block.
pub(crate) struct PredictBatch {
    spec: BlockSpec,
    predictors: Arc<PredictorRegistry>,
}

impl PredictBatch {
    /// Creates `std/predict.batch`.
    ///
    /// Note: bump `BlockSpec.version` when the output semantics change.
    pub(crate) fn new(predictors: Arc<PredictorRegistry>) -> Self {
        let spec = BlockSpec::new("std/predict.batch", "0.1.0", Stage::Deploy)
            .with_input(Port::new(PACKAGE, ArtifactKind::Package).with_format("dir"))
            .with_input(Port::new(DATA, ArtifactKind::Dataset).with_format("parquet"))
            .with_output(Port::new(PREDICTIONS, ArtifactKind::Dataset).with_format("parquet"));
        Self { spec, predictors }
    }
}

/// JSON rows for the predictor: through the transform when there is one, else the raw columns
/// (minus the model's recorded `target`, which is not a feature).
pub(crate) fn feature_rows(
    batch: &RecordBatch,
    model: &Manifest,
    #[cfg(feature = "preprocess-tabular")] transform: Option<&FittedTransform>,
) -> Result<Vec<Value>, Error> {
    #[cfg(feature = "preprocess-tabular")]
    if let Some(t) = transform {
        let transformed = t.apply_batch(batch)?;
        return rows(
            &transformed,
            &feature_names(model, &transformed, t.target())?,
        );
    }
    let target = model
        .metadata
        .get("target")
        .and_then(Value::as_str)
        .unwrap_or_default();
    rows(batch, &feature_names(model, batch, target)?)
}

/// Arrow column for the `prediction` JSON values: int64, float64, utf8 or bool; no mixing.
fn prediction_array(values: &[Value]) -> Result<ArrayRef, Error> {
    let all = |f: fn(&Value) -> bool| values.iter().all(f);
    Ok(if all(Value::is_i64) {
        Arc::new(Int64Array::from_iter_values(
            values.iter().filter_map(Value::as_i64),
        ))
    } else if all(Value::is_number) {
        Arc::new(Float64Array::from_iter_values(
            values.iter().filter_map(Value::as_f64),
        ))
    } else if all(Value::is_string) {
        Arc::new(StringArray::from_iter_values(
            values.iter().filter_map(Value::as_str),
        ))
    } else if all(Value::is_boolean) {
        Arc::new(BooleanArray::from(
            values.iter().filter_map(Value::as_bool).collect::<Vec<_>>(),
        ))
    } else {
        return Err(Error::Runtime(
            "predictions must all be integers, numbers, strings or booleans (no nulls, no mixing)"
                .into(),
        ));
    })
}

/// Writes `keep` columns of `batch` + predictions to `path`; returns the row count.
fn write_predictions(
    batch: &RecordBatch,
    keep: &[usize],
    pred: Predictions,
    path: &Path,
    cancel: &CancelToken,
) -> Result<u64, Error> {
    let schema = batch.schema();
    let mut fields = Vec::new();
    let mut cols: Vec<ArrayRef> = Vec::new();
    for &i in keep {
        fields.push(schema.field(i).clone());
        cols.push(Arc::clone(batch.column(i)));
    }
    let values = prediction_array(&pred.values)?;
    fields.push(Field::new(PREDICTION, values.data_type().clone(), false));
    cols.push(values);
    if let Some(p) = pred.proba {
        fields.push(Field::new(PROBABILITY, DataType::Float64, false));
        cols.push(Arc::new(Float64Array::from(p)));
    }
    let schema = Arc::new(Schema::new(fields));
    let out = RecordBatch::try_new(Arc::clone(&schema), cols)
        .map_err(|e| Error::Runtime(format!("cannot build the predictions batch: {e}")))?;
    let reader = RecordBatchIterator::new([Ok(out)], schema);
    write_parquet(reader, path, path, cancel)
}

impl Block for PredictBatch {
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
            let package = inputs.get(PACKAGE)?;
            let data = inputs.get(DATA)?;
            let flavor = package
                .manifest()
                .flavor
                .clone()
                .ok_or_else(|| Error::Runtime("package artifact has no `flavor`".into()))?;
            // The pipeline is trusted at run time (ADR-0007 D7): code-executing flavors allowed.
            // Resolved before the fetches so an unsupported flavor fails without copying data.
            let predictor = self.predictors.get(&flavor, true)?;

            let data_dir = ctx
                .store()
                .fetch(&data.id(), &ctx.workdir().join(DATA))
                .await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            // Read and check the input before loading anything heavy.
            let (file, keep, cancel) = (
                data_dir.join(DATA_FILE),
                cfg.keep_columns,
                ctx.cancel().clone(),
            );
            let (batch, keep) = blocking(move || {
                let batch = read_parquet_batch(&file, &cancel)?;
                if batch.num_rows() == 0 {
                    return Err(Error::Runtime("the input data has no rows".into()));
                }
                let idx = keep
                    .iter()
                    .map(|c| {
                        batch.schema().index_of(c).map_err(|_| {
                            Error::Config(format!("keep_columns: `{c}` not in the input data"))
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((batch, idx))
            })
            .await?;

            let pkg = Package::load(
                ctx.store().as_ref(),
                &package.id(),
                &ctx.workdir().join(PACKAGE),
            )
            .await?;
            let model = pkg.model().manifest().clone();
            #[cfg(feature = "preprocess-tabular")]
            let transform = pkg
                .transform()
                .map(|(_, d)| FittedTransform::from_dir(&d))
                .transpose()?;
            #[cfg(not(feature = "preprocess-tabular"))]
            if pkg.transform().is_some() {
                return Err(Error::Config(format!(
                    "package {} has a transform: build mallops-std with the `preprocess-tabular` feature",
                    package.id()
                )));
            }
            let loaded = predictor.load(pkg.model(), &pkg.model_dir()).await?;

            let b = batch.clone(); // cheap: columns are Arc-ed
            let json_rows = blocking(move || {
                feature_rows(
                    &b,
                    &model,
                    #[cfg(feature = "preprocess-tabular")]
                    transform.as_ref(),
                )
            })
            .await?;
            let n = batch.num_rows();
            // M2: the last cancel check before the (uninterruptible) predict_batch
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }

            let outputs = loaded
                .predict_batch(json_rows.into_iter().map(PredictInput::Json).collect())
                .await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let pred = parse_outputs(outputs, n)?;

            let path = ctx.workdir().join(DATA_FILE);
            let (p, cancel) = (path.clone(), ctx.cancel().clone());
            let written =
                blocking(move || write_predictions(&batch, &keep, pred, &p, &cancel)).await?;
            let manifest = Manifest::new(ArtifactKind::Dataset, "parquet")
                .with_metadata_entry("role", json!("predictions"))
                .with_metadata_entry("rows", json!(written));
            Ok(BlockOutcome::Produced(OutputDrafts::new().with(
                PREDICTIONS,
                OutputDraft::new(manifest, DraftPayload::File(path)),
            )))
        })
    }
}

#[cfg(test)]
mod tests {
    use mallops_core::{
        Artifact, ArtifactStore, BlockRegistry, CachePolicy, CancelSource, MemorySecretProvider,
        MemoryStore, PipelineBuilder, RunId, RunSummary, Runtime, RuntimeConfig, Status,
    };

    use super::*;
    use crate::package::PackageBlock;
    use crate::predictor::{LoadedPredictor, Predictor};

    const FLAVOR: &str = "mock";

    /// Echoes column `p` as the prediction and column `q` (when non-null) as the probability.
    struct Mock;
    struct MockLoaded;

    impl Predictor for Mock {
        fn flavors(&self) -> &[&str] {
            &[FLAVOR]
        }
        fn executes_code(&self) -> bool {
            true // proves `run` passes trust to the registry
        }
        fn load<'a>(
            &'a self,
            _: &'a mallops_core::Artifact,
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
                if row.get("y").is_some() {
                    return Err(Error::Runtime(
                        "the target `y` reached the predictor".into(),
                    ));
                }
                let mut out = json!({ "prediction": row["p"] });
                if !row["q"].is_null() {
                    out["probability"] = row["q"].clone();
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
                Ok(out)
            })
        }
    }

    fn mock_registry() -> Arc<PredictorRegistry> {
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(Mock)).unwrap();
        Arc::new(r)
    }

    enum SrcKind {
        Data(RecordBatch),
        /// Mock model, optionally recording a `target` in its metadata.
        Model(Option<&'static str>),
        /// Opaque transform (never applied: only for the no-`preprocess-tabular` rejection).
        Transform,
    }

    /// Test source of one artifact.
    struct Src {
        spec: BlockSpec,
        kind: SrcKind,
    }

    impl Block for Src {
        fn spec(&self) -> &BlockSpec {
            &self.spec
        }
        // The cache key ignores `kind`: always re-run (same bytes -> same artifact id).
        fn cache_policy<'a>(&'a self, _: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
            Box::pin(async { Ok(CachePolicy::Uncacheable) })
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move {
                let draft = match &self.kind {
                    SrcKind::Data(b) => {
                        let path = ctx.workdir().join(DATA_FILE);
                        write_batch(b, &path);
                        OutputDraft::new(
                            Manifest::new(ArtifactKind::Dataset, "parquet"),
                            DraftPayload::File(path),
                        )
                    }
                    SrcKind::Model(target) => {
                        let mut m = Manifest::new(ArtifactKind::Model, "json").with_flavor(FLAVOR);
                        if let Some(t) = target {
                            m = m.with_metadata_entry("target", json!(t));
                        }
                        OutputDraft::new(m, DraftPayload::Bytes(b"m".to_vec()))
                    }
                    SrcKind::Transform => OutputDraft::new(
                        Manifest::new(ArtifactKind::Transform, "json"),
                        DraftPayload::Bytes(b"{}".to_vec()),
                    ),
                };
                Ok(BlockOutcome::Produced(
                    OutputDrafts::new().with("out", draft),
                ))
            })
        }
    }

    fn write_batch(batch: &RecordBatch, path: &Path) {
        let cancel = CancelSource::new().token();
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, path, path, &cancel).unwrap();
    }

    fn col<T: arrow_array::Array + 'static>(v: T) -> ArrayRef {
        Arc::new(v)
    }

    fn data_batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            ("id", col(Int64Array::from(vec![10, 20, 30]))),
            ("name", col(StringArray::from(vec!["a", "b", "c"]))),
            ("p", col(Int64Array::from(vec![0, 1, 1]))),
            ("q", col(Float64Array::from(vec![0.1, 0.6, 0.9]))),
        ])
        .unwrap()
    }

    /// Variations of the packaged model.
    #[derive(Default)]
    struct Opts {
        /// Bundle an (opaque) transform in the package.
        transform: bool,
        /// `metadata.target` of the model.
        target: Option<&'static str>,
    }

    /// `src_model -> package` and `src_data -> predict` (config `with`) over `store`.
    async fn run_pipeline(store: &Arc<MemoryStore>, batch: RecordBatch, with: Value) -> RunSummary {
        run_pipeline_with(store, batch, with, Opts::default()).await
    }

    async fn run_pipeline_with(
        store: &Arc<MemoryStore>,
        batch: RecordBatch,
        with: Value,
        opts: Opts,
    ) -> RunSummary {
        let src = |id: &'static str, stage, port: Port, kind| {
            Arc::new(Src {
                spec: BlockSpec::new(id, "1", stage).with_output(port),
                kind,
            })
        };
        let mut reg = BlockRegistry::new();
        reg.register(src(
            "t/model",
            Stage::Train,
            Port::new("out", ArtifactKind::Model),
            SrcKind::Model(opts.target),
        ))
        .unwrap();
        reg.register(src(
            "t/transform",
            Stage::Preprocess,
            Port::new("out", ArtifactKind::Transform),
            SrcKind::Transform,
        ))
        .unwrap();
        reg.register(src(
            "t/data",
            Stage::Ingest,
            Port::new("out", ArtifactKind::Dataset).with_format("parquet"),
            SrcKind::Data(batch),
        ))
        .unwrap();
        reg.register(Arc::new(PackageBlock::new())).unwrap();
        reg.register(Arc::new(PredictBatch::new(mock_registry())))
            .unwrap();
        let mut b = PipelineBuilder::new("predict");
        b.block("model", "t/model".parse().unwrap());
        b.block("data", "t/data".parse().unwrap());
        if opts.transform {
            b.block("tr", "t/transform".parse().unwrap());
        }
        let mut pkg = b.block("pkg", "std/package".parse().unwrap());
        pkg.input("model", "model.out");
        if opts.transform {
            pkg.input("preprocess", "tr.out");
        }
        b.block("predict", "std/predict.batch".parse().unwrap())
            .input("package", "pkg.package")
            .input("data", "data.out")
            .with(with);
        let p = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&p).await.unwrap()
    }

    async fn artifact(store: &MemoryStore, s: &RunSummary, node: &str, port: &str) -> Artifact {
        store
            .get(&s.nodes[node].outputs[port])
            .await
            .unwrap()
            .unwrap()
    }

    async fn read_output(store: &MemoryStore, s: &RunSummary) -> RecordBatch {
        let dir = tempfile::tempdir().unwrap();
        let out = store
            .fetch(
                &s.nodes["predict"].outputs[PREDICTIONS],
                &dir.path().join("p"),
            )
            .await
            .unwrap();
        read_parquet_batch(&out.join(DATA_FILE), &CancelSource::new().token()).unwrap()
    }

    fn names(b: &RecordBatch) -> Vec<String> {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// Runs the block directly on the staged artifacts of `s` (for error paths), in `workdir`.
    async fn run_direct(
        store: &Arc<MemoryStore>,
        s: &RunSummary,
        config: Value,
        cancel: &CancelSource,
        predictors: Arc<PredictorRegistry>,
        workdir: &Path,
    ) -> Result<BlockOutcome, Error> {
        let inputs = Inputs::new()
            .with(PACKAGE, artifact(store, s, "pkg", "package").await)
            .with(DATA, artifact(store, s, "data", "out").await);
        let ctx = Context::new(
            RunId::new(),
            workdir.to_path_buf(),
            Arc::clone(store) as Arc<dyn ArtifactStore>,
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        PredictBatch::new(predictors).run(&ctx, inputs).await
    }

    #[tokio::test]
    async fn predict_batch_keep_columns() {
        let store = Arc::new(MemoryStore::new());
        let s = run_pipeline(
            &store,
            data_batch(),
            json!({ "keep_columns": ["name", "id"] }),
        )
        .await;
        assert!(s.is_success(), "{s:?}");
        let out = read_output(&store, &s).await;
        assert_eq!(names(&out), ["name", "id", "prediction", "probability"]);
        let want = [
            ("name", col(StringArray::from(vec!["a", "b", "c"]))),
            ("id", col(Int64Array::from(vec![10, 20, 30]))),
            ("prediction", col(Int64Array::from(vec![0, 1, 1]))),
            ("probability", col(Float64Array::from(vec![0.1, 0.6, 0.9]))),
        ];
        for (name, array) in want {
            assert_eq!(out.column_by_name(name).unwrap(), &array, "{name}");
        }

        let a = artifact(&store, &s, "predict", PREDICTIONS).await;
        let m = a.manifest();
        assert_eq!(
            (m.kind, m.format.as_str()),
            (ArtifactKind::Dataset, "parquet")
        );
        assert_eq!(m.metadata["role"], "predictions");
        assert_eq!(m.metadata["rows"], 3);
        assert_eq!(m.flavor, None);

        // default: no kept columns, and no `probability` when the model has none
        let b =
            RecordBatch::try_from_iter([("p", col(Float64Array::from(vec![1.5, 2.5])))]).unwrap();
        let s = run_pipeline(&store, b, json!({})).await;
        let out = read_output(&store, &s).await;
        assert_eq!(names(&out), ["prediction"]);
        assert_eq!(out.column(0), &col(Float64Array::from(vec![1.5, 2.5])));

        // a missing kept column is a config error, before any model is loaded
        let wd = tempfile::tempdir().unwrap();
        let r = run_direct(
            &store,
            &s,
            json!({ "keep_columns": ["nope"] }),
            &CancelSource::new(),
            mock_registry(),
            wd.path(),
        )
        .await;
        assert!(
            matches!(r, Err(Error::Config(ref m)) if m.contains("nope")),
            "{r:?}"
        );
        assert!(!wd.path().join(PACKAGE).exists(), "package was loaded");
    }

    #[tokio::test]
    async fn predict_batch_excludes_model_target_without_io_schema() {
        // The mock fails if a row carries the target `y`; `p` (echoed) must still arrive.
        let store = Arc::new(MemoryStore::new());
        let batch = RecordBatch::try_from_iter([
            ("p", col(Int64Array::from(vec![3, 4]))),
            ("y", col(Int64Array::from(vec![0, 1]))),
        ])
        .unwrap();
        let opts = Opts {
            target: Some("y"),
            ..Opts::default()
        };
        let s = run_pipeline_with(&store, batch.clone(), json!({}), opts).await;
        assert!(s.is_success(), "{s:?}");
        let out = read_output(&store, &s).await;
        assert_eq!(
            out.column_by_name("prediction").unwrap(),
            &col(Int64Array::from(vec![3, 4]))
        );
        // control: without a recorded target `y` is sent, which the mock rejects
        let s = run_pipeline(&store, batch, json!({})).await;
        assert_eq!(s.nodes["predict"].status, Status::Failed);
    }

    #[cfg(not(feature = "preprocess-tabular"))]
    #[tokio::test]
    async fn predict_batch_transform_needs_preprocess_tabular() {
        let store = Arc::new(MemoryStore::new());
        let opts = Opts {
            transform: true,
            ..Opts::default()
        };
        let s = run_pipeline_with(&store, data_batch(), json!({}), opts).await;
        assert_eq!(s.nodes["pkg"].status, Status::Succeeded, "{s:?}");
        let wd = tempfile::tempdir().unwrap();
        let r = run_direct(
            &store,
            &s,
            json!({}),
            &CancelSource::new(),
            mock_registry(),
            wd.path(),
        )
        .await;
        assert!(
            matches!(r, Err(Error::Config(ref m)) if m.contains("preprocess-tabular")),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn predict_batch_cached() {
        let store = Arc::new(MemoryStore::new());
        let with = json!({ "keep_columns": ["id"] });
        let first = run_pipeline(&store, data_batch(), with.clone()).await;
        assert!(first.is_success(), "{first:?}");
        assert!(!first.nodes["predict"].cached);
        let second = run_pipeline(&store, data_batch(), with).await;
        assert_eq!(second.nodes["predict"].status, Status::Succeeded);
        assert!(second.nodes["predict"].cached);
        assert_eq!(
            first.nodes["predict"].outputs[PREDICTIONS],
            second.nodes["predict"].outputs[PREDICTIONS]
        );
        // a different config is a different cache key
        let third = run_pipeline(&store, data_batch(), json!({})).await;
        assert!(!third.nodes["predict"].cached);
    }

    #[tokio::test]
    async fn predict_batch_config_errors() {
        let b = PredictBatch::new(mock_registry());
        for bad in [
            json!({ "keep_columns": ["a", "a"] }),
            json!({ "keep_columns": ["prediction"] }),
            json!({ "keep_columns": ["probability"] }),
            json!({ "keep_columns": [""] }),
            json!({ "keep_columns": "a" }),
            json!({ "other": 1 }),
            json!({ "keep_columns": ["${secret:K}"] }),
        ] {
            assert!(
                matches!(b.validate_config(&bad), Err(Error::Config(_))),
                "{bad}"
            );
        }
        for ok in [
            Value::Null,
            json!({}),
            json!({ "keep_columns": ["a", "b"] }),
        ] {
            b.validate_config(&ok).unwrap();
        }
    }

    #[tokio::test]
    async fn predict_batch_runtime_errors() {
        let store = Arc::new(MemoryStore::new());
        let s = run_pipeline(&store, data_batch(), json!({})).await;

        // prediction typing: int+float widen to float, mixing kinds / nulls fail
        let typed = |v: &[Value]| prediction_array(v).unwrap();
        assert_eq!(
            &typed(&[json!(1), json!(2.5)]),
            &col(Float64Array::from(vec![1.0, 2.5]))
        );
        assert_eq!(
            &typed(&[json!(1), json!(2)]),
            &col(Int64Array::from(vec![1, 2]))
        );
        assert_eq!(
            &typed(&[json!("a"), json!("b")]),
            &col(StringArray::from(vec!["a", "b"]))
        );
        assert_eq!(
            &typed(&[json!(true), json!(false)]),
            &col(BooleanArray::from(vec![true, false]))
        );
        for bad in [
            vec![json!(1), json!("a")],
            vec![json!(1), Value::Null],
            vec![json!([1])],
        ] {
            assert!(
                matches!(prediction_array(&bad), Err(Error::Runtime(_))),
                "{bad:?}"
            );
        }

        // zero rows
        let empty = data_batch().slice(0, 0);
        let s0 = run_pipeline(&store, empty, json!({})).await;
        assert_eq!(s0.nodes["predict"].status, Status::Failed);
        assert!(matches!(s0.nodes["predict"].error, Some(Error::Runtime(_))));

        // cancelled before the run
        let c = CancelSource::new();
        c.cancel();
        let wd = tempfile::tempdir().unwrap();
        let r = run_direct(&store, &s, json!({}), &c, mock_registry(), wd.path()).await;
        assert!(matches!(r, Err(Error::Cancelled)), "{r:?}");
    }

    #[tokio::test]
    async fn predict_batch_unknown_flavor_fails_before_fetch() {
        let store = Arc::new(MemoryStore::new());
        let s = run_pipeline(&store, data_batch(), json!({})).await;
        let wd = tempfile::tempdir().unwrap();
        let empty = Arc::new(PredictorRegistry::new());
        let r = run_direct(
            &store,
            &s,
            json!({}),
            &CancelSource::new(),
            empty,
            wd.path(),
        )
        .await;
        assert!(matches!(r, Err(Error::Config(_))), "{r:?}");
        assert!(!wd.path().join(DATA).exists());
    }

    /// Real preprocess -> train -> package -> predict.batch equals the offline
    /// transform + predictor on the same raw rows.
    #[cfg(all(
        feature = "train-smartcore",
        feature = "predict-smartcore",
        feature = "preprocess-tabular"
    ))]
    #[tokio::test]
    async fn predict_batch_matches_predictor() {
        use crate::preprocess::PreprocessTabular;
        use crate::train::smartcore::TrainSmartcore;

        let n = 60usize;
        let a: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let b: Vec<f64> = (0..n).map(|i| ((i * 7) % 11) as f64).collect();
        let cat: Vec<&str> = (0..n).map(|i| ["u", "v", "w"][i % 3]).collect();
        let y: Vec<i64> = (0..n)
            .map(|i| i64::from(a[i] * 0.3 + b[i] > 14.0))
            .collect();
        let raw = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>())) as ArrayRef,
            ),
            ("a", Arc::new(Float64Array::from(a)) as _),
            ("b", Arc::new(Float64Array::from(b)) as _),
            ("cat", Arc::new(StringArray::from(cat)) as _),
            ("y", Arc::new(Int64Array::from(y)) as _),
        ])
        .unwrap();

        let mut predictors = PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut predictors).unwrap();
        let predictors = Arc::new(predictors);

        let mut reg = BlockRegistry::new();
        reg.register(Arc::new(Src {
            spec: BlockSpec::new("t/data", "1", Stage::Ingest)
                .with_output(Port::new("out", ArtifactKind::Dataset).with_format("parquet")),
            kind: SrcKind::Data(raw.clone()),
        }))
        .unwrap();
        reg.register(Arc::new(PreprocessTabular::new())).unwrap();
        reg.register(Arc::new(TrainSmartcore::new())).unwrap();
        reg.register(Arc::new(PackageBlock::new())).unwrap();
        reg.register(Arc::new(PredictBatch::new(Arc::clone(&predictors))))
            .unwrap();
        let mut pb = PipelineBuilder::new("e2e");
        pb.block("data", "t/data".parse().unwrap());
        pb.block("prep", "std/preprocess.tabular".parse().unwrap())
            .input("data", "data.out")
            .with(json!({ "target": "y", "steps": [
                { "select": { "columns": ["a", "b", "cat", "y"] } },
                { "split": { "test": 0.2, "seed": 3 } },
                { "scale": { "method": "standard" } },
                { "encode": { "method": "one_hot", "columns": ["cat"] } },
            ] }));
        pb.block("train", "std/train.smartcore".parse().unwrap())
            .input("train", "prep.train")
            .with(json!({ "algorithm": "logistic_regression" }));
        pb.block("pkg", "std/package".parse().unwrap())
            .input("model", "train.model")
            .input("preprocess", "prep.transform");
        pb.block("predict", "std/predict.batch".parse().unwrap())
            .input("package", "pkg.package")
            .input("data", "data.out")
            .with(json!({ "keep_columns": ["id", "y"] }));
        let p = pb.build(&reg).unwrap();
        let store = Arc::new(MemoryStore::new());
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(&store) as Arc<dyn ArtifactStore>
        ));
        let s = rt.run(&p).await.unwrap();
        assert!(s.is_success(), "{s:#?}");
        assert_eq!(s.nodes["predict"].status, Status::Succeeded);
        let out = read_output(&store, &s).await;
        assert_eq!(names(&out), ["id", "y", "prediction", "probability"]);

        // offline: Package::load + transform + predictor on the same raw rows
        let dir = tempfile::tempdir().unwrap();
        let pkg_id = s.nodes["pkg"].outputs["package"];
        let pkg = Package::load(store.as_ref(), &pkg_id, &dir.path().join("pkg"))
            .await
            .unwrap();
        let (_, tdir) = pkg.transform().unwrap();
        let t = FittedTransform::from_dir(&tdir).unwrap();
        let tb = t.apply_batch(&raw).unwrap();
        let model = pkg.model().manifest().clone();
        let r = rows(&tb, &feature_names(&model, &tb, t.target()).unwrap()).unwrap();
        let loaded = predictors
            .get(pkg.flavor(), true)
            .unwrap()
            .load(pkg.model(), &pkg.model_dir())
            .await
            .unwrap();
        let want = loaded
            .predict_batch(r.into_iter().map(PredictInput::Json).collect())
            .await
            .unwrap();
        let want = parse_outputs(want, n).unwrap();

        let got = out.column_by_name("prediction").unwrap();
        let got = got.as_any().downcast_ref::<Int64Array>().unwrap();
        let want_pred: Vec<i64> = want.values.iter().map(|v| v.as_i64().unwrap()).collect();
        assert_eq!(got.values().to_vec(), want_pred);
        assert!(
            want_pred.contains(&0) && want_pred.contains(&1),
            "{want_pred:?}"
        );
        let got_p = out.column_by_name("probability").unwrap();
        let got_p = got_p.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(got_p.values().to_vec(), want.proba.unwrap());
        // kept columns come from the original input
        let id = out.column_by_name("id").unwrap();
        let id = id.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(id.values().to_vec(), (0..n as i64).collect::<Vec<_>>());
    }

    /// Calendar before split + scale + one_hot on `[cat, ts_weekday]`: served JSON path
    /// (`apply_json` + predictor) matches `std/predict.batch` row by row.
    #[cfg(all(
        feature = "train-smartcore",
        feature = "predict-smartcore",
        feature = "preprocess-tabular"
    ))]
    #[tokio::test]
    async fn predict_batch_calendar_matches_apply_json_served_path() {
        use arrow_array::TimestampMillisecondArray;

        use crate::ingest::parse_rfc3339_ms;
        use crate::preprocess::PreprocessTabular;
        use crate::train::smartcore::TrainSmartcore;

        let n = 60usize;
        let a: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let ts_strings: Vec<String> = (0..n)
            .map(|i| {
                let day = 1 + (i / 24);
                let hour = i % 24;
                format!("2024-01-{day:02}T{hour:02}:00:00Z")
            })
            .collect();
        let ts_ms: Vec<i64> = ts_strings
            .iter()
            .map(|s| parse_rfc3339_ms(s).unwrap())
            .collect();
        let cat: Vec<&str> = (0..n).map(|i| ["u", "v", "w"][i % 3]).collect();
        let y: Vec<i64> = (0..n)
            .map(|i| i64::from(a[i] * 0.2 + (i % 24) as f64 > 15.0))
            .collect();
        let raw = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>())) as ArrayRef,
            ),
            ("a", Arc::new(Float64Array::from(a.clone())) as _),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(ts_ms).with_timezone("UTC")) as _,
            ),
            ("cat", Arc::new(StringArray::from(cat.clone())) as _),
            ("y", Arc::new(Int64Array::from(y)) as _),
        ])
        .unwrap();

        let mut predictors = PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut predictors).unwrap();
        let predictors = Arc::new(predictors);

        let mut reg = BlockRegistry::new();
        reg.register(Arc::new(Src {
            spec: BlockSpec::new("t/data", "1", Stage::Ingest)
                .with_output(Port::new("out", ArtifactKind::Dataset).with_format("parquet")),
            kind: SrcKind::Data(raw.clone()),
        }))
        .unwrap();
        reg.register(Arc::new(PreprocessTabular::new())).unwrap();
        reg.register(Arc::new(TrainSmartcore::new())).unwrap();
        reg.register(Arc::new(PackageBlock::new())).unwrap();
        reg.register(Arc::new(PredictBatch::new(Arc::clone(&predictors))))
            .unwrap();
        let mut pb = PipelineBuilder::new("calendar-e2e");
        pb.block("data", "t/data".parse().unwrap());
        pb.block("prep", "std/preprocess.tabular".parse().unwrap())
            .input("data", "data.out")
            .with(json!({ "target": "y", "steps": [
                { "select": { "columns": ["a", "ts", "cat", "y"] } },
                { "calendar": { "column": "ts", "parts": ["hour", "weekday"], "cyclic": true, "drop_source": true } },
                { "split": { "test": 0.2, "seed": 3 } },
                { "scale": { "method": "standard", "columns": ["a"] } },
                { "encode": { "method": "one_hot", "columns": ["cat", "ts_weekday"] } },
            ] }));
        pb.block("train", "std/train.smartcore".parse().unwrap())
            .input("train", "prep.train")
            .with(json!({ "algorithm": "logistic_regression" }));
        pb.block("pkg", "std/package".parse().unwrap())
            .input("model", "train.model")
            .input("preprocess", "prep.transform");
        pb.block("predict", "std/predict.batch".parse().unwrap())
            .input("package", "pkg.package")
            .input("data", "data.out")
            .with(json!({ "keep_columns": ["id"] }));
        let p = pb.build(&reg).unwrap();
        let store = Arc::new(MemoryStore::new());
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(&store) as Arc<dyn ArtifactStore>
        ));
        let s = rt.run(&p).await.unwrap();
        assert!(s.is_success(), "{s:#?}");
        let out = read_output(&store, &s).await;

        // Served path: JSON rows with RFC 3339 strings -> apply_json -> predictor.
        let dir = tempfile::tempdir().unwrap();
        let pkg_id = s.nodes["pkg"].outputs["package"];
        let pkg = Package::load(store.as_ref(), &pkg_id, &dir.path().join("pkg"))
            .await
            .unwrap();
        let (_, tdir) = pkg.transform().unwrap();
        let t = FittedTransform::from_dir(&tdir).unwrap();
        let json_rows = Value::Array(
            (0..n)
                .map(|i| json!({ "a": a[i], "ts": ts_strings[i], "cat": cat[i] }))
                .collect(),
        );
        let tb = t.apply_json(&json_rows).unwrap();
        let model = pkg.model().manifest().clone();
        let r = rows(&tb, &feature_names(&model, &tb, t.target()).unwrap()).unwrap();
        let loaded = predictors
            .get(pkg.flavor(), true)
            .unwrap()
            .load(pkg.model(), &pkg.model_dir())
            .await
            .unwrap();
        let want = loaded
            .predict_batch(r.into_iter().map(PredictInput::Json).collect())
            .await
            .unwrap();
        let want = parse_outputs(want, n).unwrap();

        let got = out
            .column_by_name("prediction")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let want_pred: Vec<i64> = want.values.iter().map(|v| v.as_i64().unwrap()).collect();
        assert_eq!(got.values().to_vec(), want_pred);
        assert!(
            want_pred.contains(&0) && want_pred.contains(&1),
            "{want_pred:?}"
        );
        let got_p = out
            .column_by_name("probability")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(got_p.values().to_vec(), want.proba.unwrap());
    }
}
