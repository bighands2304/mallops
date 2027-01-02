//! The input profile of a model (`profile.json`): expected bounds of its numeric columns, fitted on
//! the training data by `std/monitor.profile`, bundled by `std/package` and read by the server.
//!
//! The profile holds no data rows, only two bounds per column.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

const SCHEMA_VERSION: u32 = 1;
const MIN_WINDOW: usize = 10;

/// The limits shared by the block's `with:` and a `profile.json`.
fn check_limits(window: usize, consecutive: usize, max_out: f64) -> Result<(), &'static str> {
    if window < MIN_WINDOW {
        return Err("`window` must be at least 10");
    }
    if consecutive < 1 {
        return Err("`consecutive` must be at least 1");
    }
    if !(0.0..1.0).contains(&max_out) {
        return Err("`max_out` must be in [0, 1)");
    }
    Ok(())
}

/// How the bounds of a column were fitted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub(crate) enum Method {
    /// The `q` and `1 - q` quantiles.
    #[default]
    Quantile,
    /// Mean ± `k` population standard deviations.
    Zscore,
}

/// Expected range of one column, bounds included.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bounds {
    pub(crate) lo: f64,
    pub(crate) hi: f64,
}

/// `profile.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    pub(crate) schema_version: u32,
    pub(crate) method: Method,
    /// Number of recent rows checked together.
    pub(crate) window: usize,
    /// Number of windows in a row above `max_out` that raise the alert.
    pub(crate) consecutive: usize,
    /// Largest tolerated share of values outside the bounds.
    pub(crate) max_out: f64,
    pub(crate) columns: BTreeMap<String, Bounds>,
}

impl Profile {
    /// Reads, deserializes and validates a `profile.json` file.
    #[cfg(any(feature = "package", feature = "serve-http"))]
    pub(crate) fn read(path: &std::path::Path) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
        let profile: Self = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        profile.validate()?;
        Ok(profile)
    }

    /// Checks the invariants a consumer relies on; the message names the broken one.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!(
                "unsupported schema_version {}",
                self.schema_version
            ));
        }
        check_limits(self.window, self.consecutive, self.max_out)?;
        if self.columns.is_empty() {
            return Err("`columns` must not be empty".into());
        }
        for (name, b) in &self.columns {
            if !(b.lo.is_finite() && b.hi.is_finite() && b.lo <= b.hi) {
                return Err(format!("column `{name}` needs finite `lo` <= `hi`"));
            }
        }
        Ok(())
    }
}

#[cfg(feature = "monitor-profile")]
pub(crate) use block::MonitorProfile;
#[cfg(all(test, feature = "monitor-profile", feature = "serve-http"))]
pub(crate) use block::{Config, fit};

#[cfg(feature = "monitor-profile")]
mod block {
    use std::collections::{BTreeMap, BTreeSet};

    use arrow_array::cast::AsArray;
    use arrow_array::types::Float64Type;
    use arrow_array::{Array, RecordBatch};
    use arrow_cast::cast;
    use arrow_schema::DataType;
    use mallops_core::{
        ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CancelToken, Context,
        DraftPayload, Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, ResolvedPorts,
        Stage, ValidationError,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};

    use super::{Bounds, Method, Profile, SCHEMA_VERSION, check_limits};
    use crate::ingest::{DATA_FILE, blocking, parse_config, read_parquet_batch};
    use crate::{PROFILE_FILE, PROFILE_FLAVOR};

    const DATA: &str = "data";
    const STEP: &str = "step";

    /// Artifact kind accepted on the `data` input port.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    enum InputKind {
        /// Raw dataset (`kind: dataset`).
        #[default]
        Dataset,
        /// Preprocessed features (`kind: features`); excludes `metadata.target` if set.
        Features,
    }

    const fn default_q() -> f64 {
        0.005
    }
    const fn default_k() -> f64 {
        3.0
    }
    const fn default_window() -> usize {
        100
    }
    const fn default_consecutive() -> usize {
        3
    }
    const fn default_max_out() -> f64 {
        0.05
    }

    /// Validated `with:` configuration.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    // `with:` may also be `null`.
    #[cfg_attr(feature = "schema", schemars(extend("type" = ["object", "null"])))]
    pub(crate) struct Config {
        /// Artifact kind accepted on `data`: `dataset` or `features`.
        #[serde(default)]
        input: InputKind,
        /// Columns to profile; defaults to every numeric column.
        columns: Option<Vec<String>>,
        /// How the bounds are fitted.
        #[serde(default)]
        method: Method,
        /// `quantile`: the bounds are the `q` and `1 - q` quantiles.
        #[serde(default = "default_q")]
        #[cfg_attr(feature = "schema", schemars(range(min = 0.0, max = 0.5)))]
        q: f64,
        /// `zscore`: the bounds are mean ± `k` standard deviations.
        #[serde(default = "default_k")]
        #[cfg_attr(feature = "schema", schemars(range(min = 0.0)))]
        k: f64,
        /// Number of recent rows checked together.
        #[serde(default = "default_window")]
        #[cfg_attr(feature = "schema", schemars(range(min = 10)))]
        window: usize,
        /// Number of windows in a row above `max_out` that raise the alert.
        #[serde(default = "default_consecutive")]
        #[cfg_attr(feature = "schema", schemars(range(min = 1)))]
        consecutive: usize,
        /// Largest tolerated share of values outside the bounds.
        #[serde(default = "default_max_out")]
        #[cfg_attr(feature = "schema", schemars(range(min = 0.0, max = 1.0)))]
        max_out: f64,
    }

    impl Config {
        pub(crate) fn parse(config: &Value) -> Result<Self, Error> {
            let empty = json!({});
            let cfg: Self = parse_config(if config.is_null() { &empty } else { config })?;
            let err = |m: &str| Err(Error::Config(m.into()));
            if let Some(c) = &cfg.columns
                && (c.is_empty() || c.iter().collect::<BTreeSet<_>>().len() != c.len())
            {
                return err("`columns` must be a non-empty list without repeats");
            }
            if !(cfg.q > 0.0 && cfg.q < 0.5) {
                return err("`q` must be between 0 and 0.5, both excluded");
            }
            if !cfg.k.is_finite() || cfg.k <= 0.0 {
                return err("`k` must be positive");
            }
            check_limits(cfg.window, cfg.consecutive, cfg.max_out)
                .map_err(|m| Error::Config(m.into()))?;
            if cfg.method == Method::Quantile && 2.0 * cfg.q >= cfg.max_out {
                return err(
                    "`method: quantile` needs `2 * q < max_out`, or the training data itself \
                     would exceed `max_out`",
                );
            }
            Ok(cfg)
        }
    }

    fn invalid(path: impl Into<String>, message: impl Into<String>) -> Error {
        Error::Validation(vec![ValidationError::new(path, message)])
    }

    /// Quantile `p` of a non-empty sorted slice: linear interpolation between the two nearest
    /// ranks (Hyndman-Fan type 7, the NumPy and R default).
    fn quantile(sorted: &[f64], p: f64) -> f64 {
        let h = (sorted.len() - 1) as f64 * p;
        let i = h.floor() as usize;
        let next = sorted[(i + 1).min(sorted.len() - 1)];
        sorted[i] + (h - h.floor()) * (next - sorted[i])
    }

    /// Bounds of a non-empty slice of finite values.
    fn bounds(cfg: &Config, values: &mut [f64]) -> Bounds {
        match cfg.method {
            Method::Quantile => {
                values.sort_unstable_by(f64::total_cmp);
                Bounds {
                    lo: quantile(values, cfg.q),
                    hi: quantile(values, 1.0 - cfg.q),
                }
            }
            Method::Zscore => {
                let n = values.len() as f64;
                let mean = values.iter().sum::<f64>() / n;
                let std = (values.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n).sqrt();
                Bounds {
                    lo: mean - cfg.k * std,
                    hi: mean + cfg.k * std,
                }
            }
        }
    }

    /// The profile of `batch`. When `exclude` is set (`input: features` with `metadata.target`),
    /// that column is omitted from the default selection and rejected if named in `columns`.
    pub(crate) fn fit(
        cfg: &Config,
        batch: &RecordBatch,
        exclude: Option<&str>,
        cancel: &CancelToken,
    ) -> Result<Profile, Error> {
        if batch.num_rows() == 0 {
            return Err(invalid(DATA, "dataset has no rows"));
        }
        let names: Vec<String> = match &cfg.columns {
            Some(c) => c.clone(),
            None => batch
                .schema()
                .fields()
                .iter()
                .filter(|f| f.data_type().is_numeric() && exclude != Some(f.name().as_str()))
                .map(|f| f.name().clone())
                .collect(),
        };
        if names.is_empty() {
            return Err(invalid("columns", "the dataset has no numeric column"));
        }
        let mut columns = BTreeMap::new();
        for name in names {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let path = format!("columns.{name}");
            if exclude == Some(name.as_str()) {
                return Err(invalid(
                    &path,
                    "target column cannot be profiled with `input: features`",
                ));
            }
            let column = batch
                .column_by_name(&name)
                .ok_or_else(|| invalid(&path, "column missing in `data`"))?;
            let bad = || invalid(&path, format!("type {} is not numeric", column.data_type()));
            if !column.data_type().is_numeric() {
                return Err(bad());
            }
            // ponytail: compared as f64, integers above 2^53 lose precision.
            let floats = cast(column, &DataType::Float64).map_err(|_| bad())?;
            let mut values: Vec<f64> = floats
                .as_primitive::<Float64Type>()
                .iter()
                .flatten()
                .filter(|x| x.is_finite())
                .collect();
            if values.is_empty() {
                return Err(invalid(path, "no finite value"));
            }
            let b = bounds(cfg, &mut values);
            columns.insert(name, b);
        }
        let profile = Profile {
            schema_version: SCHEMA_VERSION,
            method: cfg.method,
            window: cfg.window,
            consecutive: cfg.consecutive,
            max_out: cfg.max_out,
            columns,
        };
        // Extreme values overflow to infinity, which JSON would write as `null`.
        profile.validate().map_err(|m| invalid("columns", m))?;
        Ok(profile)
    }

    /// The `std/monitor.profile` block.
    pub(crate) struct MonitorProfile {
        spec: BlockSpec,
    }

    impl MonitorProfile {
        /// Creates `std/monitor.profile`.
        ///
        /// Note: bump `BlockSpec.version` when the fit of the bounds changes.
        pub(crate) fn new() -> Self {
            let spec = BlockSpec::new("std/monitor.profile", "0.2.0", Stage::Monitor)
                .with_input(Port::new(DATA, ArtifactKind::Dataset).with_format("parquet"))
                .with_output(
                    Port::new(STEP, ArtifactKind::Transform)
                        .with_format("json")
                        .with_flavor(PROFILE_FLAVOR),
                );
            #[cfg(feature = "schema")]
            let spec = spec.with_config_schema(crate::schema_of::<Config>());
            Self { spec }
        }
    }

    impl Block for MonitorProfile {
        fn spec(&self) -> &BlockSpec {
            &self.spec
        }

        fn validate_config(&self, config: &Value) -> Result<(), Error> {
            Config::parse(config).map(|_| ())
        }

        fn resolve_ports(&self, config: &Value) -> Result<ResolvedPorts, Error> {
            let cfg = Config::parse(config)?;
            let mut ports = ResolvedPorts::from(self.spec());
            if cfg.input == InputKind::Features {
                ports.inputs[0].kind = ArtifactKind::Features;
            }
            Ok(ports)
        }

        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            inputs: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move {
                let cfg = Config::parse(ctx.config())?;
                if ctx.cancel().is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let input = inputs.get(DATA)?;
                let exclude = (cfg.input == InputKind::Features)
                    .then(|| crate::meta_target(input.manifest()).map(str::to_owned))
                    .flatten();
                let data = ctx
                    .store()
                    .fetch(&input.id(), &ctx.workdir().join(DATA))
                    .await?
                    .join(DATA_FILE);
                let cancel = ctx.cancel().clone();
                let profile = blocking(move || {
                    let batch = read_parquet_batch(&data, &cancel)?;
                    fit(&cfg, &batch, exclude.as_deref(), &cancel)
                })
                .await?;

                let dir = ctx.workdir().join(STEP);
                std::fs::create_dir_all(&dir)
                    .map_err(|e| Error::Runtime(format!("{}: {e}", dir.display())))?;
                let bytes = serde_json::to_vec(&profile).map_err(|e| {
                    Error::Runtime(format!("failed to serialize {PROFILE_FILE}: {e}"))
                })?;
                let file = dir.join(PROFILE_FILE);
                std::fs::write(&file, bytes)
                    .map_err(|e| Error::Runtime(format!("{}: {e}", file.display())))?;

                let manifest =
                    Manifest::new(ArtifactKind::Transform, "json").with_flavor(PROFILE_FLAVOR);
                Ok(BlockOutcome::Produced(OutputDrafts::new().with(
                    STEP,
                    OutputDraft::new(manifest, DraftPayload::Dir(dir)),
                )))
            })
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Arc;

        use arrow_array::{
            ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatchIterator, StringArray,
        };
        use mallops_core::{
            ArtifactStore, BlockRegistry, CancelSource, MemoryStore, PipelineBuilder, Runtime,
            RuntimeConfig, Status,
        };

        use super::*;
        use crate::ingest::write_parquet;

        /// `x` = 0..=1000, a text column and a date column.
        fn sample() -> RecordBatch {
            RecordBatch::try_from_iter([
                (
                    "x",
                    Arc::new(Int64Array::from_iter_values(0..=1000)) as ArrayRef,
                ),
                ("name", Arc::new(StringArray::from(vec!["a"; 1001])) as _),
                ("day", Arc::new(Date32Array::from(vec![1; 1001])) as _),
            ])
            .unwrap()
        }

        fn floats(v: Vec<Option<f64>>) -> RecordBatch {
            RecordBatch::try_from_iter([("x", Arc::new(Float64Array::from(v)) as ArrayRef)])
                .unwrap()
        }

        fn run(batch: &RecordBatch, cfg: Value) -> Result<Profile, Error> {
            fit(
                &Config::parse(&cfg).unwrap(),
                batch,
                None,
                &CancelSource::new().token(),
            )
        }

        fn close(b: Bounds, lo: f64, hi: f64) {
            assert!(
                (b.lo - lo).abs() < 1e-9 && (b.hi - hi).abs() < 1e-9,
                "{b:?}"
            );
        }

        #[test]
        fn quantile_bounds_on_numeric_columns_only() {
            let p = run(&sample(), Value::Null).unwrap();
            assert_eq!(p.columns.keys().collect::<Vec<_>>(), ["x"]);
            close(p.columns["x"], 5.0, 995.0);
            assert_eq!((p.window, p.consecutive, p.max_out), (100, 3, 0.05));
            assert_eq!((p.schema_version, p.method), (1, Method::Quantile));
            // type 7 interpolates between ranks: h = 3 * q
            let p = run(
                &floats(vec![Some(40.0), Some(10.0), Some(30.0), Some(20.0)]),
                json!({"q": 0.1, "max_out": 0.5}),
            )
            .unwrap();
            close(p.columns["x"], 13.0, 37.0);
        }

        #[test]
        fn zscore_bounds_skip_missing_and_non_finite_values() {
            // mean 5, population std 2
            let mut v: Vec<Option<f64>> = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
                .into_iter()
                .map(Some)
                .collect();
            v.extend([
                None,
                Some(f64::NAN),
                Some(f64::INFINITY),
                Some(f64::NEG_INFINITY),
            ]);
            let cfg = json!({"method": "zscore", "k": 2.0, "max_out": 0.0});
            let p = run(&floats(v), cfg).unwrap();
            close(p.columns["x"], 1.0, 9.0);
        }

        #[test]
        fn data_errors_are_validation_errors() {
            let path = |b: &RecordBatch, cfg: Value| match run(b, cfg) {
                Err(Error::Validation(e)) => e[0].path.clone(),
                other => panic!("{other:?}"),
            };
            assert_eq!(path(&floats(vec![]), json!({})), "data");
            for column in ["nope", "name", "day"] {
                assert_eq!(
                    path(&sample(), json!({"columns": [column]})),
                    format!("columns.{column}")
                );
            }
            let nan = floats(vec![None, Some(f64::NAN)]);
            assert_eq!(path(&nan, json!({})), "columns.x");
            let text = sample().project(&[1]).unwrap();
            assert_eq!(path(&text, json!({})), "columns");
            // bounds that overflow are refused instead of written as `null`
            let huge = floats(vec![Some(f64::MAX), Some(f64::MAX)]);
            assert_eq!(path(&huge, json!({"method": "zscore"})), "columns");
        }

        #[test]
        fn config_validation() {
            for ok in [
                Value::Null,
                json!({}),
                json!({"input": "dataset"}),
                json!({"input": "features"}),
                json!({"window": 10, "consecutive": 1, "max_out": 0.5, "q": 0.2}),
                json!({"method": "zscore", "max_out": 0.0}),
            ] {
                assert!(Config::parse(&ok).is_ok(), "{ok}");
            }
            for bad in [
                json!({"input": "model"}),
                json!({"columns": []}),
                json!({"columns": ["a", "a"]}),
                json!({"method": "iqr"}),
                json!({"q": 0.0}),
                json!({"q": 0.5, "max_out": 0.99}),
                json!({"q": 0.025}),
                json!({"max_out": 0.0}),
                json!({"k": 0.0}),
                json!({"window": 9}),
                json!({"consecutive": 0}),
                json!({"max_out": 1.0}),
                json!({"max_out": -0.1}),
                json!({"nope": 1}),
                json!({"columns": ["${secret:K}"]}),
            ] {
                assert!(
                    matches!(Config::parse(&bad), Err(Error::Config(_))),
                    "{bad}"
                );
            }
        }

        struct Src {
            spec: BlockSpec,
            batch: RecordBatch,
            manifest: Manifest,
        }

        impl Src {
            fn dataset() -> Self {
                Self {
                    spec: BlockSpec::new("t/data", "1", Stage::Ingest).with_output(
                        Port::new("out", ArtifactKind::Dataset).with_format("parquet"),
                    ),
                    batch: sample(),
                    manifest: Manifest::new(ArtifactKind::Dataset, "parquet"),
                }
            }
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
                    let path = ctx.workdir().join(DATA_FILE);
                    let batch =
                        RecordBatchIterator::new([Ok(self.batch.clone())], self.batch.schema());
                    write_parquet(batch, &path, &path, ctx.cancel())?;
                    let d = OutputDraft::new(self.manifest.clone(), DraftPayload::File(path));
                    Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", d)))
                })
            }
        }

        #[tokio::test]
        async fn deterministic_artifact_and_cache_hit() {
            let mut reg = BlockRegistry::new();
            reg.register(Arc::new(Src::dataset())).unwrap();
            reg.register(Arc::new(MonitorProfile::new())).unwrap();
            let mut b = PipelineBuilder::new("profile");
            b.block("data", "t/data".parse().unwrap());
            b.block("prof", "std/monitor.profile".parse().unwrap())
                .input("data", "data.out");
            let p = b.build(&reg).unwrap();

            let mut ids = Vec::new();
            let mut store = Arc::new(MemoryStore::new());
            for (fresh, cached) in [(false, false), (false, true), (true, false)] {
                if fresh {
                    store = Arc::new(MemoryStore::new());
                }
                let rt = Runtime::new(RuntimeConfig::new(
                    Arc::clone(&store) as Arc<dyn ArtifactStore>
                ));
                let s = rt.run(&p).await.unwrap();
                assert_eq!(s.nodes["prof"].status, Status::Succeeded);
                assert_eq!(s.nodes["prof"].cached, cached);
                ids.push(s.nodes["prof"].outputs[STEP]);
            }
            assert!(ids.iter().all(|i| *i == ids[0]), "{ids:?}");

            let artifact = store.get(&ids[0]).await.unwrap().unwrap();
            let m = artifact.manifest();
            assert_eq!(
                (m.kind, m.format.as_str(), m.flavor.as_deref()),
                (ArtifactKind::Transform, "json", Some(PROFILE_FLAVOR))
            );
            let tmp = tempfile::tempdir().unwrap();
            let dir = store.fetch(&ids[0], &tmp.path().join("p")).await.unwrap();
            let bytes = std::fs::read(dir.join(PROFILE_FILE)).unwrap();
            let got: Profile = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(got, run(&sample(), Value::Null).unwrap());
        }

        #[tokio::test]
        async fn features_input_excludes_target_and_rejects_it_in_columns() {
            let batch = RecordBatch::try_from_iter([
                (
                    "x",
                    Arc::new(Int64Array::from_iter_values(0..=100)) as ArrayRef,
                ),
                ("y", Arc::new(Int64Array::from_iter_values(0..=100)) as _),
            ])
            .unwrap();
            let run_with = |kind: ArtifactKind, target: Option<&'static str>, cfg: Value| {
                let batch = batch.clone();
                async move {
                    let mut manifest = Manifest::new(kind, "parquet");
                    if let Some(t) = target {
                        manifest = manifest.with_metadata_entry("target", json!(t));
                    }
                    let src = Src {
                        spec: BlockSpec::new("t/in", "1", Stage::Preprocess)
                            .with_output(Port::new("out", kind).with_format("parquet")),
                        batch,
                        manifest,
                    };
                    let mut reg = BlockRegistry::new();
                    reg.register(Arc::new(src)).unwrap();
                    reg.register(Arc::new(MonitorProfile::new())).unwrap();
                    let mut b = PipelineBuilder::new("p");
                    b.block("src", "t/in".parse().unwrap());
                    b.block("prof", "std/monitor.profile".parse().unwrap())
                        .input("data", "src.out")
                        .with(cfg);
                    let p = b.build(&reg).unwrap();
                    let store = Arc::new(MemoryStore::new());
                    let rt = Runtime::new(RuntimeConfig::new(
                        Arc::clone(&store) as Arc<dyn ArtifactStore>
                    ));
                    let s = rt.run(&p).await.unwrap();
                    (s, store)
                }
            };

            // `features` with `metadata.target` excludes `y` by default.
            let (s, store) = run_with(
                ArtifactKind::Features,
                Some("y"),
                json!({"input": "features"}),
            )
            .await;
            assert_eq!(s.nodes["prof"].status, Status::Succeeded);
            let tmp = tempfile::tempdir().unwrap();
            let dir = store
                .fetch(&s.nodes["prof"].outputs[STEP], &tmp.path().join("f1"))
                .await
                .unwrap();
            let got: Profile =
                serde_json::from_slice(&std::fs::read(dir.join(PROFILE_FILE)).unwrap()).unwrap();
            assert_eq!(got.columns.keys().collect::<Vec<_>>(), ["x"]);

            // `features` without `metadata.target` profiles all numeric columns.
            let (s, store) =
                run_with(ArtifactKind::Features, None, json!({"input": "features"})).await;
            assert_eq!(s.nodes["prof"].status, Status::Succeeded);
            let dir = store
                .fetch(&s.nodes["prof"].outputs[STEP], &tmp.path().join("f2"))
                .await
                .unwrap();
            let got: Profile =
                serde_json::from_slice(&std::fs::read(dir.join(PROFILE_FILE)).unwrap()).unwrap();
            assert_eq!(got.columns.keys().collect::<Vec<_>>(), ["x", "y"]);

            // `features` with target named in `columns` fails validation at `columns.<name>`.
            let (s, _) = run_with(
                ArtifactKind::Features,
                Some("y"),
                json!({"input": "features", "columns": ["x", "y"]}),
            )
            .await;
            assert_eq!(s.nodes["prof"].status, Status::Failed);
            assert!(
                matches!(
                    &s.nodes["prof"].error,
                    Some(Error::Validation(e)) if e[0].path == "columns.y"
                ),
                "{:?}",
                s.nodes["prof"].error
            );

            // `dataset` keeps `y` even if `metadata.target` is set.
            let (s, store) = run_with(ArtifactKind::Dataset, Some("y"), json!({})).await;
            assert_eq!(s.nodes["prof"].status, Status::Succeeded);
            let dir = store
                .fetch(&s.nodes["prof"].outputs[STEP], &tmp.path().join("d"))
                .await
                .unwrap();
            let got: Profile =
                serde_json::from_slice(&std::fs::read(dir.join(PROFILE_FILE)).unwrap()).unwrap();
            assert_eq!(got.columns.keys().collect::<Vec<_>>(), ["x", "y"]);
        }

        #[test]
        fn wrong_input_kind_rejected_by_pipeline_validation() {
            let mut reg = BlockRegistry::new();
            reg.register(Arc::new(Src::dataset())).unwrap();
            reg.register(Arc::new(Src {
                spec: BlockSpec::new("t/feat", "1", Stage::Preprocess)
                    .with_output(Port::new("out", ArtifactKind::Features).with_format("parquet")),
                batch: sample(),
                manifest: Manifest::new(ArtifactKind::Features, "parquet"),
            }))
            .unwrap();
            reg.register(Arc::new(MonitorProfile::new())).unwrap();

            for (src, cfg) in [
                ("t/feat", json!({})),
                ("t/data", json!({"input": "features"})),
            ] {
                let mut b = PipelineBuilder::new("p");
                b.block("src", src.parse().unwrap());
                b.block("prof", "std/monitor.profile".parse().unwrap())
                    .input("data", "src.out")
                    .with(cfg);
                assert!(matches!(b.build(&reg), Err(Error::Validation(_))), "{src}");
            }
        }

        #[cfg(feature = "package")]
        #[tokio::test]
        async fn step_is_packed_by_inference_and_loaded() {
            use mallops_core::{MemorySecretProvider, RunId};

            let mut reg = BlockRegistry::new();
            reg.register(Arc::new(Src::dataset())).unwrap();
            reg.register(Arc::new(MonitorProfile::new())).unwrap();
            let mut b = PipelineBuilder::new("p");
            b.block("data", "t/data".parse().unwrap());
            b.block("watch", "std/monitor.profile".parse().unwrap())
                .input("data", "data.out");
            let p = b.build(&reg).unwrap();
            let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
            let rt = Runtime::new(RuntimeConfig::new(Arc::clone(&store)));
            let s = rt.run(&p).await.unwrap();
            let step = store
                .get(&s.nodes["watch"].outputs[STEP])
                .await
                .unwrap()
                .unwrap();

            let wd = tempfile::tempdir().unwrap();
            let ctx = Context::new(
                RunId::new(),
                wd.path().to_path_buf(),
                Arc::clone(&store),
                json!({
                    "nodes": {
                        "api": { "use": "std/source.http", "in": {}, "with": {} },
                        "watch": { "use": "std/monitor.profile", "in": { "data": "api.rows" } },
                        "reply": { "use": "std/sink.reply", "in": { "data": "watch.rows" }, "with": {} },
                    }
                }),
                CancelSource::new().token(),
                Arc::new(MemorySecretProvider::default()),
            );
            let BlockOutcome::Produced(drafts) = crate::inference::Inference::new()
                .run(&ctx, Inputs::new().with("step.watch", step))
                .await
                .unwrap()
            else {
                panic!("skipped");
            };
            let draft = drafts.get("package").unwrap();
            let pkg_id = store
                .put(draft.manifest.clone(), draft.payload.as_source())
                .await
                .unwrap();
            let dest = tempfile::tempdir().unwrap();
            let loaded =
                crate::InferencePackage::load(store.as_ref(), &pkg_id, &dest.path().join("pkg"))
                    .await
                    .unwrap();
            assert_eq!(loaded.summary()["flavors"], json!([PROFILE_FLAVOR]));
        }

        /// `std/monitor.profile` 0.1.0: `profile` blob output, no `step`.
        struct OldProfile(BlockSpec);

        impl Block for OldProfile {
            fn spec(&self) -> &BlockSpec {
                &self.0
            }
            fn run<'a>(
                &'a self,
                _: &'a Context,
                _: Inputs,
            ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
                Box::pin(async {
                    let m = Manifest::new(ArtifactKind::Blob, "json")
                        .with_metadata_entry("role", json!("profile"));
                    let d = OutputDraft::new(m, DraftPayload::Bytes(b"{}".to_vec()));
                    Ok(BlockOutcome::Produced(
                        OutputDrafts::new().with("profile", d),
                    ))
                })
            }
        }

        struct Downstream(BlockSpec);

        impl Block for Downstream {
            fn spec(&self) -> &BlockSpec {
                &self.0
            }
            fn run<'a>(
                &'a self,
                _: &'a Context,
                inputs: Inputs,
            ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
                Box::pin(async move {
                    let _ = inputs.get(STEP)?;
                    let d = OutputDraft::new(
                        Manifest::new(ArtifactKind::Blob, "json"),
                        DraftPayload::Bytes(b"{}".to_vec()),
                    );
                    Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", d)))
                })
            }
        }

        #[tokio::test]
        async fn reruns_over_cache_entry_of_0_1_0_and_runs_downstream() {
            let store = Arc::new(MemoryStore::new());
            let run_old = || {
                let store = Arc::clone(&store);
                async move {
                    let mut reg = BlockRegistry::new();
                    reg.register(Arc::new(Src::dataset())).unwrap();
                    let old_spec = BlockSpec::new("std/monitor.profile", "0.1.0", Stage::Monitor)
                        .with_input(Port::new(DATA, ArtifactKind::Dataset).with_format("parquet"))
                        .with_output(Port::new("profile", ArtifactKind::Blob).with_format("json"));
                    reg.register(Arc::new(OldProfile(old_spec))).unwrap();
                    let mut b = PipelineBuilder::new("p");
                    b.block("data", "t/data".parse().unwrap());
                    b.block("prof", "std/monitor.profile".parse().unwrap())
                        .input("data", "data.out");
                    let p = b.build(&reg).unwrap();
                    Runtime::new(RuntimeConfig::new(store as Arc<dyn ArtifactStore>))
                        .run(&p)
                        .await
                        .unwrap()
                }
            };
            let s = run_old().await;
            assert!(s.is_success() && !s.nodes["prof"].outputs.contains_key(STEP));
            let s = run_old().await;
            assert!(s.nodes["prof"].cached, "the entry of 0.1.0 is in the cache");

            let run_new = || {
                let store = Arc::clone(&store);
                async move {
                    let mut reg = BlockRegistry::new();
                    reg.register(Arc::new(Src::dataset())).unwrap();
                    reg.register(Arc::new(MonitorProfile::new())).unwrap();
                    let down_spec = BlockSpec::new("t/down", "1", Stage::Package)
                        .with_input(
                            Port::new(STEP, ArtifactKind::Transform)
                                .with_format("json")
                                .with_flavor(PROFILE_FLAVOR),
                        )
                        .with_output(Port::new("out", ArtifactKind::Blob).with_format("json"));
                    reg.register(Arc::new(Downstream(down_spec))).unwrap();
                    let mut b = PipelineBuilder::new("p");
                    b.block("data", "t/data".parse().unwrap());
                    b.block("prof", "std/monitor.profile".parse().unwrap())
                        .input("data", "data.out");
                    b.block("down", "t/down".parse().unwrap())
                        .input(STEP, "prof.step");
                    let p = b.build(&reg).unwrap();
                    Runtime::new(RuntimeConfig::new(store as Arc<dyn ArtifactStore>))
                        .run(&p)
                        .await
                        .unwrap()
                }
            };
            let s = run_new().await;
            assert!(s.is_success());
            assert!(s.nodes["data"].cached, "same input as the entry of 0.1.0");
            assert!(!s.nodes["prof"].cached, "0.2.0 must rerun over 0.1.0 cache");
            assert!(s.nodes["prof"].outputs.contains_key(STEP));
            assert_eq!(s.nodes["down"].status, Status::Succeeded);
            assert!(!s.nodes["down"].cached);

            let s = run_new().await;
            assert!(s.nodes["prof"].cached && s.nodes["down"].cached);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::Profile;

    fn doc() -> Value {
        json!({
            "schema_version": 1, "method": "quantile", "window": 100, "consecutive": 3,
            "max_out": 0.05, "columns": { "x": { "lo": 1.0, "hi": 2.0 } }
        })
    }

    #[test]
    fn validate_checks_every_invariant() {
        let parse = |v: Value| serde_json::from_value::<Profile>(v).unwrap();
        assert_eq!(parse(doc()).validate(), Ok(()));
        for (key, value) in [
            ("schema_version", json!(2)),
            ("window", json!(9)),
            ("consecutive", json!(0)),
            ("max_out", json!(1.0)),
            ("max_out", json!(-0.1)),
            ("columns", json!({ "x": { "lo": 2.0, "hi": 1.0 } })),
            ("columns", json!({})),
        ] {
            let mut d = doc();
            d[key] = value;
            assert!(parse(d.clone()).validate().is_err(), "{d}");
        }
        for (lo, hi) in [(f64::NAN, 1.0), (0.0, f64::INFINITY)] {
            let mut p = parse(doc());
            let b = p.columns.get_mut("x").unwrap();
            (b.lo, b.hi) = (lo, hi);
            assert!(p.validate().is_err(), "{lo} {hi}");
        }
        let mut unknown = doc();
        unknown["extra"] = json!(1);
        assert!(serde_json::from_value::<Profile>(unknown).is_err());
    }
}
