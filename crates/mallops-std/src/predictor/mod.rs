//! Predictor contract (ADR-0007 D6/D7): turns a model artifact into something that answers
//! prediction requests. The core stays model-agnostic; consumers pick a [`Predictor`] by the
//! artifact's `flavor` through a [`PredictorRegistry`].

pub mod conformance;
#[cfg(feature = "predict-external")]
pub mod external;
#[cfg(feature = "predict-onnx")]
pub mod onnx;
#[cfg(feature = "predict-smartcore")]
pub mod smartcore;

use std::{collections::HashMap, path::Path, sync::Arc};

use mallops_core::{Artifact, BoxFuture, Error};

#[cfg(feature = "predict-external")]
pub use external::ExternalPythonPredictor;
#[cfg(feature = "predict-onnx")]
pub use onnx::OnnxPredictor;
#[cfg(feature = "predict-smartcore")]
pub use smartcore::SmartcorePredictor;

/// A prediction request or response body.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PredictInput {
    /// A JSON document.
    Json(serde_json::Value),
    /// Opaque bytes with their media type.
    Bytes {
        /// Media type of `data`.
        content_type: String,
        /// The raw payload.
        data: Vec<u8>,
    },
}

/// Loads model artifacts of one or more flavors.
pub trait Predictor: Send + Sync {
    /// The artifact `flavor` values this predictor can load (non-empty).
    fn flavors(&self) -> &[&str];

    /// Whether loading a model runs code shipped in the artifact (pickle, joblib, …).
    /// Such predictors are refused by [`PredictorRegistry::get`] unless trust is given.
    fn executes_code(&self) -> bool;

    /// Loads the model whose payload files are in `payload_dir`.
    ///
    /// # Errors
    ///
    /// Any [`Error`] if the payload is missing or malformed.
    fn load<'a>(
        &'a self,
        artifact: &'a Artifact,
        payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>>;
}

/// A model loaded in memory, ready to predict.
pub trait LoadedPredictor: Send + Sync {
    /// Predicts one input.
    ///
    /// # Errors
    ///
    /// Any [`Error`] if the input is malformed or the model fails.
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>>;

    /// Predicts a batch; outputs are in input order.
    ///
    /// # Errors
    ///
    /// Any [`Error`] if any input is malformed or the model fails.
    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>>;
}

/// Resolves a [`Predictor`] by artifact flavor. Local instance, no global state.
#[derive(Default)]
pub struct PredictorRegistry {
    by_flavor: HashMap<String, Arc<dyn Predictor>>,
}

impl PredictorRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `predictor` for all its flavors, atomically.
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] if it has no flavors, repeats a flavor, or a flavor is already
    /// registered; the registry is left unchanged.
    pub fn register(&mut self, predictor: Arc<dyn Predictor>) -> Result<(), Error> {
        let flavors = predictor.flavors();
        if flavors.is_empty() {
            return Err(Error::validation("", "predictor declares no flavors"));
        }
        for (i, f) in flavors.iter().enumerate() {
            if flavors[..i].contains(f) || self.by_flavor.contains_key(*f) {
                return Err(Error::validation(
                    "",
                    format!("duplicate predictor flavor `{f}`"),
                ));
            }
        }
        for f in flavors {
            self.by_flavor
                .insert((*f).to_owned(), Arc::clone(&predictor));
        }
        Ok(())
    }

    /// Returns the predictor for `flavor`, enforcing the code-execution trust policy.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if no predictor handles `flavor`, or it executes code and
    /// `trust_unsafe_flavors` is false.
    pub fn get(
        &self,
        flavor: &str,
        trust_unsafe_flavors: bool,
    ) -> Result<Arc<dyn Predictor>, Error> {
        let predictor = self
            .by_flavor
            .get(flavor)
            .ok_or_else(|| Error::Config(format!("no predictor for flavor `{flavor}`")))?;
        if predictor.executes_code() && !trust_unsafe_flavors {
            return Err(Error::Config(format!(
                "flavor `{flavor}` executes code from the artifact; pass --trust-unsafe-flavors to serve it"
            )));
        }
        Ok(Arc::clone(predictor))
    }
}

/// Registers every feature-enabled standard predictor into `registry`.
///
/// # Errors
///
/// [`Error::Validation`] if a standard flavor is already registered.
#[allow(unused_variables)] // with only `predictor` enabled nothing is registered
pub fn register_std_predictors(registry: &mut PredictorRegistry) -> Result<(), Error> {
    #[cfg(feature = "predict-smartcore")]
    registry.register(Arc::new(SmartcorePredictor::new()))?;
    #[cfg(feature = "predict-external")]
    registry.register(Arc::new(ExternalPythonPredictor::new()))?;
    #[cfg(feature = "predict-onnx")]
    registry.register(Arc::new(OnnxPredictor::new()))?;
    Ok(())
}

/// Resolves the predictor for `artifact`'s `flavor` under a block's trusted-pipeline policy
/// (ADR-0007 D7: code-executing flavors are allowed).
#[cfg(any(feature = "evaluate", feature = "predict-batch"))]
pub(crate) fn resolve_for_block(
    registry: &PredictorRegistry,
    artifact: &Artifact,
) -> Result<Arc<dyn Predictor>, Error> {
    let flavor = artifact.manifest().flavor.as_deref().ok_or_else(|| {
        Error::Runtime(format!(
            "{} artifact has no `flavor`",
            artifact.manifest().kind
        ))
    })?;
    // The pipeline is trusted at run time (ADR-0007 D7): code-executing flavors allowed.
    registry.get(flavor, true)
}

/// Resolves, fetches into `dir`, and loads a model artifact for a DAG block under the
/// trusted-pipeline policy (ADR-0007 D7).
#[cfg(feature = "evaluate")]
pub(crate) async fn load_for_block(
    ctx: &mallops_core::Context,
    registry: &PredictorRegistry,
    model: &Artifact,
    dir: &Path,
) -> Result<Box<dyn LoadedPredictor>, Error> {
    let predictor = resolve_for_block(registry, model)?;
    let dir = ctx.store().fetch(&model.id(), dir).await?;
    if ctx.cancel().is_cancelled() {
        return Err(Error::Cancelled);
    }
    predictor.load(model, &dir).await
}

/// Reads one prediction input as a feature row in `features` order: a JSON object with exactly
/// those keys, each a finite number or a boolean (`true` = `1.0`); anything else is an
/// [`Error::Runtime`].
#[cfg(any(feature = "predict-smartcore", feature = "predict-onnx"))]
pub(crate) fn feature_row(features: &[String], input: PredictInput) -> Result<Vec<f64>, Error> {
    let map = match input {
        PredictInput::Json(serde_json::Value::Object(map)) => map,
        PredictInput::Json(_) => {
            return Err(Error::Runtime(
                "predictor expects a JSON object of feature values".into(),
            ));
        }
        _ => {
            return Err(Error::Runtime("predictor expects JSON input".into()));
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
                    Error::Runtime(format!(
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

/// The `probabilities` key of a class: its string form.
#[cfg(any(feature = "predict-smartcore", feature = "predict-onnx"))]
pub(crate) fn class_key(class: &serde_json::Value) -> String {
    class
        .as_str()
        .map_or_else(|| class.to_string(), str::to_owned)
}

#[cfg(any(
    feature = "predict-external",
    feature = "predict-smartcore",
    feature = "predict-onnx"
))]
/// Errors unless `manifest` describes a model whose flavor is one of `flavors`.
pub(crate) fn expect_model(
    manifest: &mallops_core::Manifest,
    flavors: &[&str],
) -> Result<(), Error> {
    if manifest.kind != mallops_core::ArtifactKind::Model {
        return Err(Error::Config(format!(
            "expected a model artifact, got `{}`",
            manifest.kind
        )));
    }
    if !manifest
        .flavor
        .as_deref()
        .is_some_and(|f| flavors.contains(&f))
    {
        return Err(Error::Config(format!(
            "unsupported flavor {:?}",
            manifest.flavor
        )));
    }
    Ok(())
}

/// `v` as a JSON number; non-finite values are an [`Error::Runtime`].
#[cfg(any(feature = "predict-smartcore", feature = "predict-onnx"))]
pub(crate) fn number(v: f64) -> Result<serde_json::Value, Error> {
    serde_json::Number::from_f64(v)
        .map(serde_json::Value::Number)
        .ok_or_else(|| Error::Runtime("prediction produced a non-finite value".into()))
}

/// `dir/<preferred>` if it exists, else the only regular file in `payload_dir`.
#[cfg(any(feature = "predict-external", feature = "predict-onnx"))]
pub(crate) fn model_file(dir: &Path, preferred: &str) -> Result<std::path::PathBuf, Error> {
    let path = dir.join(preferred);
    if path.is_file() {
        return Ok(path);
    }
    let io = |e: std::io::Error| Error::Runtime(format!("{}: {e}", dir.display()));
    let files: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
        .map_err(io)?
        .filter_map(|e| e.ok().map(|e| e.path()).filter(|p| p.is_file()))
        .collect();
    <[std::path::PathBuf; 1]>::try_from(files)
        .map(|[f]| f)
        .map_err(|files| {
            Error::Runtime(format!(
                "{}: expected {preferred} or exactly one file, found {} files",
                dir.display(),
                files.len()
            ))
        })
}

/// Runs the CPU-bound `f` on tokio's blocking pool, so a prediction never stalls an async worker.
#[cfg(any(feature = "predict-onnx", feature = "predict-smartcore"))]
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Runtime(format!("blocking task failed: {e}")))?
}

/// Asserts that `predict` and `predict_batch` of the model `load` returns run on tokio's blocking
/// pool: with its only thread busy, neither can finish on the calling task.
#[cfg(all(test, any(feature = "predict-onnx", feature = "predict-smartcore")))]
pub(crate) fn assert_predicts_off_the_runtime(
    load: BoxFuture<'_, Result<Box<dyn LoadedPredictor>, Error>>,
    input: PredictInput,
) {
    use std::task::{Context, Poll, Waker};
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        let loaded = load.await.unwrap();
        for batch in [false, true] {
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            let gate = tokio::task::spawn_blocking(move || rx.recv());
            let mut fut: BoxFuture<'_, Result<(), Error>> = if batch {
                Box::pin(async { loaded.predict_batch(vec![input.clone()]).await.map(drop) })
            } else {
                Box::pin(async { loaded.predict(input.clone()).await.map(drop) })
            };
            let pending = fut.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            assert!(
                matches!(pending, Poll::Pending),
                "batch={batch}: ran on the caller"
            );
            tx.send(()).unwrap();
            gate.await.unwrap().unwrap();
            fut.await.unwrap();
        }
    });
}

/// Names in `io_schema.input` (strings, or `{"name", "type"}` objects), `None` when the manifest
/// declares no input. The single parser: a malformed `input` is an error, not "no input".
#[cfg(any(
    feature = "predict-external",
    feature = "predict-onnx",
    feature = "evaluate",
    feature = "predict-batch",
    all(feature = "serve-http", feature = "preprocess-tabular")
))]
pub(crate) fn feature_names(
    io_schema: Option<&serde_json::Value>,
) -> Result<Option<Vec<String>>, Error> {
    let Some(input) = io_schema.and_then(|s| s.get("input")) else {
        return Ok(None);
    };
    let bad = |why: String| Error::Runtime(format!("io_schema.input {why}"));
    input
        .as_array()
        .ok_or_else(|| bad("must be a list of names or {\"name\", \"type\"}".into()))?
        .iter()
        .enumerate()
        .map(|(i, f)| {
            f.as_str()
                .or_else(|| f.get("name")?.as_str())
                .map(str::to_owned)
                .ok_or_else(|| bad(format!("element {i} has no name")))
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

/// Predictions parsed from the predictor's outputs.
#[cfg(any(feature = "evaluate", feature = "predict-batch"))]
pub(crate) struct Predictions {
    pub(crate) values: Vec<serde_json::Value>,
    /// P(larger class) per row, present in every row or in none.
    pub(crate) proba: Option<Vec<f64>>,
}

/// Splits predictor outputs into `prediction` values and the all-or-none `probability`.
#[cfg(any(feature = "evaluate", feature = "predict-batch"))]
pub(crate) fn parse_outputs(outputs: Vec<PredictInput>, rows: usize) -> Result<Predictions, Error> {
    if outputs.len() != rows {
        return Err(Error::Runtime(format!(
            "predictor returned {} outputs for {rows} rows",
            outputs.len()
        )));
    }
    let mut values = Vec::with_capacity(rows);
    let mut proba = Vec::new();
    for (i, out) in outputs.into_iter().enumerate() {
        let PredictInput::Json(serde_json::Value::Object(mut obj)) = out else {
            return Err(Error::Runtime(format!(
                "predictor output {i} is not a JSON object"
            )));
        };
        values.push(
            obj.remove("prediction").ok_or_else(|| {
                Error::Runtime(format!("predictor output {i} has no `prediction`"))
            })?,
        );
        if let Some(p) = obj.remove("probability") {
            let p = p
                .as_f64()
                .filter(|p| (0.0..=1.0).contains(p))
                .ok_or_else(|| {
                    Error::Runtime(format!(
                        "predictor output {i}: `probability` must be in [0, 1]"
                    ))
                })?;
            proba.push(p);
        }
    }
    if !proba.is_empty() && proba.len() != rows {
        return Err(Error::Runtime(
            "`probability` is present in only some predictor outputs".into(),
        ));
    }
    Ok(Predictions {
        values,
        proba: (!proba.is_empty()).then_some(proba),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::predictor::conformance;
    use mallops_core::{ArtifactId, ArtifactKind, Manifest};

    struct Echo(&'static [&'static str], bool);

    impl Predictor for Echo {
        fn flavors(&self) -> &[&str] {
            self.0
        }
        fn executes_code(&self) -> bool {
            self.1
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            Box::pin(async { Ok(Box::new(EchoLoaded) as Box<dyn LoadedPredictor>) })
        }
    }

    struct EchoLoaded;

    impl LoadedPredictor for EchoLoaded {
        fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            Box::pin(async move {
                match input {
                    PredictInput::Json(serde_json::Value::Null) => {
                        Err(Error::Runtime("malformed".into()))
                    }
                    other => Ok(other),
                }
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

    fn reg(p: Echo) -> Result<PredictorRegistry, Error> {
        let mut r = PredictorRegistry::new();
        r.register(Arc::new(p))?;
        Ok(r)
    }

    #[test]
    fn predictor_registry_resolves_by_flavor() {
        let r = reg(Echo(&["a", "b"], false)).unwrap();
        assert!(r.get("a", false).is_ok());
        assert!(r.get("b", false).is_ok());
    }

    #[test]
    fn predictor_registry_unknown_flavor_is_config_error() {
        let r = reg(Echo(&["a"], false)).unwrap();
        let Err(Error::Config(m)) = r.get("zzz", true) else {
            panic!("expected Config")
        };
        assert_eq!(m, "no predictor for flavor `zzz`");
    }

    #[test]
    fn predictor_registry_blocks_code_execution_without_trust() {
        let r = reg(Echo(&["pk"], true)).unwrap();
        let Err(Error::Config(m)) = r.get("pk", false) else {
            panic!("expected Config")
        };
        assert!(m.contains("--trust-unsafe-flavors"), "{m}");
        assert!(r.get("pk", true).is_ok());
    }

    #[test]
    fn predictor_registry_rejects_duplicates_atomically() {
        let mut r = reg(Echo(&["a"], false)).unwrap();
        // "b" is new but "a" collides: nothing may be registered.
        let e = r.register(Arc::new(Echo(&["b", "a"], false)));
        assert!(matches!(e, Err(Error::Validation(_))));
        assert!(r.get("b", false).is_err());
        let e = r.register(Arc::new(Echo(&["c", "c"], false)));
        assert!(matches!(e, Err(Error::Validation(_))));
        assert!(r.get("c", false).is_err());
    }

    #[test]
    fn predictor_registry_rejects_empty_flavors() {
        assert!(matches!(reg(Echo(&[], false)), Err(Error::Validation(_))));
    }

    #[test]
    fn predictor_registry_register_std_predictors_twice_fails() {
        let mut r = PredictorRegistry::new();
        register_std_predictors(&mut r).unwrap();
        let second = register_std_predictors(&mut r);
        if cfg!(any(
            feature = "predict-smartcore",
            feature = "predict-external",
            feature = "predict-onnx"
        )) {
            assert!(matches!(second, Err(Error::Validation(_))), "{second:?}");
        } else {
            assert!(second.is_ok());
        }
    }

    #[tokio::test]
    async fn predictor_registry_conformance_suite_accepts_echo() {
        let artifact = Artifact::new(
            ArtifactId::from_bytes([0; 32]),
            Manifest::new(ArtifactKind::Model, "x").with_flavor("a"),
        );
        let j = |n: i64| PredictInput::Json(serde_json::json!(n));
        let cases = [(j(1), j(1)), (j(2), j(2))];
        let r = conformance::check(
            &Echo(&["a"], false),
            &artifact,
            Path::new("."),
            &cases,
            PredictInput::Json(serde_json::Value::Null),
        )
        .await;
        assert_eq!(r, Ok(()));
        // A flavor the predictor does not declare is reported.
        let r = conformance::check(
            &Echo(&["other"], false),
            &artifact,
            Path::new("."),
            &cases,
            PredictInput::Json(serde_json::Value::Null),
        )
        .await;
        assert!(r.is_err());
    }
}
