//! Predictor for the `sklearn-pickle` flavor, via an external Python worker.
//!
//! The worker is a child process speaking NDJSON protocol v1 on stdin/stdout (documented in the
//! reference worker `worker.py`, embedded in this crate). It gets no socket and a cleared
//! environment; one request runs at a time.

use std::path::Path;
use std::time::Duration;

use mallops_core::{Artifact, BoxFuture, Error};
use serde_json::{Value, json};

use super::{LoadedPredictor, PredictInput, Predictor, expect_model, feature_names, model_file};
use crate::rows_worker::{RowsWorker, WorkerSpec};

/// The reference worker, run with `python3 -c`.
const WORKER: &str = include_str!("worker.py");
/// Default per-request (and handshake) timeout.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// Largest `MALLOPS_FEATURES` value: Linux caps one environment string at 128 KiB (`E2BIG`).
const MAX_FEATURES_ENV: usize = 100 << 10;

/// Serves `sklearn-pickle` models through a Python worker process (executes code: needs
/// explicit trust).
///
/// `load` starts the worker in the payload directory with only `PATH` (+ `SYSTEMROOT` on
/// Windows), `MALLOPS_MODEL_FILE` and `MALLOPS_FEATURES` in its environment, and waits for its
/// `ready` line. A request that times out, gets an invalid reply, finds the worker dead, or is
/// dropped mid-flight kills the worker; the next request starts a new one (the failed request is
/// not retried). Dropping the loaded predictor kills the worker too: only the direct child is
/// killed (no process group, on Windows as on Unix), so a worker must not leave subprocesses.
#[derive(Debug, Clone)]
pub struct ExternalPythonPredictor {
    command: Vec<String>,
    timeout: Duration,
}

impl ExternalPythonPredictor {
    /// Runs the reference worker with `python3` (`python` on Windows) from `PATH`, 30 s timeout.
    #[must_use]
    pub fn new() -> Self {
        let python = if cfg!(windows) { "python" } else { "python3" };
        Self {
            command: vec![python.into(), "-c".into(), WORKER.into()],
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Replaces the worker argv (program first, run directly, no shell).
    #[must_use]
    pub fn with_command(mut self, command: Vec<String>) -> Self {
        self.command = command;
        self
    }

    /// Sets the timeout of the `ready` handshake and of each request.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl Default for ExternalPythonPredictor {
    fn default() -> Self {
        Self::new()
    }
}

impl Predictor for ExternalPythonPredictor {
    fn flavors(&self) -> &[&str] {
        &["sklearn-pickle"]
    }

    fn executes_code(&self) -> bool {
        true
    }

    fn load<'a>(
        &'a self,
        artifact: &'a Artifact,
        payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
        Box::pin(async move {
            let manifest = artifact.manifest();
            expect_model(manifest, self.flavors())?;
            // No `canonicalize`: its `\\?\` prefix on Windows confuses Python.
            let dir = std::path::absolute(payload_dir)
                .map_err(|e| Error::Runtime(format!("{}: {e}", payload_dir.display())))?;
            let model = model_file(&dir, "model.pkl")?;
            let features = feature_names(manifest.io_schema.as_ref())?.unwrap_or_default();
            let spec = WorkerSpec {
                argv: self.command.clone(),
                env: worker_env(&model, &features, &|name| std::env::var(name).ok())?,
                cwd: dir,
                timeout: self.timeout,
                secrets: Vec::new(),
            };
            Ok(Box::new(RowsWorker::start(spec).await?) as Box<dyn LoadedPredictor>)
        })
    }
}

/// The worker's whole environment: `PATH` (+ `SYSTEMROOT` on Windows) from `lookup`,
/// `MALLOPS_MODEL_FILE` and, when there are features, `MALLOPS_FEATURES` (JSON array).
fn worker_env(
    model: &Path,
    features: &[String],
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<(String, String)>, Error> {
    let fixed: &[&str] = if cfg!(windows) {
        &["PATH", "SYSTEMROOT"]
    } else {
        &["PATH"]
    };
    let mut env: Vec<(String, String)> = fixed
        .iter()
        .filter_map(|name| lookup(name).map(|v| ((*name).to_owned(), v)))
        .collect();
    let model = model
        .to_str()
        .ok_or_else(|| Error::Runtime(format!("non UTF-8 model path {}", model.display())))?;
    env.push(("MALLOPS_MODEL_FILE".into(), model.to_owned()));
    if !features.is_empty() {
        let features = json!(features).to_string();
        if features.len() > MAX_FEATURES_ENV {
            return Err(Error::Runtime(format!(
                "io_schema.input is too large for MALLOPS_FEATURES ({} bytes, limit {MAX_FEATURES_ENV})",
                features.len()
            )));
        }
        env.push(("MALLOPS_FEATURES".into(), features));
    }
    Ok(env)
}

/// The JSON body of `input`; the worker takes nothing else.
fn json_input(input: PredictInput) -> Result<Value, Error> {
    let PredictInput::Json(v) = input else {
        return Err(Error::Runtime(
            "sklearn-pickle takes JSON input, got bytes".into(),
        ));
    };
    Ok(v)
}

impl LoadedPredictor for RowsWorker {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        Box::pin(async move {
            let out = self.call(false, json_input(input)?, None).await?;
            Ok(PredictInput::Json(out))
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
            let inputs = inputs
                .into_iter()
                .map(json_input)
                .collect::<Result<Vec<_>, _>>()?;
            let Value::Array(outs) = self.call(true, Value::Array(inputs), None).await? else {
                return Err(Error::Runtime(
                    "invalid worker reply to `predict_batch`".into(),
                ));
            };
            Ok(outs.into_iter().map(PredictInput::Json).collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_predictor_model_file_prefers_model_pkl_then_single_file() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        // Empty: nothing to load.
        assert!(matches!(model_file(d, "model.pkl"), Err(Error::Runtime(_))));
        std::fs::create_dir(d.join("sub")).unwrap(); // directories never count
        std::fs::write(d.join("m.joblib"), "x").unwrap();
        assert_eq!(model_file(d, "model.pkl").unwrap(), d.join("m.joblib"));
        std::fs::write(d.join("other"), "x").unwrap();
        let Err(Error::Runtime(m)) = model_file(d, "model.pkl") else {
            panic!("two files must be ambiguous")
        };
        assert!(m.contains("found 2 files"), "{m}");
        std::fs::write(d.join("model.pkl"), "x").unwrap();
        assert_eq!(model_file(d, "model.pkl").unwrap(), d.join("model.pkl"));
    }

    #[test]
    fn external_predictor_feature_names_from_io_schema() {
        assert_eq!(feature_names(None).unwrap(), None);
        assert_eq!(feature_names(Some(&json!({"output": []}))).unwrap(), None);
        let objects =
            json!({"input": [{"name": "a", "type": "f64"}, {"name": "b", "type": "i64"}]});
        let strings = json!({"input": ["a", "b"]});
        for schema in [objects, strings] {
            assert_eq!(feature_names(Some(&schema)).unwrap().unwrap(), ["a", "b"]);
        }
        for bad in [
            json!({"input": "a"}),
            json!({"input": [{"type": "f64"}]}),
            json!({"input": ["a", 1]}),
        ] {
            assert!(matches!(feature_names(Some(&bad)), Err(Error::Runtime(_))));
        }
    }

    #[test]
    fn external_predictor_oversized_feature_list_is_a_clear_error() {
        let lookup = |_: &str| None;
        let many: Vec<String> = (0..20_000).map(|i| format!("feature_{i}")).collect();
        let e = worker_env(Path::new("/m.pkl"), &many, &lookup).unwrap_err();
        assert!(e.to_string().contains("MALLOPS_FEATURES"), "{e}");
        assert!(worker_env(Path::new("/m.pkl"), &many[..1000], &lookup).is_ok());
    }

    #[test]
    fn external_predictor_worker_env_is_allowlisted() {
        let lookup = |name: &str| (name != "SYSTEMROOT").then(|| format!("<{name}>"));
        let model = Path::new("/payload/model.pkl");
        let env = worker_env(model, &[], &lookup).unwrap();
        assert_eq!(
            env,
            [
                ("PATH".to_owned(), "<PATH>".to_owned()),
                (
                    "MALLOPS_MODEL_FILE".to_owned(),
                    "/payload/model.pkl".to_owned()
                ),
            ]
        );
        let env = worker_env(model, &["a".into(), "b \"q\"".into()], &|_| None).unwrap();
        assert_eq!(
            env,
            [
                (
                    "MALLOPS_MODEL_FILE".to_owned(),
                    "/payload/model.pkl".to_owned()
                ),
                (
                    "MALLOPS_FEATURES".to_owned(),
                    r#"["a","b \"q\""]"#.to_owned()
                ),
            ]
        );
    }

    #[test]
    fn external_predictor_default_command_runs_reference_worker() {
        let p = ExternalPythonPredictor::new();
        let python = if cfg!(windows) { "python" } else { "python3" };
        assert_eq!(p.command, [python, "-c", WORKER]);
        assert_eq!(p.timeout, DEFAULT_TIMEOUT);
        assert!(WORKER.contains(r#"{"v": 1, "type": "ready"}"#));
    }
}
