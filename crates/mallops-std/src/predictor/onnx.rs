//! Predictor for the `onnx` flavor: runs an ONNX graph in process with tract (pure Rust, no code
//! from the artifact is executed). Tree-ensemble ops come from the private `ml` module (#78).

mod ml;

use std::path::Path;

use mallops_core::{Artifact, BoxFuture, Error};

use super::{LoadedPredictor, Predictor};

/// Loads `onnx` model artifacts with tract.
#[derive(Debug, Clone, Copy, Default)]
pub struct OnnxPredictor;

impl OnnxPredictor {
    /// Creates the predictor.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Predictor for OnnxPredictor {
    fn flavors(&self) -> &[&str] {
        &["onnx"]
    }

    fn executes_code(&self) -> bool {
        false
    }

    fn load<'a>(
        &'a self,
        _artifact: &'a Artifact,
        _payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
        // ponytail: skeleton from the prep task (78.0); 78.2b implements loading.
        Box::pin(async {
            let mut onnx = tract_onnx::onnx();
            ml::register(&mut onnx);
            // Shared helpers 78.2b will use (keeps the skeleton free of dead-code warnings).
            let _ = (
                super::feature_row,
                super::class_key,
                super::number,
                super::model_file,
                super::feature_names,
            );
            Err(Error::Runtime("onnx predictor: not implemented yet".into()))
        })
    }
}
