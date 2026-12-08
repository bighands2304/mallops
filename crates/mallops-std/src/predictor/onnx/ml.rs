//! `ai.onnx.ml` tree-ensemble ops registered over tract's own (#78): a `TreeEnsembleRegressor`
//! (missing in tract-onnx 0.23) and a `TreeEnsembleClassifier` that also handles binary models.
//! Every ensemble is validated before tract evaluates it (tract indexes the trees unchecked).

/// Registers the local tree-ensemble ops into `onnx`, replacing tract's.
pub(super) fn register(onnx: &mut tract_onnx::Onnx) {
    // ponytail: skeleton from the prep task (78.0); 78.2a adds the ops.
    let _ = &mut onnx.op_register;
}
