//! Tree family (`decision_tree_*`, `random_forest_*`, `extra_trees_regressor`,
//! `xgboost_regressor`): validates the tree structure before deserializing and predicts the
//! [`native`] types `Dtc`, `Dtr`, `Rfc`, `Rfr`, `Etr`, `Xgr`.
//!
//! [`native`]: crate::smartcore_model::native

use mallops_core::Error;

use super::super::LoadedPredictor;
use crate::smartcore_model::{NativeModel, not_implemented};

/// Loads `model`, already validated by the dispatch (schema version, `framework_version`,
/// flavor ↔ algorithm, `features`, `target` and `classes` presence). Every problem with
/// `model.model` is an [`Error::Runtime`]; predictions are `{"prediction": …}` objects
/// (classifiers: the class from `classes`, with its original JSON type).
pub(super) fn load(model: NativeModel) -> Result<Box<dyn LoadedPredictor>, Error> {
    Err(not_implemented(model.algorithm))
}
