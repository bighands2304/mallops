//! Clustering family of `std/train.smartcore` (smartcore `serde`, #54): `kmeans`, model
//! [`native`] type `Km`. No target (`with.target` is rejected by the config); the prediction is
//! the cluster id.
//!
//! [`native`]: crate::smartcore_model::native

use mallops_core::Error;
use serde::Serialize;
use serde_json::Value;

use super::{FittedModel, Target};
use crate::smartcore_model::{Algorithm, native::Matrix, not_implemented};

/// Typed `with.hyperparameters` of a clustering algorithm (`deny_unknown_fields`), serialized as
/// the `hyperparameters` metadata of the model.
///
/// Uninhabited until the family lands: [`parse_hyperparameters`] never returns one.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) enum Hyperparameters {}

/// Parses and validates `with.hyperparameters` of `algorithm` (`None` = defaults). Every error is
/// an [`Error::Config`].
pub(crate) fn parse_hyperparameters(
    algorithm: Algorithm,
    _hyperparameters: Option<Value>,
) -> Result<Hyperparameters, Error> {
    Err(not_implemented(algorithm))
}

/// Fits `algorithm` on `x` (`y` is always [`Target::None`]); `seed` seeds the initialization (the
/// block `seed`, `0` when unset).
pub(crate) fn fit(
    _algorithm: Algorithm,
    hyperparameters: &Hyperparameters,
    _x: &Matrix,
    _y: &Target,
    _seed: u64,
) -> Result<Box<dyn FittedModel>, Error> {
    match *hyperparameters {}
}
