//! `with.search` of `std/train.smartcore` (#54): grid search over `hyperparameters` with k-fold
//! cross-validation seeded by the block `seed`, then a refit on the full training set.

use std::collections::BTreeMap;

use mallops_core::Error;
use serde::Deserialize;
use serde_json::Value;

use super::{AlgorithmConfig, Target};
use crate::ingest::parse_config;
use crate::metrics::{CLASSIFICATION_METRICS, REGRESSION_METRICS};
use crate::smartcore_model::{Algorithm, Task, native::Matrix};

const DEFAULT_FOLDS: usize = 5;

fn default_folds() -> usize {
    DEFAULT_FOLDS
}

/// Validated `with.search`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SearchConfig {
    /// Hyperparameter name → candidate values; each combination overrides `with.hyperparameters`.
    pub(crate) grid: BTreeMap<String, Vec<Value>>,
    /// Number of cross-validation folds (`>= 2`, default 5).
    #[serde(default = "default_folds")]
    pub(crate) folds: usize,
    /// Metric maximized (`rmse` / `mae`: minimized) across folds: a classification metric
    /// without `roc_auc`, or a regression metric.
    pub(crate) metric: String,
}

impl SearchConfig {
    /// Deserializes and validates `with.search` for `algorithm`; every error is an
    /// [`Error::Config`]. Clustering is not supported.
    pub(crate) fn parse(value: &Value, algorithm: Algorithm) -> Result<Self, Error> {
        let search: Self = parse_config(value)?;
        let metrics: Vec<&str> = match algorithm.task() {
            // Scoring uses `predict` only: a fold can miss a class, so no `roc_auc`.
            Task::Classification => CLASSIFICATION_METRICS
                .iter()
                .copied()
                .filter(|m| *m != "roc_auc")
                .collect(),
            Task::Regression => REGRESSION_METRICS.to_vec(),
            Task::Clustering => {
                return Err(Error::Config(format!(
                    "`search` is not supported for `{algorithm}`"
                )));
            }
        };
        if search.grid.is_empty() {
            return Err(Error::Config("search.grid must not be empty".into()));
        }
        if let Some((name, _)) = search.grid.iter().find(|(_, values)| values.is_empty()) {
            return Err(Error::Config(format!(
                "search.grid.{name} must list at least one value"
            )));
        }
        if search.folds < 2 {
            return Err(Error::Config(format!(
                "search.folds must be >= 2, got {}",
                search.folds
            )));
        }
        if !metrics.contains(&search.metric.as_str()) {
            return Err(Error::Config(format!(
                "search.metric for `{algorithm}` must be one of {metrics:?}, got `{}`",
                search.metric
            )));
        }
        Ok(search)
    }
}

/// Runs the grid search for `algorithm` on `x` / `y`.
///
/// Each combination of `search.grid` (keys sorted, values in order) is merged over
/// `hyperparameters`, parsed with `super::parse_algorithm` and scored by k-fold CV
/// (`super::fit_native` + [`FittedModel::predict`](super::FittedModel::predict)); ties keep the
/// first combination.
///
/// Returns the best config (the caller refits it on the full set) and the `search` metadata
/// object `{metric, folds, best, scores: [{params, mean, std}]}`.
pub(crate) fn run(
    _search: &SearchConfig,
    _algorithm: Algorithm,
    _hyperparameters: Option<&Value>,
    _x: &Matrix,
    _y: &Target,
    _seed: u64,
) -> Result<(AlgorithmConfig, Value), Error> {
    Err(Error::Config("`with.search` is not implemented yet".into()))
}
