//! Clustering family of `std/train.smartcore` (smartcore `serde`, #54): `kmeans`, model
//! [`native`] type `Km`. No target (`with.target` is rejected by the config); the prediction is
//! the cluster id.
//!
//! [`native`]: crate::smartcore_model::native

use std::panic::{AssertUnwindSafe, catch_unwind};

use ::smartcore::cluster::kmeans::KMeansParameters;
use ::smartcore::linalg::basic::arrays::Array;
use mallops_core::Error;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{FittedModel, Target};
use crate::ingest::parse_config;
use crate::smartcore_model::{
    Algorithm,
    native::{Km, Matrix},
};

/// Default `max_iter` of k-means.
const DEFAULT_MAX_ITER: usize = 100;

fn default_max_iter() -> usize {
    DEFAULT_MAX_ITER
}

/// Typed `with.hyperparameters` of `kmeans` (`deny_unknown_fields`), serialized as the
/// `hyperparameters` metadata of the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Hyperparameters {
    /// Number of clusters; required, `>= 2` (smartcore rejects a single cluster).
    pub(crate) k: usize,
    /// Maximum number of iterations of one run; default `100`, `>= 1`.
    #[serde(default = "default_max_iter")]
    pub(crate) max_iter: usize,
}

/// Parses and validates `with.hyperparameters` of `algorithm` (`None` = defaults, which fail
/// because `k` is required). Every error is an [`Error::Config`].
pub(crate) fn parse_hyperparameters(
    _algorithm: Algorithm,
    hyperparameters: Option<Value>,
) -> Result<Hyperparameters, Error> {
    let value = hyperparameters.ok_or_else(|| {
        Error::Config("`kmeans` requires `hyperparameters.k` (number of clusters)".into())
    })?;
    let hp: Hyperparameters = parse_config(&value)?;
    if hp.k < 2 {
        return Err(Error::Config(format!(
            "hyperparameters.k must be >= 2, got {}",
            hp.k
        )));
    }
    if hp.max_iter == 0 {
        return Err(Error::Config(
            "hyperparameters.max_iter must be >= 1".into(),
        ));
    }
    Ok(hp)
}

struct FittedKmeans(Km);

impl FittedModel for FittedKmeans {
    fn predict(&self, x: &Matrix) -> Result<Vec<f64>, Error> {
        let ids: Vec<u32> = self
            .0
            .predict(x)
            .map_err(|e| Error::Runtime(format!("k-means predict failed: {e}")))?;
        Ok(ids.into_iter().map(f64::from).collect())
    }

    fn to_json(&self) -> Result<Value, Error> {
        serde_json::to_value(&self.0)
            .map_err(|e| Error::Runtime(format!("failed to serialize k-means model: {e}")))
    }
}

/// Fits `algorithm` on `x` (`y` is always [`Target::None`]); `seed` seeds the initialization (the
/// block `seed`, `0` when unset).
pub(crate) fn fit(
    algorithm: Algorithm,
    hyperparameters: &Hyperparameters,
    x: &Matrix,
    y: &Target,
    seed: u64,
) -> Result<Box<dyn FittedModel>, Error> {
    if *y != Target::None {
        return Err(Error::Runtime(format!(
            "internal error: `{algorithm}` takes no target"
        )));
    }
    let (rows, _) = x.shape();
    if hyperparameters.k > rows {
        return Err(Error::Runtime(format!(
            "k-means needs at least k = {} rows, the dataset has {rows}",
            hyperparameters.k
        )));
    }
    let params = KMeansParameters {
        k: hyperparameters.k,
        max_iter: hyperparameters.max_iter,
        seed: Some(seed),
    };
    // smartcore can index out of bounds while seeding on degenerate data: report, don't abort.
    let model = catch_unwind(AssertUnwindSafe(|| Km::fit(x, params)))
        .map_err(|_| Error::Runtime("k-means fit panicked".into()))?
        .map_err(|e| Error::Runtime(format!("k-means fit failed: {e}")))?;
    Ok(Box::new(FittedKmeans(model)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float64Array, RecordBatch};
    use mallops_core::{DraftPayload, MemoryStore};
    use serde_json::json;

    use super::super::MODEL;
    use super::super::tests::{read_model_json, run_block, store_features};
    use super::*;

    /// Two well separated blobs: 6 points near (0, 0), 6 near (10, 10).
    fn blobs() -> RecordBatch {
        let x1 = vec![
            0.0, 0.2, 0.1, 0.3, 0.1, 0.2, 10.0, 10.2, 10.1, 10.3, 10.1, 10.2,
        ];
        let x2 = vec![
            0.1, 0.0, 0.3, 0.2, 0.2, 0.1, 10.1, 10.0, 10.3, 10.2, 10.2, 10.1,
        ];
        RecordBatch::try_from_iter([
            ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
            ("x2", Arc::new(Float64Array::from(x2)) as _),
        ])
        .unwrap()
    }

    #[test]
    fn kmeans_hyperparameters_are_validated() {
        let ok = |v: Value| parse_hyperparameters(Algorithm::Kmeans, Some(v));
        assert_eq!(
            ok(json!({ "k": 3 })).unwrap(),
            Hyperparameters {
                k: 3,
                max_iter: 100
            }
        );
        assert_eq!(ok(json!({ "k": 2, "max_iter": 5 })).unwrap().max_iter, 5);
        for bad in [
            json!({}),
            json!({ "k": 1 }),
            json!({ "k": 0 }),
            json!({ "k": -2 }),
            json!({ "k": 2, "max_iter": 0 }),
            json!({ "k": 2, "extra": 1 }),
        ] {
            let r = ok(bad.clone());
            assert!(matches!(r, Err(Error::Config(_))), "{bad}: {r:?}");
        }
        assert!(matches!(
            parse_hyperparameters(Algorithm::Kmeans, None),
            Err(Error::Config(_))
        ));
    }

    #[tokio::test]
    async fn train_smartcore_kmeans_separates_blobs_and_is_deterministic() {
        let cfg = json!({ "algorithm": "kmeans", "seed": 7, "hyperparameters": { "k": 2 } });
        let mut payloads = Vec::new();
        for _ in 0..2 {
            let store = Arc::new(MemoryStore::new());
            let inputs = store_features(&store, &blobs(), None).await;
            let (_w, drafts) = run_block(&store, &inputs, cfg.clone()).await.unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let DraftPayload::File(path) = &draft.payload else {
                panic!("expected DraftPayload::File");
            };
            payloads.push(std::fs::read(path).unwrap());
            let m = &draft.manifest;
            assert_eq!(m.flavor.as_deref(), Some("smartcore-kmeans"));
            assert_eq!(
                m.metadata["hyperparameters"],
                json!({ "k": 2, "max_iter": 100 })
            );
            assert_eq!(m.metadata["seed"], json!(7));
            assert!(!m.metadata.contains_key("target"));

            let model = read_model_json(draft);
            assert_eq!(model["v"], json!(2));
            assert!(model.get("target").is_none() && model.get("classes").is_none());
            let km: Km = serde_json::from_value(model["model"].clone()).unwrap();
            let ids = FittedKmeans(km)
                .predict(
                    &Matrix::from_2d_vec(&vec![
                        vec![0.1, 0.1],
                        vec![10.1, 10.1],
                        vec![0.3, 0.0],
                        vec![9.9, 10.4],
                    ])
                    .unwrap(),
                )
                .unwrap();
            assert_ne!(ids[0], ids[1]);
            assert_eq!(ids[0], ids[2]);
            assert_eq!(ids[1], ids[3]);
        }
        assert_eq!(
            payloads[0], payloads[1],
            "same seed must give the same model.json"
        );
    }

    #[tokio::test]
    async fn train_smartcore_kmeans_rejects_bad_inputs() {
        let store = Arc::new(MemoryStore::new());
        let inputs = store_features(&store, &blobs(), None).await;
        let cfg = |v: Value| json!({ "algorithm": "kmeans", "hyperparameters": v });
        // k larger than the number of rows: Runtime.
        let r = run_block(&store, &inputs, cfg(json!({ "k": 50 })))
            .await
            .map(drop);
        assert!(matches!(r, Err(Error::Runtime(_))), "{r:?}");
        // A target is rejected by the config.
        let r = run_block(
            &store,
            &inputs,
            json!({ "algorithm": "kmeans", "target": "x1", "hyperparameters": { "k": 2 } }),
        )
        .await
        .map(drop);
        assert!(matches!(r, Err(Error::Config(_))), "{r:?}");
    }
}
