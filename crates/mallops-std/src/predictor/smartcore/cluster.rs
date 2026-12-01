//! Clustering family (`kmeans`): predicts the cluster id with the [`native`] type `Km`.
//!
//! [`native`]: crate::smartcore_model::native

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use mallops_core::{BoxFuture, Error};
use serde_json::{Value, json};

use super::super::{LoadedPredictor, PredictInput};
use super::{bad, feature_row};
use crate::smartcore_model::{
    NativeModel,
    native::{Km, Matrix},
};

/// Checks the structure smartcore indexes without bounds checks: `k >= 2` centroids, each with
/// one finite coordinate per feature, and `size` of length `k`.
fn validate(model: &Value, features: usize) -> Result<(), Error> {
    let field = |name: &str| {
        model
            .get(name)
            .ok_or_else(|| bad(format!("k-means model is missing `{name}`")))
    };
    let k = field("k")?
        .as_u64()
        .filter(|k| *k >= 2)
        .ok_or_else(|| bad("k-means `k` must be an integer >= 2"))?;
    let array = |name: &str| {
        field(name)?
            .as_array()
            .filter(|a| a.len() as u64 == k)
            .ok_or_else(|| bad(format!("k-means `{name}` must be an array of length k")))
    };
    array("size")?;
    for centroid in array("centroids")? {
        let ok = centroid.as_array().is_some_and(|c| {
            c.len() == features && c.iter().all(|v| v.as_f64().is_some_and(f64::is_finite))
        });
        if !ok {
            return Err(bad(format!(
                "k-means centroids must hold {features} finite numbers each"
            )));
        }
    }
    Ok(())
}

struct LoadedKmeans {
    features: Vec<String>,
    model: Arc<Km>,
}

/// Cluster ids of `rows`; a smartcore panic becomes an [`Error::Runtime`].
fn assign(model: &Km, rows: &[Vec<f64>]) -> Result<Vec<Value>, Error> {
    let x = Matrix::from_2d_vec(&rows.to_vec())
        .map_err(|e| bad(format!("invalid feature matrix: {e}")))?;
    let ids: Vec<u32> = catch_unwind(AssertUnwindSafe(|| model.predict(&x)))
        .map_err(|_| bad("k-means predict panicked"))?
        .map_err(|e| bad(format!("k-means predict failed: {e}")))?;
    Ok(ids
        .into_iter()
        .map(|id| json!({ "prediction": i64::from(id) }))
        .collect())
}

impl LoadedPredictor for LoadedKmeans {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        Box::pin(async move {
            let row = feature_row(&self.features, input)?;
            let out = assign(&self.model, &[row])?.pop();
            out.map(PredictInput::Json)
                .ok_or_else(|| bad("k-means returned no prediction"))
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
            let rows = inputs
                .into_iter()
                .map(|i| feature_row(&self.features, i))
                .collect::<Result<Vec<_>, Error>>()?;
            let model = Arc::clone(&self.model);
            let out = tokio::task::spawn_blocking(move || assign(&model, &rows))
                .await
                .map_err(|e| bad(format!("k-means predict task failed: {e}")))??;
            Ok(out.into_iter().map(PredictInput::Json).collect())
        })
    }
}

/// Loads `model`, already validated by the dispatch (schema version, `framework_version`,
/// flavor ↔ algorithm, `features`, `target` and `classes` presence). Every problem with
/// `model.model` is an [`Error::Runtime`]; predictions are `{"prediction": <cluster id>}`.
pub(super) fn load(model: NativeModel) -> Result<Box<dyn LoadedPredictor>, Error> {
    validate(&model.model, model.features.len())?;
    let km: Km = serde_json::from_value(model.model)
        .map_err(|e| bad(format!("invalid k-means model: {e}")))?;
    Ok(Box::new(LoadedKmeans {
        features: model.features,
        model: Arc::new(km),
    }))
}

#[cfg(test)]
mod tests {
    use mallops_core::{Artifact, ArtifactId, ArtifactKind, Manifest};

    use super::super::{MODEL_FILE, Predictor, SmartcorePredictor};
    use super::*;
    use crate::smartcore_model::FLAVOR_KMEANS;

    fn wrapper(model: Value) -> Value {
        json!({
            "v": 2, "algorithm": "kmeans", "features": ["a", "b"],
            "framework_version": "0.7", "model": model,
        })
    }

    fn valid_model() -> Value {
        json!({
            "k": 2, "_y": [0, 1], "size": [1, 1], "_distortion": 0.0,
            "centroids": [[0.0, 0.0], [10.0, 10.0]],
            "_phantom_tx": null, "_phantom_ty": null, "_phantom_x": null, "_phantom_y": null,
        })
    }

    async fn load_json(value: &Value) -> Result<Box<dyn LoadedPredictor>, Error> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(MODEL_FILE),
            serde_json::to_vec(value).unwrap(),
        )
        .unwrap();
        let manifest = Manifest::new(ArtifactKind::Model, "json").with_flavor(FLAVOR_KMEANS);
        let art = Artifact::new(ArtifactId::from_bytes([0; 32]), manifest);
        SmartcorePredictor::new().load(&art, dir.path()).await
    }

    #[tokio::test]
    async fn smartcore_predictor_kmeans_hand_calculated() {
        let loaded = load_json(&wrapper(valid_model())).await.unwrap();
        let near = |a: f64, b: f64| PredictInput::Json(json!({ "a": a, "b": b }));
        let id = |n: i64| PredictInput::Json(json!({ "prediction": n }));
        assert_eq!(loaded.predict(near(1.0, 2.0)).await.unwrap(), id(0));
        assert_eq!(loaded.predict(near(9.0, 8.0)).await.unwrap(), id(1));
        assert_eq!(
            loaded
                .predict_batch(vec![near(9.0, 9.0), near(0.5, 0.5)])
                .await
                .unwrap(),
            vec![id(1), id(0)]
        );
    }

    #[tokio::test]
    async fn smartcore_predictor_kmeans_rejects_malformed_payload() {
        type Mutate = fn(&mut Value);
        let cases: [Mutate; 9] = [
            |m| m["k"] = json!(1),
            |m| m["k"] = json!(3), // k disagrees with the centroids
            |m| m["k"] = json!(-1),
            |m| _ = m.as_object_mut().unwrap().remove("centroids"),
            |m| m["centroids"] = json!([[0.0], [1.0]]), // wrong dimension
            |m| m["centroids"] = json!([[0.0, 0.0]]),   // fewer centroids than k
            |m| m["centroids"] = json!([[0.0, 0.0], [1.0, "x"]]),
            |m| m["size"] = json!([1]),
            |m| m["_y"] = json!("not-an-array"),
        ];
        for mutate in cases {
            let mut model = valid_model();
            mutate(&mut model);
            let r = load_json(&wrapper(model.clone())).await.map(drop);
            assert!(matches!(r, Err(Error::Runtime(_))), "{model}: {r:?}");
        }
        let r = load_json(&wrapper(json!({}))).await.map(drop);
        assert!(matches!(r, Err(Error::Runtime(_))), "{r:?}");
    }

    #[cfg(feature = "train-smartcore")]
    mod conformance_tests {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Float64Array, RecordBatch};
        use mallops_core::{Artifact, ArtifactId, DraftPayload, MemoryStore};
        use serde_json::json;

        use crate::predictor::{PredictInput, Predictor, SmartcorePredictor, conformance};
        use crate::smartcore_model::native::{Km, Matrix};
        use crate::train::smartcore::MODEL;
        use crate::train::smartcore::tests::{read_model_json, run_block, store_features};

        #[tokio::test]
        async fn smartcore_predictor_conformance_kmeans() {
            let store = Arc::new(MemoryStore::new());
            let x1 = vec![
                0.0, 0.2, 0.1, 0.3, 10.0, 10.2, 10.1, 10.3, 20.0, 20.2, 20.1, 20.3,
            ];
            let x2 = vec![
                0.1, 0.0, 0.3, 0.2, 10.1, 10.0, 10.3, 10.2, 0.1, 0.0, 0.3, 0.2,
            ];
            let batch = RecordBatch::try_from_iter([
                ("x1", Arc::new(Float64Array::from(x1)) as ArrayRef),
                ("x2", Arc::new(Float64Array::from(x2)) as _),
            ])
            .unwrap();
            let inputs = store_features(&store, &batch, None).await;
            let (_workdir, drafts) = run_block(
                &store,
                &inputs,
                json!({ "algorithm": "kmeans", "seed": 3, "hyperparameters": { "k": 3 } }),
            )
            .await
            .unwrap();
            let draft = drafts.get(MODEL).unwrap();
            let DraftPayload::File(model_path) = &draft.payload else {
                panic!("expected DraftPayload::File");
            };
            let payload_dir = model_path.parent().unwrap();
            let artifact = Artifact::new(ArtifactId::from_bytes([3; 32]), draft.manifest.clone());

            // Expected cluster ids come from the fitted smartcore model itself.
            let km: Km = serde_json::from_value(read_model_json(draft)["model"].clone()).unwrap();
            let points = [(0.1, 0.1), (10.2, 10.1), (20.1, 0.2)];
            let rows: Vec<Vec<f64>> = points.iter().map(|&(a, b)| vec![a, b]).collect();
            let ids: Vec<u32> = km.predict(&Matrix::from_2d_vec(&rows).unwrap()).unwrap();
            assert!(
                ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2],
                "separated blobs must get distinct clusters: {ids:?}"
            );

            let cases: Vec<_> = points
                .iter()
                .zip(&ids)
                .map(|(&(a, b), &id)| {
                    (
                        PredictInput::Json(json!({ "x1": a, "x2": b })),
                        PredictInput::Json(json!({ "prediction": i64::from(id) })),
                    )
                })
                .collect();
            let malformed = PredictInput::Json(json!({ "x1": 1.0 }));

            let predictor = SmartcorePredictor::new();
            assert!(!predictor.executes_code());
            conformance::check(&predictor, &artifact, payload_dir, &cases, malformed)
                .await
                .unwrap();
        }
    }
}
