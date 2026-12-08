//! Predictor for the `onnx` flavor: runs an ONNX graph in process with tract (pure Rust, no code
//! from the artifact is executed). Tree-ensemble ops come from the private `ml` module (#78).

mod ml;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

use mallops_core::{Artifact, ArtifactKind, BoxFuture, Error};
use serde_json::{Map, Value};
use tract_onnx::prelude::*;
use tract_onnx::tract_core::plan::SimplePlan;
use tract_onnx::tract_hir::infer::Factoid;

use super::{
    LoadedPredictor, PredictInput, Predictor, class_key, feature_names, feature_row, model_file,
    number,
};

type Plan = std::sync::Arc<SimplePlan<TypedFact, Box<dyn TypedOp>>>;

const ZIPMAP_HINT: &str = "export classifiers with zipmap=False";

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

fn rt(msg: impl std::fmt::Display) -> Error {
    Error::Runtime(format!("onnx: {msg}"))
}

/// Runs `f`, turning a panic (tract has internal `unwrap`s) into an [`Error::Runtime`].
fn guarded<T>(f: impl FnOnce() -> Result<T, Error>) -> Result<T, Error> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| Err(rt("the ONNX runtime panicked")))
}

fn tract<T>(what: &str, r: TractResult<T>) -> Result<T, Error> {
    r.map_err(|e| rt(format!("{what}: {e:#}")))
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
        artifact: &'a Artifact,
        payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
        Box::pin(async move {
            let manifest = artifact.manifest();
            if manifest.kind != ArtifactKind::Model {
                return Err(Error::Config(format!(
                    "expected a model artifact, got `{}`",
                    manifest.kind
                )));
            }
            if !manifest
                .flavor
                .as_deref()
                .is_some_and(|f| self.flavors().contains(&f))
            {
                return Err(Error::Config(format!(
                    "unsupported flavor {:?}",
                    manifest.flavor
                )));
            }
            let path = model_file(payload_dir, "model.onnx")?;
            let features = feature_names(manifest.io_schema.as_ref())?;
            if features.is_empty() {
                return Err(rt("the manifest needs a non-empty io_schema.input"));
            }
            let bytes = std::fs::read(&path)
                .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))?;
            Ok(Box::new(guarded(|| Loaded::build(&bytes, features))?) as Box<dyn LoadedPredictor>)
        })
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Dtype {
    F32,
    F64,
}

enum Outputs {
    /// One numeric output.
    Regression,
    /// Label output index, probability output index, class keys for the `probabilities` object.
    Classification {
        label: usize,
        proba: usize,
        keys: Vec<String>,
    },
}

struct Loaded {
    plan: Plan,
    dtype: Dtype,
    features: Vec<String>,
    outputs: Outputs,
}

/// `classlabels_*` of the graph's classifier node, as `probabilities` keys.
fn class_keys(proto: &tract_onnx::pb::ModelProto) -> Option<Vec<String>> {
    let nodes = &proto.graph.as_ref()?.node;
    nodes
        .iter()
        .flat_map(|n| &n.attribute)
        .find_map(|a| match a.name.as_str() {
            "classlabels_int64s" | "classlabels_ints" if !a.ints.is_empty() => {
                Some(a.ints.iter().map(|&i| class_key(&Value::from(i))).collect())
            }
            "classlabels_strings" if !a.strings.is_empty() => Some(
                a.strings
                    .iter()
                    .map(|s| String::from_utf8_lossy(s).into_owned())
                    .collect(),
            ),
            _ => None,
        })
}

impl Loaded {
    fn build(bytes: &[u8], features: Vec<String>) -> Result<Self, Error> {
        let mut onnx = tract_onnx::onnx();
        super::onnx::ml::register(&mut onnx);
        let proto = tract(
            "reading the model",
            onnx.proto_model_for_read(&mut std::io::Cursor::new(bytes)),
        )?;
        let keys = class_keys(&proto);
        // tract has no ZipMap: refuse it here, before tract fails with a less helpful error.
        if proto
            .graph
            .as_ref()
            .is_some_and(|g| g.node.iter().any(|n| n.op_type == "ZipMap"))
        {
            return Err(rt(format!(
                "ZipMap outputs are not supported; {ZIPMAP_HINT}"
            )));
        }
        let model = tract("loading the model", onnx.model_for_proto_model(&proto))?;
        if model.inputs.len() != 1 {
            return Err(rt(format!(
                "the graph has {} inputs; only a single [N, F] input is supported",
                model.inputs.len()
            )));
        }
        let fact = tract("reading the input", model.input_fact(0))?;
        let dtype = match fact.datum_type.concretize() {
            Some(DatumType::F32) => Dtype::F32,
            Some(DatumType::F64) => Dtype::F64,
            other => {
                return Err(rt(format!(
                    "unsupported input type {other:?}; use f32 or f64"
                )));
            }
        };
        let dims: Vec<_> = fact.shape.dims().collect();
        if fact.shape.is_open() || dims.len() != 2 {
            return Err(rt("the input must be a 2-D [N, F] tensor"));
        }
        if let Some(f) = dims[1].concretize()
            && f.to_i64().ok() != i64::try_from(features.len()).ok()
        {
            return Err(rt(format!(
                "the graph expects {f} features but io_schema.input lists {}",
                features.len()
            )));
        }
        let n = model.symbols.sym("N");
        let batch = TDim::from(n);
        let input = InferenceFact::dt_shape(
            dtype_of(dtype),
            tvec!(batch.clone(), TDim::from(features.len() as i64)),
        );
        let typed = tract(
            "analysing the model",
            model.with_input_fact(0, input).and_then(|m| m.into_typed()),
        )?;
        let mut facts = Vec::new();
        for &o in &typed.outputs {
            facts.push(tract("reading the outputs", typed.outlet_fact(o))?.clone());
        }
        let dts: Vec<_> = facts.iter().map(|f| f.datum_type).collect();
        let is_float = |d: &DatumType| matches!(d, DatumType::F32 | DatumType::F64);
        let is_label = |d: &DatumType| matches!(d, DatumType::I64 | DatumType::String);
        let outputs = match dts.as_slice() {
            [d] if is_float(d) => Outputs::Regression,
            [a, b] if (is_label(a) && is_float(b)) || (is_float(a) && is_label(b)) => {
                let (label, proba) = if is_label(a) { (0, 1) } else { (1, 0) };
                Outputs::Classification {
                    label,
                    proba,
                    keys: keys.unwrap_or_default(),
                }
            }
            other => {
                return Err(rt(format!(
                    "unsupported outputs {other:?}: expected one numeric output or a label plus \
                     probabilities ([N, C]); {ZIPMAP_HINT}"
                )));
            }
        };
        let row_dims = |i: usize| per_row(&facts[i], &batch);
        let shapes_ok = match &outputs {
            Outputs::Regression => matches!(row_dims(0).as_deref(), Some([] | [1])),
            Outputs::Classification { label, proba, .. } => {
                row_dims(*label).as_deref() == Some(&[])
                    && matches!(row_dims(*proba).as_deref(), Some(&[c]) if c >= 2)
            }
        };
        if !shapes_ok {
            let shapes: Vec<_> = facts.iter().map(|f| format!("{:?}", f.shape)).collect();
            return Err(rt(format!(
                "unsupported output shapes {shapes:?}: expected [N] or [N, 1] for a regressor, \
                 a label [N] plus probabilities [N, C] with C >= 2 for a classifier"
            )));
        }
        let plan = tract(
            "optimizing the model",
            typed.into_optimized().and_then(|m| m.into_runnable()),
        )?;
        Ok(Self {
            plan,
            dtype,
            features,
            outputs,
        })
    }

    fn run(&self, rows: Vec<Vec<f64>>) -> Result<Vec<PredictInput>, Error> {
        let n = rows.len();
        let f = self.features.len();
        let flat = rows.into_iter().flatten();
        let input = tract(
            "building the input",
            match self.dtype {
                Dtype::F32 => {
                    Tensor::from_shape(&[n, f], &flat.map(|v| v as f32).collect::<Vec<_>>())
                }
                Dtype::F64 => Tensor::from_shape(&[n, f], &flat.collect::<Vec<_>>()),
            },
        )?;
        let out = tract("running the model", self.plan.run(tvec!(input.into())))?;
        match &self.outputs {
            Outputs::Regression => {
                let v = floats(&out[0])?;
                if v.len() != n {
                    return Err(rt("the model returned an unexpected number of predictions"));
                }
                v.into_iter()
                    .map(|p| object([("prediction", number(p)?)]))
                    .collect()
            }
            Outputs::Classification { label, proba, keys } => {
                let probs = floats(&out[*proba])?;
                let c = probs
                    .len()
                    .checked_div(n)
                    .filter(|&c| c > 0 && c * n == probs.len())
                    .ok_or_else(|| rt("the model returned unexpected probabilities"))?;
                let labels = labels(&out[*label])?;
                if labels.len() != n {
                    return Err(rt("the model returned an unexpected number of labels"));
                }
                let keys: Vec<String> = if keys.len() == c {
                    keys.clone()
                } else {
                    (0..c).map(|i| i.to_string()).collect()
                };
                let mut res = Vec::with_capacity(n);
                for (label, p) in labels.into_iter().zip(probs.chunks(c)) {
                    let mut obj = Map::new();
                    obj.insert("prediction".into(), label);
                    if let [_, positive] = p {
                        obj.insert("probability".into(), number(*positive)?);
                    } else if c > 2 {
                        let mut by_class = Map::new();
                        for (k, p) in keys.iter().zip(p) {
                            by_class.insert(k.clone(), number(*p)?);
                        }
                        obj.insert("probabilities".into(), Value::Object(by_class));
                    }
                    res.push(PredictInput::Json(Value::Object(obj)));
                }
                Ok(res)
            }
        }
    }

    fn predict_rows(&self, inputs: Vec<PredictInput>) -> Result<Vec<PredictInput>, Error> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let rows = inputs
            .into_iter()
            .map(|i| feature_row(&self.features, i))
            .collect::<Result<Vec<_>, _>>()?;
        guarded(|| self.run(rows))
    }
}

/// The dims after the batch one, if the first is `batch` and the others are concrete.
fn per_row(fact: &TypedFact, batch: &TDim) -> Option<Vec<usize>> {
    let (first, rest) = fact.shape.split_first()?;
    if first != batch {
        return None;
    }
    rest.iter()
        .map(|d| d.to_i64().ok()?.try_into().ok())
        .collect()
}

const fn dtype_of(d: Dtype) -> DatumType {
    match d {
        Dtype::F32 => DatumType::F32,
        Dtype::F64 => DatumType::F64,
    }
}

fn object<const N: usize>(items: [(&str, Value); N]) -> Result<PredictInput, Error> {
    Ok(PredictInput::Json(Value::Object(
        items.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
    )))
}

fn floats(t: &TValue) -> Result<Vec<f64>, Error> {
    let t = tract("reading an output", t.cast_to::<f64>())?;
    Ok(tract("reading an output", t.to_plain_array_view::<f64>())?
        .iter()
        .copied()
        .collect())
}

fn labels(t: &TValue) -> Result<Vec<Value>, Error> {
    if t.datum_type() == DatumType::String {
        Ok(
            tract("reading the labels", t.to_plain_array_view::<String>())?
                .iter()
                .map(|s| Value::String(s.clone()))
                .collect(),
        )
    } else {
        Ok(tract("reading the labels", t.to_plain_array_view::<i64>())?
            .iter()
            .map(|&l| Value::from(l))
            .collect())
    }
}

impl LoadedPredictor for Loaded {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        Box::pin(async move {
            self.predict_rows(vec![input])?
                .pop()
                .ok_or_else(|| rt("the model returned no prediction"))
        })
    }

    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
        Box::pin(async move { self.predict_rows(inputs) })
    }
}

#[cfg(test)]
mod tests {
    use mallops_core::{ArtifactId, Manifest};
    use serde_json::json;

    use super::*;
    use crate::predictor::conformance;

    const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/onnx");
    /// Models checked against `expected.json` (`bin_logistic_pos` and `bin_softmax` are refused:
    /// see `ml.rs`).
    const ACTIVE: &[&str] = &[
        "linear",
        "linear_f64",
        "linear_cls",
        "gbr",
        "gbr_f64",
        "gbc",
        "rf_bin",
        "bin_none_neg",
        "rf_reg",
        "rf_avg",
        "rf_multi",
        "rf_str",
        "shape_reg_sum",
        "shape_cls_ok",
    ];

    fn names() -> Vec<&'static str> {
        vec!["temp", "pressure", "humidity", "wind"]
    }

    fn artifact(kind: ArtifactKind, flavor: Option<&str>, features: &[&str]) -> Artifact {
        let mut m = Manifest::new(kind, "onnx");
        if let Some(f) = flavor {
            m = m.with_flavor(f);
        }
        if !features.is_empty() {
            let input: Vec<_> = features
                .iter()
                .map(|n| json!({"name": n, "type": "float"}))
                .collect();
            m = m.with_io_schema(json!({ "input": input }));
        }
        Artifact::new(ArtifactId::from_bytes([0; 32]), m)
    }

    fn model_art() -> Artifact {
        artifact(ArtifactKind::Model, Some("onnx"), &names())
    }

    fn payload(bytes: &[u8]) -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("model.onnx"), bytes).unwrap();
        d
    }

    fn fixture(name: &str) -> tempfile::TempDir {
        payload(&std::fs::read(format!("{DIR}/{name}.onnx")).unwrap())
    }

    fn row(r: &Value) -> PredictInput {
        let obj: Map<String, Value> = names()
            .into_iter()
            .zip(r.as_array().unwrap())
            .map(|(n, v)| (n.to_owned(), v.clone()))
            .collect();
        PredictInput::Json(Value::Object(obj))
    }

    fn expected() -> Value {
        serde_json::from_slice(&std::fs::read(format!("{DIR}/expected.json")).unwrap()).unwrap()
    }

    fn out_obj(p: &PredictInput) -> &Map<String, Value> {
        let PredictInput::Json(Value::Object(o)) = p else {
            panic!("not an object: {p:?}")
        };
        o
    }

    fn close(a: &Value, b: f64) {
        let a = a.as_f64().unwrap();
        assert!((a - b).abs() < 1e-6, "{a} vs {b}");
    }

    /// Checks one prediction against the onnxruntime outputs of row `i` of `case`.
    fn check_row(model: &str, got: &PredictInput, case: &Value, i: usize) {
        let (got, ort) = (out_obj(got), &case["outputs_ort"]);
        if let Some(v) = ort.get("variable") {
            // [N] or [N, 1]
            let want = v[i].as_f64().or_else(|| v[i][0].as_f64()).unwrap();
            close(&got["prediction"], want);
            return;
        }
        assert_eq!(got["prediction"], ort["label"][i], "{model} row {i} label");
        let probs: Vec<f64> = ort["probabilities"][i]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p.as_f64().unwrap())
            .collect();
        if let [_, p1] = probs.as_slice() {
            close(&got["probability"], *p1);
        } else {
            let by_class = got["probabilities"].as_object().unwrap();
            assert_eq!(by_class.len(), probs.len());
            // onnxruntime's columns follow the graph's class labels (0..C without labels).
            let keys: Vec<String> = match case.get("classes") {
                Some(c) => c.as_array().unwrap().iter().map(class_key).collect(),
                None => (0..probs.len()).map(|c| c.to_string()).collect(),
            };
            for (k, p) in keys.iter().zip(&probs) {
                close(&by_class[k], *p);
            }
            assert!(by_class.contains_key(&class_key(&got["prediction"])));
        }
    }

    #[tokio::test]
    async fn onnx_predictor_matches_onnxruntime() {
        let exp = expected();
        for name in ACTIVE {
            let m = &exp["models"][name];
            let rows = m["rows"].as_array().unwrap();
            let dir = fixture(name);
            let loaded = OnnxPredictor::new()
                .load(&model_art(), dir.path())
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            let inputs: Vec<_> = rows.iter().map(row).collect();
            let batch = loaded.predict_batch(inputs.clone()).await.unwrap();
            assert_eq!(batch.len(), rows.len());
            for (i, (input, b)) in inputs.into_iter().zip(&batch).enumerate() {
                check_row(name, b, m, i);
                // A single predict agrees too (not bit for bit: a batched matmul sums differently).
                check_row(name, &loaded.predict(input).await.unwrap(), m, i);
            }
        }
    }

    #[tokio::test]
    async fn onnx_predictor_conformance() {
        let exp = expected();
        for name in ["linear", "rf_multi"] {
            let rows = exp["models"][name]["rows"].as_array().unwrap();
            let dir = fixture(name);
            let loaded = OnnxPredictor::new()
                .load(&model_art(), dir.path())
                .await
                .unwrap();
            let mut cases = Vec::new();
            for r in &rows[..3] {
                cases.push((row(r), loaded.predict(row(r)).await.unwrap()));
            }
            let r = conformance::check(
                &OnnxPredictor::new(),
                &model_art(),
                dir.path(),
                &cases,
                PredictInput::Json(json!({"temp": 1})),
            )
            .await;
            assert_eq!(r, Ok(()), "{name}");
        }
    }

    async fn load_err(art: &Artifact, dir: &Path) -> Error {
        match OnnxPredictor::new().load(art, dir).await {
            Err(e) => e,
            Ok(_) => panic!("load succeeded"),
        }
    }

    #[tokio::test]
    async fn onnx_predictor_corrupt_files_are_runtime_errors() {
        let good = std::fs::read(format!("{DIR}/linear.onnx")).unwrap();
        let random: Vec<u8> = (0..200u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for bytes in [&[][..], &good[..good.len() / 2], &good[..10], &random] {
            let dir = payload(bytes);
            let e = load_err(&model_art(), dir.path()).await;
            assert!(matches!(e, Error::Runtime(_)), "{e:?}");
        }
    }

    #[tokio::test]
    async fn onnx_predictor_unsupported_output_shapes_are_load_errors() {
        for name in [
            "shape_reg_wide",
            "shape_reg_rank3",
            "shape_reg_rows",
            "shape_reg_scalar",
            "shape_cls_label2d",
            "shape_cls_c1",
            "shape_cls_c0",
            "shape_cls_rank3",
            "shape_cls_sym",
        ] {
            let e = load_err(&model_art(), fixture(name).path()).await;
            assert!(
                matches!(&e, Error::Runtime(m) if m.contains("output shapes")),
                "{name}: {e:?}"
            );
        }
    }

    #[tokio::test]
    async fn onnx_predictor_zipmap_load_error_has_hint() {
        let e = load_err(&model_art(), fixture("zipmap").path()).await;
        assert!(
            matches!(&e, Error::Runtime(m) if m.contains(ZIPMAP_HINT)),
            "{e:?}"
        );
    }

    #[test]
    fn onnx_predictor_run_rejects_empty_probabilities() {
        // `build` refuses [N, 0]; `run` must not divide by it either (`chunks(0)` panics).
        let model = tract_onnx::onnx()
            .model_for_path(format!("{DIR}/shape_cls_c0.onnx"))
            .unwrap();
        let n = model.symbols.sym("N");
        let input = InferenceFact::dt_shape(DatumType::F32, tvec!(TDim::from(n), 4.into()));
        let plan = model
            .with_input_fact(0, input)
            .unwrap()
            .into_optimized()
            .unwrap()
            .into_runnable()
            .unwrap();
        let loaded = Loaded {
            plan,
            dtype: Dtype::F32,
            features: names().into_iter().map(String::from).collect(),
            outputs: Outputs::Classification {
                label: 0,
                proba: 1,
                keys: Vec::new(),
            },
        };
        let r = loaded.run(vec![vec![0.0; 4]]);
        assert!(
            matches!(&r, Err(Error::Runtime(m)) if m.contains("probabilities")),
            "{r:?}"
        );
    }

    #[tokio::test]
    async fn onnx_predictor_load_validates_manifest_and_payload() {
        let dir = fixture("linear");
        let p = dir.path();
        let e = load_err(&artifact(ArtifactKind::Dataset, Some("onnx"), &names()), p).await;
        assert!(matches!(e, Error::Config(_)), "{e:?}");
        for flavor in [None, Some("other")] {
            let e = load_err(&artifact(ArtifactKind::Model, flavor, &names()), p).await;
            assert!(matches!(e, Error::Config(_)), "{e:?}");
        }
        // No io_schema, or F different from the graph's.
        let e = load_err(&artifact(ArtifactKind::Model, Some("onnx"), &[]), p).await;
        assert!(matches!(e, Error::Runtime(_)), "{e:?}");
        let e = load_err(
            &artifact(ArtifactKind::Model, Some("onnx"), &["a", "b", "c"]),
            p,
        )
        .await;
        assert!(
            matches!(&e, Error::Runtime(m) if m.contains("features")),
            "{e:?}"
        );
        // 0 files, 2 files (neither named model.onnx).
        let empty = tempfile::tempdir().unwrap();
        let e = load_err(&model_art(), empty.path()).await;
        assert!(matches!(e, Error::Runtime(_)), "{e:?}");
        let two = tempfile::tempdir().unwrap();
        for n in ["a.onnx", "b.onnx"] {
            std::fs::copy(format!("{DIR}/linear.onnx"), two.path().join(n)).unwrap();
        }
        let e = load_err(&model_art(), two.path()).await;
        assert!(matches!(e, Error::Runtime(_)), "{e:?}");
    }

    #[tokio::test]
    async fn onnx_predictor_inputs_and_empty_batch() {
        let dir = fixture("linear");
        let loaded = OnnxPredictor::new()
            .load(&model_art(), dir.path())
            .await
            .unwrap();
        assert!(loaded.predict_batch(Vec::new()).await.unwrap().is_empty());
        for bad in [
            PredictInput::Json(json!({"temp": 1})),
            PredictInput::Json(json!([1, 2, 3, 4])),
            PredictInput::Json(json!({"temp": "x", "pressure": 1, "humidity": 1, "wind": 1})),
        ] {
            assert!(matches!(loaded.predict(bad).await, Err(Error::Runtime(_))));
        }
    }

    #[test]
    fn onnx_predictor_flavor_and_registration() {
        let p = OnnxPredictor::new();
        assert_eq!(p.flavors(), ["onnx"]);
        assert!(!p.executes_code());
        let mut r = crate::predictor::PredictorRegistry::new();
        crate::predictor::register_std_predictors(&mut r).unwrap();
        assert!(r.get("onnx", false).is_ok());
    }

    #[test]
    fn onnx_predictor_guarded_turns_panics_into_errors() {
        let r: Result<(), Error> = guarded(|| panic!("boom"));
        assert!(matches!(r, Err(Error::Runtime(_))), "{r:?}");
    }
}
