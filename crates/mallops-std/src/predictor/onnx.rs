//! Predictor for the `onnx` flavor: runs an ONNX graph in process with tract (pure Rust, no code
//! from the artifact is executed). Tree-ensemble ops come from the private `ml` module (#78).

mod ml;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;

use mallops_core::{Artifact, BoxFuture, Error};
use serde_json::{Map, Value, json};
use tract_onnx::prelude::*;
use tract_onnx::tract_core::plan::SimplePlan;
use tract_onnx::tract_hir::infer::Factoid;

use super::{
    LoadedPredictor, PredictInput, Predictor, blocking, class_key, expect_model, feature_names,
    feature_row, model_file, number,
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
            expect_model(manifest, self.flavors())?;
            let path = model_file(payload_dir, "model.onnx")?;
            let features = feature_names(manifest.io_schema.as_ref())?.unwrap_or_default();
            if features.is_empty() {
                return Err(rt("the manifest needs a non-empty io_schema.input"));
            }
            let bytes = std::fs::read(&path)
                .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))?;
            let loaded = guarded(|| Loaded::build(&bytes, features))?;
            Ok(Box::new(Arc::new(loaded)) as Box<dyn LoadedPredictor>)
        })
    }
}

enum Outputs {
    /// One numeric output.
    Regression,
    /// Label output index, scores output index, class keys for the `probabilities` object, and
    /// whether the scores are probabilities (decided once at load, see [`emits_probabilities`]).
    Classification {
        label: usize,
        proba: usize,
        keys: Vec<String>,
        probabilistic: bool,
    },
}

struct Loaded {
    plan: Plan,
    dtype: DatumType,
    features: Vec<String>,
    outputs: Outputs,
}

/// The node that produces graph output `index`, looking through the `Identity`/`Cast` nodes
/// skl2onnx puts after a classifier. At most one step per node, so a cyclic graph cannot loop.
fn producer(
    proto: &tract_onnx::pb::ModelProto,
    index: usize,
) -> Option<&tract_onnx::pb::NodeProto> {
    let graph = proto.graph.as_ref()?;
    let mut name = &graph.output.get(index)?.name;
    for _ in 0..graph.node.len() {
        let node = graph.node.iter().find(|n| n.output.contains(name))?;
        if !matches!(node.op_type.as_str(), "Identity" | "Cast") {
            return Some(node);
        }
        name = node.input.first()?;
    }
    None
}

fn attr<'a>(
    node: &'a tract_onnx::pb::NodeProto,
    name: &str,
) -> Option<&'a tract_onnx::pb::AttributeProto> {
    node.attribute.iter().find(|a| a.name == name)
}

/// `classlabels_*` of the classifier `node`, as `probabilities` keys.
fn class_keys(node: &tract_onnx::pb::NodeProto) -> Option<Vec<String>> {
    node.attribute.iter().find_map(|a| match a.name.as_str() {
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

/// Whether the scores output of `node` are probabilities. An `ai.onnx.ml` classifier without a
/// `post_transform` emits raw scores (margins), except a tree ensemble whose weights are all
/// non-negative (a forest averaging probabilities). Any other producer is taken at its word.
fn emits_probabilities(node: &tract_onnx::pb::NodeProto) -> bool {
    let raw = attr(node, "post_transform").is_none_or(|a| matches!(&a.s[..], b"" | b"NONE"));
    match node.op_type.as_str() {
        "TreeEnsembleClassifier" => {
            !raw || attr(node, "class_weights").is_none_or(|a| a.floats.iter().all(|&w| w >= 0.0))
        }
        "LinearClassifier" | "SVMClassifier" => !raw,
        _ => true,
    }
}

impl Loaded {
    fn build(bytes: &[u8], features: Vec<String>) -> Result<Self, Error> {
        let mut onnx = tract_onnx::onnx();
        ml::register(&mut onnx);
        let proto = tract(
            "reading the model",
            onnx.proto_model_for_read(&mut std::io::Cursor::new(bytes)),
        )?;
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
            Some(dt @ (DatumType::F32 | DatumType::F64)) => dt,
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
            dtype,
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
        // skl2onnx's `Cast(label -> int64)` (f64 exports) is typed `TDim` by tract.
        let is_label =
            |d: &DatumType| matches!(d, DatumType::I64 | DatumType::TDim | DatumType::String);
        let mut outputs = match dts.as_slice() {
            [d] if is_float(d) => Outputs::Regression,
            [a, b] if (is_label(a) && is_float(b)) || (is_float(a) && is_label(b)) => {
                let (label, proba) = if is_label(a) { (0, 1) } else { (1, 0) };
                let node = producer(&proto, proba);
                Outputs::Classification {
                    label,
                    proba,
                    keys: node.and_then(class_keys).unwrap_or_default(),
                    probabilistic: node.is_none_or(emits_probabilities),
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
        let shapes_ok = match &mut outputs {
            Outputs::Regression => matches!(row_dims(0).as_deref(), Some([] | [1])),
            Outputs::Classification {
                label, proba, keys, ..
            } => {
                let c = row_dims(*proba)
                    .and_then(|d| <[usize; 1]>::try_from(d).ok())
                    .map(|[c]| c)
                    .filter(|&c| c >= 2);
                // `keys` always has one entry per probability column from here on.
                if let Some(c) = c
                    && keys.len() != c
                {
                    *keys = (0..c).map(|i| i.to_string()).collect();
                }
                row_dims(*label).as_deref() == Some(&[]) && c.is_some()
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
            if self.dtype == DatumType::F32 {
                let cast: Vec<f32> = flat.map(|v| v as f32).collect();
                if cast.iter().any(|x| !x.is_finite()) {
                    return Err(rt("a feature value overflows f32"));
                }
                Tensor::from_shape(&[n, f], &cast)
            } else {
                Tensor::from_shape(&[n, f], &flat.collect::<Vec<_>>())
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
                    .map(|p| Ok(PredictInput::Json(json!({ "prediction": number(p)? }))))
                    .collect()
            }
            Outputs::Classification {
                label,
                proba,
                keys,
                probabilistic,
            } => {
                let probs = floats(&out[*proba])?;
                let c = keys.len();
                let labels = labels(&out[*label])?;
                if labels.len() != n || probs.len() != n * c {
                    return Err(rt("the model returned an unexpected number of predictions"));
                }
                let mut res = Vec::with_capacity(n);
                for (label, p) in labels.into_iter().zip(probs.chunks(c)) {
                    let mut obj = Map::new();
                    obj.insert("prediction".into(), label);
                    if !probabilistic {
                        let scores = p.iter().map(|s| number(*s)).collect::<Result<_, _>>()?;
                        obj.insert("scores".into(), Value::Array(scores));
                    } else if let [_, positive] = p {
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

fn floats(t: &TValue) -> Result<Vec<f64>, Error> {
    let read = t
        .cast_to::<f64>()
        .and_then(|t| Ok(t.try_as_plain_ram()?.as_slice::<f64>()?.to_vec()));
    tract("reading an output", read)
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
        let ints = tract("reading the labels", t.cast_to::<i64>())?;
        Ok(
            tract("reading the labels", ints.to_plain_array_view::<i64>())?
                .iter()
                .map(|&l| Value::from(l))
                .collect(),
        )
    }
}

impl LoadedPredictor for Arc<Loaded> {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
        let this = Arc::clone(self);
        Box::pin(async move {
            blocking(move || this.predict_rows(vec![input]))
                .await?
                .pop()
                .ok_or_else(|| rt("the model returned no prediction"))
        })
    }

    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
        let this = Arc::clone(self);
        Box::pin(blocking(move || this.predict_rows(inputs)))
    }
}

#[cfg(test)]
mod tests {
    use mallops_core::{ArtifactId, ArtifactKind, Manifest};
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
        "rf_bin_f64",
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
        let probs: Vec<f64> = serde_json::from_value(ort["probabilities"][i].clone()).unwrap();
        if model == "bin_none_neg" {
            // Margins, not probabilities: reported as `scores` only.
            assert!(!got.contains_key("probability"), "{got:?}");
            let scores: Vec<f64> = serde_json::from_value(got["scores"].clone()).unwrap();
            assert_eq!(scores.len(), probs.len());
            for (g, w) in scores.iter().zip(&probs) {
                close(&json!(g), *w);
            }
            return;
        }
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

    /// Tree models exported with f32 inputs: tract follows sklearn itself, not just onnxruntime.
    #[tokio::test]
    async fn onnx_predictor_tree_models_match_sklearn() {
        let exp = expected();
        let rows: Vec<_> = exp["rows_sk"].as_array().unwrap().iter().map(row).collect();
        for name in ["gbr", "rf_reg", "rf_bin", "gbc"] {
            let want = exp["models"][name]["sklearn"].as_array().unwrap();
            let dir = fixture(name);
            let loaded = OnnxPredictor::new()
                .load(&model_art(), dir.path())
                .await
                .unwrap();
            let got = loaded.predict_batch(rows.clone()).await.unwrap();
            assert_eq!(got.len(), want.len());
            for (i, (g, w)) in got.iter().zip(want).enumerate() {
                let g = &out_obj(g)["prediction"];
                if g.is_f64() {
                    let (g, w) = (g.as_f64().unwrap(), w.as_f64().unwrap());
                    assert!((g - w).abs() < 1e-5, "{name} row {i}: {g} vs {w}");
                } else {
                    assert_eq!(g, w, "{name} row {i} label");
                }
            }
        }
    }

    #[cfg(any(feature = "evaluate", feature = "predict-batch"))]
    #[tokio::test]
    async fn onnx_predictor_margin_scores_are_not_probabilities() {
        let dir = fixture("bin_none_neg");
        let loaded = OnnxPredictor::new()
            .load(&model_art(), dir.path())
            .await
            .unwrap();
        let rows: Vec<_> = expected()["models"]["bin_none_neg"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(row)
            .collect();
        let out = loaded.predict_batch(rows.clone()).await.unwrap();
        // The evaluation helpers accept margin outputs, without a probability.
        let parsed = crate::predictor::parse_outputs(out, rows.len()).unwrap();
        assert!(parsed.proba.is_none());
    }

    #[tokio::test]
    async fn onnx_predictor_f32_input_overflow_is_an_error() {
        let dir = fixture("gbr");
        let loaded = OnnxPredictor::new()
            .load(&model_art(), dir.path())
            .await
            .unwrap();
        let mut r = expected()["models"]["gbr"]["rows"][0].clone();
        r[0] = json!(1e39);
        let e = loaded.predict(row(&r)).await.unwrap_err();
        assert!(e.to_string().contains("overflows f32"), "{e}");
    }

    fn proto(name: &str) -> tract_onnx::pb::ModelProto {
        tract_onnx::onnx()
            .proto_model_for_path(format!("{DIR}/{name}.onnx"))
            .unwrap()
    }

    /// Puts an `op` pass-through between graph output `index` and the node producing it.
    fn wrap(proto: &mut tract_onnx::pb::ModelProto, index: usize, op: &str) {
        let graph = proto.graph.as_mut().unwrap();
        let out = graph.output[index].name.clone();
        let inner = format!("{out}_{}", graph.node.len());
        for o in graph.node.iter_mut().flat_map(|n| &mut n.output) {
            if *o == out {
                o.clone_from(&inner);
            }
        }
        graph.node.push(tract_onnx::pb::NodeProto {
            op_type: op.into(),
            input: vec![inner],
            output: vec![out],
            ..Default::default()
        });
    }

    // The classifier fixtures' outputs are skl2onnx's [label, probabilities].
    #[test]
    fn onnx_predictor_producer_looks_through_identity_and_cast() {
        // skl2onnx's own pass-throughs: Identity in gbc, Cast in rf_bin_f64.
        for name in ["gbc", "rf_bin_f64"] {
            let p = proto(name);
            assert_eq!(producer(&p, 1).unwrap().op_type, "TreeEnsembleClassifier");
        }
        for op in ["Identity", "Cast"] {
            // String and non-0..C labels survive two pass-throughs...
            for (name, want) in [
                ("rf_str", ["high", "low", "mid"]),
                ("linear_cls", ["30", "2", "10"]),
            ] {
                let mut p = proto(name);
                wrap(&mut p, 1, op);
                wrap(&mut p, 1, op);
                assert_eq!(
                    producer(&p, 1).and_then(class_keys).unwrap(),
                    want,
                    "{name} {op}"
                );
            }
            // ...and margins stay margins.
            let mut p = proto("bin_none_neg");
            wrap(&mut p, 1, op);
            assert!(!emits_probabilities(producer(&p, 1).unwrap()), "{op}");
        }
        // A pass-through cycle ends instead of looping.
        let mut p = proto("gbc");
        let graph = p.graph.as_mut().unwrap();
        let out = graph.output[1].name.clone();
        graph.node.retain(|n| !n.output.contains(&out));
        graph.node.push(tract_onnx::pb::NodeProto {
            op_type: "Identity".into(),
            input: vec![out.clone()],
            output: vec![out],
            ..Default::default()
        });
        assert!(producer(&p, 1).is_none());
    }

    #[test]
    fn onnx_predictor_linear_classifier_without_post_transform_emits_scores() {
        let p = proto("linear_cls");
        let graph = p.graph.as_ref().unwrap();
        let mut node = graph
            .node
            .iter()
            .find(|n| n.op_type == "LinearClassifier")
            .unwrap()
            .clone();
        node.attribute.retain(|a| a.name != "post_transform");
        assert!(!emits_probabilities(&node));
        node.attribute.push(tract_onnx::pb::AttributeProto {
            name: "post_transform".into(),
            s: b"SOFTMAX".to_vec(),
            ..Default::default()
        });
        assert!(emits_probabilities(&node));
        node.op_type = "SVMClassifier".into();
        node.attribute.pop();
        assert!(!emits_probabilities(&node));
    }

    #[test]
    fn onnx_predictor_class_keys_come_from_the_producing_node() {
        let mut p = proto("rf_str");
        let graph = p.graph.as_mut().unwrap();
        let mut decoy = graph
            .node
            .iter()
            .find(|n| n.op_type == "TreeEnsembleClassifier")
            .unwrap()
            .clone();
        decoy.name = "decoy".into();
        decoy.output = vec!["decoy_label".into(), "decoy_scores".into()];
        for a in &mut decoy.attribute {
            if a.name == "classlabels_strings" {
                a.strings = vec![b"x".to_vec(), b"y".to_vec(), b"z".to_vec()];
            }
        }
        graph.node.insert(0, decoy);
        let keys = producer(&p, 1).and_then(class_keys).unwrap();
        assert_eq!(keys, ["high", "low", "mid"]);
    }

    #[tokio::test]
    async fn onnx_predictor_accepts_io_schema_input_as_plain_names() {
        let manifest = Manifest::new(ArtifactKind::Model, "onnx")
            .with_flavor("onnx")
            .with_io_schema(json!({ "input": names() }));
        let art = Artifact::new(ArtifactId::from_bytes([0; 32]), manifest);
        let dir = fixture("linear");
        let loaded = OnnxPredictor::new().load(&art, dir.path()).await.unwrap();
        let m = &expected()["models"]["linear"];
        check_row(
            "linear",
            &loaded.predict(row(&m["rows"][0])).await.unwrap(),
            m,
            0,
        );
    }

    #[test]
    fn onnx_predictor_predicts_off_the_runtime() {
        let (art, dir) = (model_art(), fixture("rf_multi"));
        let input = row(&expected()["models"]["rf_multi"]["rows"][0]);
        crate::predictor::assert_predicts_off_the_runtime(
            OnnxPredictor::new().load(&art, dir.path()),
            input,
        );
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
