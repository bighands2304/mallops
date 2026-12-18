# Model flavors and predictors

A model artifact has a **flavor** (`smartcore-logistic`, `onnx`, `sklearn-pickle`, …) that says how to load it.
Every block that makes predictions (`std/evaluate.*`, `std/explain.permutation`, `std/predict.*`) and `mallops serve`
pick the **predictor** for that flavor. The same predictor is used everywhere, so a model evaluates and serves the same way.

| Predictor | Flavors | Runs | Runs code from the file? | Cargo feature |
|---|---|---|:---:|---|
| [`SmartcorePredictor`](#smartcorepredictor) | 13 `smartcore-*` | in-process, pure Rust | no | `predict-smartcore` |
| [`OnnxPredictor`](#onnxpredictor) <!-- md:since 0.2.0 --> | `onnx` | in-process, pure Rust ([tract](https://github.com/sonos/tract)) | no | `predict-onnx` |
| [`ExternalPythonPredictor`](#externalpythonpredictor) | `sklearn-pickle` | Python worker process | **yes** | `predict-external` |

All three are included in the `mallops` CLI.

!!! warning "Models that run code"
    Loading a pickle runs code stored in the file. Blocks inside your own pipeline may load it (the pipeline is trusted),
    but `mallops serve` refuses it unless you pass `--trust-unsafe-flavors`. See [Security](../security.md#models-that-execute-code).

## Input and output

Every predictor takes **one JSON object per row**, keyed by feature name, and answers with:

| Model | Output |
|---|---|
| regression | `{"prediction": 12.5}` |
| binary classification | `{"prediction": 1, "probability": 0.87}`: `probability` is the probability of the second class |
| multiclass classification | `{"prediction": "b", "probabilities": {"a": 0.1, "b": 0.7, "c": 0.2}}` |
| clustering (`smartcore-kmeans`) | `{"prediction": 2}`: cluster id |

Some classifiers cannot give probabilities: they return only `prediction` (or `scores` for some ONNX models, see below).
Class labels keep their original type (number, string or boolean).

## `SmartcorePredictor`

<!-- md:feature predict-smartcore -->

Loads models trained by [`std/train.smartcore`](train-smartcore.md) (a `model.json` file).

- **Flavors**: `smartcore-logistic`, `smartcore-linear` (also ridge, lasso, elastic net),
  `smartcore-decision-tree-classifier`, `smartcore-decision-tree-regressor`, `smartcore-random-forest-classifier`,
  `smartcore-random-forest-regressor`, `smartcore-extra-trees-regressor`, `smartcore-xgboost-regressor`,
  `smartcore-knn-classifier`, `smartcore-knn-regressor`, `smartcore-gaussian-nb`, `smartcore-bernoulli-nb`, `smartcore-kmeans`.
- **Input**: exactly the features the model was trained on (no missing, no extra keys); values are numbers or booleans.
- **Probabilities**: logistic regression, decision tree and kNN classifiers give them; random forest and naive Bayes
  classifiers give only `prediction` (smartcore does not compute them).
- A model trained with another smartcore minor version is refused at load: retrain it.
- Files are validated before use, so a damaged or crafted `model.json` gives an error instead of crashing the server.

## `OnnxPredictor`

<!-- md:since 0.2.0 --> <!-- md:feature predict-onnx --> <!-- md:experimental -->

Runs `.onnx` models in pure Rust, with no Python and no C++ runtime. The usual way to get one is to train in
Python and export with `skl2onnx` (see [Write an external block](../guides/write-external-block.md#train-in-python-serve-in-rust-onnx)).

**Requirements on the model:**

- The artifact needs `io_schema.input`: the list of feature names, in column order.
- The graph has **one input** of shape `[N, F]` (`float` or `double`), where `F` is the number of features.
- Outputs: one tensor for regression; labels plus a `[N, C]` probability tensor for classification.
- Classifiers must be exported **without ZipMap**: `options={id(model): {"zipmap": False}}`.
- Supported: every standard ONNX operator of tract, plus `LinearRegressor`, `LinearClassifier`, `TreeEnsembleRegressor`,
  `TreeEnsembleClassifier`, `Normalizer` and `CategoryMapper` from `ai.onnx.ml`.

**Tree models:** export with `FloatTensorType`. Then scikit-learn, onnxruntime and mallops give the same predictions.
With `DoubleTensorType`, onnxruntime can disagree near split thresholds.

**`scores` instead of `probability`:** some exported classifiers output raw scores, not probabilities (for example
when `post_transform` is `NONE` and weights can be negative). The predictor detects this at load and returns
`"scores": [...]` instead of a probability.

**Refused at load:** multiple inputs, ZipMap outputs, tree ensembles with settings where onnxruntime itself is
inconsistent (`SOFTMAX`, `MIN`/`MAX` aggregation). The error message says what to change.

ONNX files do not run code, so serving needs no special flag. tract is not a sandbox, though: prefer models you trust.

## `ExternalPythonPredictor`

<!-- md:feature predict-external -->

Loads `sklearn-pickle` models in a Python worker process (`python3`, or `python` on Windows, from `PATH`).

- **Model file**: `model.pkl`, or the only file in the artifact (e.g. `model.joblib`).
- **Environment**: the worker starts with an empty environment except `PATH`, so activate the virtual environment
  that has scikit-learn before running `mallops`.
- **Probabilities**: binary classifiers with `predict_proba` add `probability`; other models return `prediction`.
- **One request at a time** per worker. If a request fails, the worker keeps running; if it hangs (30 s) or crashes,
  it is killed and restarted on the next request.
- Anything the model prints goes to the server log, never to the answer.

The worker speaks a small line-based JSON protocol on stdin/stdout:

```json
{"v": 1, "type": "ready"}
{"id": 0, "type": "predict", "input": {"age": 42.0, "plan_a": 1.0}}
{"id": 0, "ok": true, "output": {"prediction": 1, "probability": 0.875}}
{"id": 1, "type": "predict_batch", "inputs": [{"age": 25.0}, {"age": 50.0}]}
{"id": 2, "ok": false, "error": "ValueError: missing features ['plan_a']"}
```

## Writing your own predictor (Rust)

A predictor implements two traits from `mallops_std::predictor` and is registered by flavor:

```rust
pub trait Predictor: Send + Sync {
    fn flavors(&self) -> &[&str];      // flavors it loads
    fn executes_code(&self) -> bool;   // true = refused by `serve` without --trust-unsafe-flavors
    fn load<'a>(&'a self, artifact: &'a Artifact, payload_dir: &'a Path)
        -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>>;
}

pub trait LoadedPredictor: Send + Sync {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>>;
    fn predict_batch(&self, inputs: Vec<PredictInput>) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>>;
}
```

```rust
let mut registry = PredictorRegistry::new();
register_std_predictors(&mut registry)?;          // the three above, per enabled feature
registry.register(Arc::new(MyPredictor))?;        // fails if a flavor is already taken
let predictor = registry.get("my-flavor", false)?; // false = refuse code-executing flavors
```

Rules: `predict_batch` returns results in input order, and `[]` for an empty batch; malformed input is an error,
never a panic. `mallops_std::predictor::conformance::check` tests these rules on your implementation.
Full API: [docs.rs](https://docs.rs/mallops-std/latest/mallops_std/predictor/).
