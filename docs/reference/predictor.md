# Predictor contract

The `Predictor` contract ([ADR-0007 D6/D7](../adr/0007-core-contracts-revision.md)) turns a model
artifact into an active inference component that answers prediction requests. `mallops-core` remains
strictly model-agnostic and free of machine learning dependencies; consumers pick a `Predictor` by
the artifact's `flavor` via a local `PredictorRegistry`.

In v0.1, the minimal contract lives in `mallops-std` (shared by `evaluate`, `explain.permutation`, `predict.batch`, `predict.forecast`, and `serve`) before its
promotion to `mallops-core` ahead of 1.0.

See [SPEC FR-SRV-3](../SPEC.md#310-model-serving) and [ARCHITECTURE §7 Serving](../ARCHITECTURE.md#7-serving).

## Cargo features

All predictor components in `mallops-std` are opt-in (not in `default`):

| Feature | Dependencies | What it enables |
|---|---|---|
| `predictor` | `mallops-core`, `serde`, `serde_json`, `tokio` | Base types (`PredictInput`, `Predictor`, `LoadedPredictor`), `PredictorRegistry`, `register_std_predictors`, and the conformance suite `conformance::check`. |
| `predict-smartcore` | `predictor`, `smartcore` `0.7` (`std`, `serde`) | `SmartcorePredictor` for all 13 `smartcore-*` flavors (canonical linear/logistic and native `smartcore` serde wrapper; see [ADR-0010](../adr/0010-smartcore-model-format.md)). |
| `predict-onnx` | `predictor`, `tract-onnx` `0.23` (`default-features = false`), `tract-onnx-opl` `0.23` | `OnnxPredictor` for the `onnx` flavor. Evaluates ONNX models in-process in pure Rust via `tract`. |
| `predict-external` | `predictor`, `tokio/process`, `tokio/io-util`, `tokio/time` | `ExternalPythonPredictor` for `sklearn-pickle`. Evaluates models via an external Python worker subprocess communicating over NDJSON v1. |

## Core types and traits

### `PredictInput`

Prediction request and response payloads:

```rust
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PredictInput {
    /// A JSON document.
    Json(serde_json::Value),
    /// Opaque bytes with their media type.
    Bytes {
        /// Media type of `data`.
        content_type: String,
        /// The raw payload.
        data: Vec<u8>,
    },
}
```

- `PredictInput::Json` wraps any `serde_json::Value` (objects, numbers, arrays).
- `PredictInput::Bytes` carries unparsed raw payloads with an explicit MIME `content_type`.
- Marked `#[non_exhaustive]` to allow future zero-copy buffer variants.

### `Predictor`

Factory trait that loads model artifacts for one or more flavor identifiers:

```rust
pub trait Predictor: Send + Sync {
    /// The artifact `flavor` values this predictor can load (non-empty).
    fn flavors(&self) -> &[&str];

    /// Whether loading a model runs code shipped in the artifact (pickle, joblib, …).
    /// Such predictors are refused by [`PredictorRegistry::get`] unless trust is given.
    fn executes_code(&self) -> bool;

    /// Loads the model whose payload files are in `payload_dir`.
    ///
    /// # Errors
    ///
    /// Any [`Error`] if the payload is missing or malformed.
    fn load<'a>(
        &'a self,
        artifact: &'a Artifact,
        payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>>;
}
```

- `flavors()`: slice of supported artifact flavor strings (must not be empty).
- `executes_code()`: returns `true` if loading the model executes code contained in the artifact
  (e.g., Python `pickle` / `joblib`). Governed by the [trust model](../SPEC.md#41-trust-model).
- `load(&'a self, artifact: &'a Artifact, payload_dir: &'a Path)`: loads the model from files
  in `payload_dir` against `artifact.manifest()`. Returns an asynchronous `BoxFuture` resolving
  to a trait object `Box<dyn LoadedPredictor>`.

### `LoadedPredictor`

A model instantiated in memory, ready to answer inference requests:

```rust
pub trait LoadedPredictor: Send + Sync {
    /// Predicts one input.
    ///
    /// # Errors
    ///
    /// Any [`Error`] if the input is malformed or the model fails.
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>>;

    /// Predicts a batch; outputs are in input order.
    ///
    /// # Errors
    ///
    /// Any [`Error`] if any input is malformed or the model fails.
    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>>;
}
```

- `predict`: answers a single prediction request.
- `predict_batch`: answers multiple prediction requests. The output vector must strictly match the
  length and order of `inputs`. Passing an empty `Vec` must succeed and return an empty `Vec`.

## `PredictorRegistry`

`PredictorRegistry` resolves predictors by artifact flavor. It is an explicit local instance
(no global state, no linker magic).

```rust
let mut registry = PredictorRegistry::new();
register_std_predictors(&mut registry)?;

// Resolving a predictor:
let predictor = registry.get("smartcore-logistic", false)?;
let loaded = predictor.load(&artifact, payload_dir).await?;
```

### Registration: `register`

```rust
pub fn register(&mut self, predictor: Arc<dyn Predictor>) -> Result<(), Error>
```

Registers `predictor` for all its declared flavors **atomically**.

- If `predictor.flavors()` is empty, returns `Error::Validation` (`"predictor declares no flavors"`).
- If `flavors()` contains duplicate entries, or if any flavor is already registered, returns
  `Error::Validation` (`"duplicate predictor flavor <flavor>"`).
- **Atomic rollback:** if any flavor conflicts, the registry is left completely unmodified.

### Resolution: `get`

```rust
pub fn get(&self, flavor: &str, trust_unsafe_flavors: bool) -> Result<Arc<dyn Predictor>, Error>
```

Retrieves the predictor registered for `flavor`, enforcing the code-execution trust policy:

- If no predictor handles `flavor`: returns `Error::Config("no predictor for flavor `<flavor>`")`.
- If `predictor.executes_code()` is `true` and `trust_unsafe_flavors` is `false`: returns
  `Error::Config("flavor `<flavor>` executes code from the artifact; pass --trust-unsafe-flavors to serve it")`.

### Standard predictors: `register_std_predictors`

```rust
pub fn register_std_predictors(registry: &mut PredictorRegistry) -> Result<(), Error>
```

Registers all standard predictors enabled by active Cargo feature flags:

- `SmartcorePredictor` when `predict-smartcore` is enabled (all 13 `smartcore-*` flavors).
- `OnnxPredictor` when `predict-onnx` is enabled (`onnx`).
- `ExternalPythonPredictor` when `predict-external` is enabled (`sklearn-pickle`).

Fails with `Error::Validation` if a standard flavor is already present in `registry`.

## Conformance suite (`conformance::check`)

`mallops_std::predictor::conformance::check` is a reusable compliance test suite for any `Predictor`
implementation:

```rust
pub async fn check(
    predictor: &dyn Predictor,
    artifact: &Artifact,
    payload_dir: &Path,
    cases: &[(PredictInput, PredictInput)],
    malformed: PredictInput,
) -> Result<(), String>
```

It validates compliance without panicking, returning `Err(String)` on the first rule violation:

1. **Flavor advertisement:** if `artifact.manifest().flavor` is `Some(flavor)`, checks that
   `predictor.flavors()` contains `flavor`.
2. **Model loading:** calls `predictor.load(artifact, payload_dir).await` and verifies success.
3. **Single prediction correctness:** evaluates each `(input, expected)` pair in `cases` via
   `loaded.predict(input)` and confirms `got == expected`.
4. **Batch prediction preservation:** evaluates `loaded.predict_batch(cases.inputs)` and verifies
   that outputs match `expected` in exact input order.
5. **Empty batch handling:** evaluates `loaded.predict_batch(vec![])` and verifies that it returns
   an empty `Vec`.
6. **Error handling:** verifies that `loaded.predict(malformed)` returns an `Err`.

---

## `SmartcorePredictor`

<!-- md:feature predict-smartcore -->

Serves all models trained by
[`std/train.smartcore`](train-smartcore.md) in-process (pure Rust, no BLAS, zero unsafe code).
Linear-family flavors (`smartcore-logistic`, `smartcore-linear`) are evaluated directly from the
canonical `model.json`; all other flavors deserialize `smartcore` `0.7` `serde` payloads from a
versioned wrapper ([ADR-0010](../adr/0010-smartcore-model-format.md)).

- **Flavors (13):**
  - Canonical: `smartcore-logistic` (`logistic_regression`, binary v1 and multiclass v2),
    `smartcore-linear` (`linear_regression`, `ridge`, `lasso`, `elastic_net`)
  - Native (`v: 2` wrapper): `smartcore-decision-tree-classifier`, `smartcore-decision-tree-regressor`,
    `smartcore-random-forest-classifier`, `smartcore-random-forest-regressor`,
    `smartcore-extra-trees-regressor`, `smartcore-xgboost-regressor`, `smartcore-knn-classifier`,
    `smartcore-knn-regressor`, `smartcore-gaussian-nb`, `smartcore-bernoulli-nb`, `smartcore-kmeans`
- **`executes_code()`:** `false` (data-only deserialization, never executes code; permitted by
  default without `--trust-unsafe-flavors`)

### Load validation, structural checks, and safety

During `load(artifact, payload_dir)`, `SmartcorePredictor` validates the manifest and `model.json`
before accepting a model:

1. **Manifest:** `kind` must be `ArtifactKind::Model`, `format` must be `"json"`, and `flavor` must
   be present and in `flavors()`.
2. **Payload file:** `payload_dir/model.json` must exist, be valid JSON, and reject unknown wrapper
   fields (`deny_unknown_fields`).
3. **Canonical linear (`smartcore-linear`, `v: 1`):** `algorithm` must be one of
   `linear_regression`, `ridge`, `lasso`, or `elastic_net`; `features` non-empty and unique;
   `target` non-empty; finite `intercept` and `coefficients` matching `features.len()`; `classes`
   and `threshold` omitted.
4. **Canonical logistic (`smartcore-logistic`):**
   - **Binary (`v: 1`):** `algorithm: "logistic_regression"`, finite `intercept`/`coefficients`
     matching `features.len()`, `classes` with exactly 2 distinct values, finite `threshold`.
   - **Multiclass (`v: 2`):** `algorithm: "logistic_regression"`, `classes` with `k >= 3` distinct
     values, `intercepts` of length `k`, `coefficients_by_class` of shape `k × features.len()`, all
     finite.
5. **Native wrapper (`v: 2`):**
   - `v` must equal `2`, `framework_version` must match the compiled `smartcore` minor version
     (`"0.7"`), and `algorithm.flavor()` must match the manifest `flavor`.
   - `features` must be non-empty with no duplicates.
   - `target` must be non-empty for supervised models and omitted for `kmeans`.
   - `classes` must be non-empty for classifiers and omitted for regressors and `kmeans`.
6. **Structural validation (availability protection, [ADR-0010 D3](../adr/0010-smartcore-model-format.md#d3-trust-availability-and-data-sensitivity)):**
   before typed deserialization, `SmartcorePredictor` inspects the raw `serde_json::Value` of
   `model` so a crafted payload cannot hang or crash `mallops serve`:
   - **Trees / forests:** every `nodes` array is non-empty; for each node `i`, `true_child` and
     `false_child` are either both absent (leaf) or both present with indices strictly in
     `(i, nodes.len())` (guaranteeing acyclicity) and `split_feature < features.len()`.
   - **XGBoost:** `regressors` is non-empty; every nested node has either both `left`/`right`
     children (with `split_feature_idx < features.len()`) or neither.
   - **kNN:** valid `LinearSearch` or `CoverTree` with non-empty finite `data` rows of length
     `features.len()`, `1 <= k <= n_samples`, `y` of length `n_samples` (class indices in bounds
     for classifiers), and `CoverTree` node indices `< n_samples`.
   - **Gaussian / Bernoulli NB:** non-empty in-bounds `class_labels`, matching `class_count` and
     finite `class_priors`, and finite distribution matrices (`theta`/`var` or
     `feature_log_prob`/`feature_count` + `n_features`) matching `features.len()`.
   - **k-means:** `k >= 2`, `size` of length `k`, and `k` finite centroids of length
     `features.len()`.
7. **Runtime panic isolation & blocking pool:** all native predictions execute inside
   `std::panic::catch_unwind`, mapping any panic from `smartcore` to `Error::Runtime`. `predict`
   and `predict_batch` of every flavor run on `tokio::task::spawn_blocking`, so CPU-bound inference
   does not block async worker threads.

### Input and output shapes

- **Input:** `PredictInput::Json` containing a JSON object.
  - Keys must match `model.json`'s `features` list **exactly** (missing or extra keys are
    rejected).
  - Each value must be a finite JSON number or a boolean (`true` maps to `1.0`, `false` maps to
    `0.0`).
  - Non-object JSON and `PredictInput::Bytes` are rejected with `Error::Runtime`.
- **Output shapes by flavor:**

| Flavors | Output JSON | Notes |
|---|---|---|
| `smartcore-logistic` (binary, `v: 1`) | `{"prediction": <class>, "probability": <f64>}` | `p = 1 / (1 + exp(-(intercept + Σ w_i x_i)))` = `P(classes[1])`; predicts `classes[1]` when `p >= threshold`, else `classes[0]`. Preserves original JSON type of `classes`. |
| `smartcore-logistic` (multiclass, `v: 2`) | `{"prediction": <class>, "probabilities": {<class_str>: <f64>, ...}}` | Softmax over `z[c] = intercepts[c] + Σ w_{c,i} x_i`. `probabilities` keys are the string form of `classes` (e.g. `"0"`, `"true"`, `"low"`). |
| `smartcore-decision-tree-classifier`, `smartcore-knn-classifier` (binary) | `{"prediction": <class>, "probability": <f64>}` | `probability` = `P(classes[1])`, as for the binary logistic model, so `std/evaluate.classification` computes `roc_auc`. `prediction` preserves the original JSON type of `classes`. |
| `smartcore-decision-tree-classifier`, `smartcore-knn-classifier` (multiclass) | `{"prediction": <class>, "probabilities": {<class_str>: <f64>, ...}}` | `prediction` preserves the original JSON type of `classes`; `probabilities` keys are the string form of `classes`. |
| `smartcore-random-forest-classifier`, `smartcore-gaussian-nb`, `smartcore-bernoulli-nb` | `{"prediction": <class>}` | `smartcore` 0.7 does not expose `predict_proba` for these classifiers; only `prediction` is emitted. |
| `smartcore-linear`, `smartcore-decision-tree-regressor`, `smartcore-random-forest-regressor`, `smartcore-extra-trees-regressor`, `smartcore-xgboost-regressor`, `smartcore-knn-regressor` | `{"prediction": <f64>}` | Finite numeric prediction. |
| `smartcore-kmeans` | `{"prediction": <i64>}` | Non-negative integer cluster id (`0..k`). |

---

## `OnnxPredictor`

<!-- md:since 0.2.0 --> <!-- md:feature predict-onnx --> <!-- md:experimental -->

Serves `onnx` model artifacts in-process in pure Rust via `tract`
(`tract-onnx` `0.23` with `default-features = false` and `tract-onnx-opl` `0.23`), without Python
or native C++ runtimes.

- **Flavors:** `onnx`
- **`executes_code()`:** `false` (data-only graph evaluation, never executes embedded code; served
  by default without `--trust-unsafe-flavors`)

### Model file selection

Same rules as [`ExternalPythonPredictor`](#model-file-selection_1), with `model.onnx` as the
preferred name.

### Load validation and graph requirements

1. **Manifest:** `kind` must be `ArtifactKind::Model` and `flavor` must be `"onnx"` (`Error::Config`
   otherwise).
2. **Feature schema (`io_schema.input`):** required and non-empty list of feature names in column
   order, each a `{ "name", "type" }` object or a plain string (`Error::Runtime` if absent, empty or
   an element has no name). One parser serves every predictor and `std/evaluate.*`/`std/predict.batch`.
3. **Single 2-D tensor input:** the ONNX graph must declare **exactly one** input tensor of shape
   `[N, F]` with element type `f32` or `f64`, where `F` equals `io_schema.input.len()`. Any other
   input count, rank, element type, or feature-count mismatch fails with `Error::Runtime`. The
   leading batch dimension is replaced with a symbolic dimension `N` so one optimized runnable plan
   serves both `predict` and `predict_batch`.
4. **Structural validation and panic isolation:** every `ai.onnx.ml` tree ensemble is structurally
   validated before constructing the `tract` operator (see [Limitations and security](#limitations-and-security)).
   Both model loading/optimization and inference run inside `std::panic::catch_unwind`, mapping any
   panic from `tract` to `Error::Runtime`. Inference (`predict` and `predict_batch`) runs on
   `tokio::task::spawn_blocking`, so it does not block async worker threads.

### Input and output shapes

- **Input:** a JSON object keyed by `io_schema.input` feature names, as for
  [`SmartcorePredictor`](#input-and-output-shapes); `predict_batch(vec![])` returns `Ok(vec![])`
  without invoking `tract`.
- **Output shapes** (same JSON keys as `SmartcorePredictor`, compatible with
  [`std/evaluate.*`](evaluate.md)):

| Model type | ONNX graph outputs | Output JSON | Notes |
|---|---|---|---|
| Regression | 1 float tensor `[N]` or `[N, 1]` | `{"prediction": <f64>}` | Non-finite predictions (`NaN`, `±inf`) fail with `Error::Runtime`. |
| Binary classification | 2 tensors: labels `[N]` (`int64` or `string`) and probabilities `[N, 2]` (float) | `{"prediction": <label>, "probability": <f64>}` | `probability` is `p[1]` (class index 1). `prediction` preserves label type (number for `int64`, string for `string`). If the scores node is known not to emit probabilities (an `ai.onnx.ml` classifier with `post_transform` `NONE` and, for tree ensembles, negative weights; linear and SVM classifiers with `NONE`), `probability` is replaced by `"scores": [<f64>, ...]` in every row; this is decided once at load. |
| Multiclass classification | 2 tensors: labels `[N]` (`int64` or `string`) and probabilities `[N, C]` (`C > 2`, float) | `{"prediction": <label>, "probabilities": {<class_str>: <f64>, ...}}` | `probabilities` is an object keyed by the string form of each class label, matching `SmartcorePredictor`. As in the binary case, a scores node known not to emit probabilities gets `"scores": [<f64>, ...]` instead. |

`N` is the batch dimension and `C` must be a fixed number `>= 2`. Any other output layout (other
ranks or shapes, `ZipMap` sequence-of-maps outputs, more than 2 outputs) fails at `load` with
`Error::Runtime`; a graph with a `ZipMap` node gets the hint to export with `zipmap=False`.
The class labels and the probabilities-or-scores decision come from the node producing the scores
output, looking through the `Identity`/`Cast` nodes skl2onnx adds after a classifier.

### Supported operators

- **Standard ONNX (`ai.onnx`):** all operators supported by `tract-onnx` `0.23`.
- **Traditional ML (`ai.onnx.ml`):** `LinearRegressor`, `LinearClassifier`,
  `TreeEnsembleRegressor`, `TreeEnsembleClassifier`, `Normalizer`, and `CategoryMapper`.

### Limitations and security

- **`zipmap=False` is mandatory for classifiers:** `skl2onnx` appends a `ZipMap` operator by default
  for scikit-learn classifiers, producing a sequence of maps instead of a float tensor. Export with
  `options={"zipmap": False}` (or `{id(model): {"zipmap": False}}`) so probabilities are emitted as
  a 2-D float tensor `[N, C]`.
- **Multiple named tensor inputs are not supported:** `OnnxPredictor` requires a single 2-D `[N, F]`
  feature tensor (the layout produced by `skl2onnx`). Multi-input ONNX graphs are deferred beyond
  v0.2.
- **Tree ensembles and float precision:** scikit-learn trains and predicts trees on `f32` inputs, and
  ONNX tree thresholds are `f32`. Exported with `FloatTensorType`, scikit-learn, onnxruntime and
  `OnnxPredictor` give the same predictions (regressors within `1e-5`). Exported with
  `DoubleTensorType`, `OnnxPredictor` casts inputs to `f32` and so still follows scikit-learn, but
  onnxruntime compares the `f64` value with the `f32` threshold and can take another branch near a
  threshold. Export tree models with `FloatTensorType`; rounding the data does not help. Random
  forest classifiers can also return a different label than scikit-learn on an exact tie
  (`p ≈ 0.5`), because the votes are summed in `f32` instead of `f64`.
- **Tree ensemble attributes:** `TreeEnsembleRegressor` takes `aggregate_function` `SUM` or
  `AVERAGE` only (`MIN`/`MAX` are rejected) and `post_transform` `NONE`. A binary
  `TreeEnsembleClassifier` (one score per row, as `skl2onnx` writes it) matches onnxruntime for
  `NONE` (random forests; with negative leaf weights the score is a margin, reported as `scores`
  rather than `probability`) and `LOGISTIC` with negative leaf weights (gradient boosting). `SOFTMAX`,
  and `LOGISTIC` with only non-negative leaf weights, are rejected at `load`: onnxruntime's labels
  disagree with its own probabilities there.
- **Security (`tract` is not a sandbox):** `onnx` does not execute arbitrary code on load
  (`executes_code() == false`, so `mallops serve` allows it without `--trust-unsafe-flavors`), **but
  `tract` is not a security sandbox**. Before building tree operators, `OnnxPredictor` validates
  every ensemble (dense node IDs `0..k` per tree, strictly increasing acyclic child indices,
  in-bounds `feature_id < F` and class/target indices, `n_targets == 1`, finite weights, thresholds,
  and base values, `BRANCH_GTE` rejected), and wraps both loading and inference in `catch_unwind`.
  Even with these safeguards, treat untrusted `.onnx` artifacts with caution.

---

## `ExternalPythonPredictor`

<!-- md:feature predict-external -->

Serves models through an external Python worker process speaking NDJSON
protocol v1 over stdin/stdout.

- **Flavors:** `sklearn-pickle`
- **`executes_code()`:** `true` (unpickling arbitrary models executes arbitrary code; requires
  explicit `--trust-unsafe-flavors` opt-in)

### Command and configuration

- **Default command:** runs the embedded reference worker (`worker.py`) directly with Python:
  - Unix: `["python3", "-c", "<worker.py>"]`
  - Windows: `["python", "-c", "<worker.py>"]`
- **`with_command(Vec<String>)`:** overrides worker command arguments (executed directly, never through a shell).
- **`with_timeout(Duration)`:** sets per-request and handshake timeout (default: 30 seconds).

### Model file selection

During `load`, `ExternalPythonPredictor` locates the model file inside `payload_dir`:

1. Uses `payload_dir/model.pkl` if it exists.
2. If `model.pkl` is absent, searches `payload_dir` for regular files (subdirectories are ignored).
   If there is **exactly one** regular file (e.g. `model.joblib`), it is selected.
3. If `payload_dir` has 0 files or more than 1 file without `model.pkl`, loading fails with `Error::Runtime`.

### Worker environment and directory hygiene

The worker child process is spawned with an isolated environment and working directory:

- **Working directory:** set to `payload_dir` (resolved via `std::path::absolute` without UNC `\\?\` prefix
  on Windows to avoid Python import path confusion).
- **Environment isolation:** host environment is completely cleared (`env_clear`). The worker inherits only:
  - `PATH` (plus `SYSTEMROOT` on Windows).
  - `MALLOPS_MODEL_FILE`: absolute path to the resolved model file.
  - `MALLOPS_FEATURES`: JSON array string of feature names extracted in order from
    `artifact.manifest().io_schema.input` (plain strings or `{ "name", "type" }` objects; omitted if
    empty or absent). Above 100 KiB `load` fails with a clear `Error::Runtime` (Linux caps one
    environment string at 128 KiB).
- **`sys.path` hygiene:** on startup, `worker.py` purges `''` (the cwd) and the absolute payload path from
  `sys.path` before any other imports. This prevents untrusted payload files from shadowing standard Python
  modules (such as a malicious `json.py` or `pickle.py`).
- **Stream separation:** `worker.py` immediately redirects `sys.stdout = sys.stderr`. All user/model print
  statements go to stderr, keeping stdout clean for the NDJSON protocol.
- **Stderr ring buffer:** an asynchronous background task drains the worker's stderr, keeping the most recent
  **4 KiB** (`STDERR_TAIL`). If the worker crashes or closes its pipes, the task drains stderr for up to
  1 second (`STDERR_DRAIN`), and the tail is included in `Error::Runtime`.
- **Protocol line limit:** protocol lines are bounded by **64 MiB** (`MAX_LINE = 64 << 20`). Exceeding this
  limit triggers a protocol violation error.

### NDJSON Protocol v1

Communication occurs over standard streams with one UTF-8 JSON object per line (`\n` terminated):

#### 1. Handshake

Upon loading the model into memory, the worker writes:

```json
{"v": 1, "type": "ready"}
```

The host must receive this within the configured timeout (default 30 s).

#### 2. Single prediction (`predict`)

**Host request:**

```json
{"id": 0, "type": "predict", "input": {"age": 42.0, "plan_a": 1.0}}
```

**Worker success response:**

```json
{"id": 0, "ok": true, "output": {"prediction": 1, "probability": 0.875}}
```

#### 3. Batch prediction (`predict_batch`)

**Host request:**

```json
{"id": 1, "type": "predict_batch", "inputs": [{"age": 25.0, "plan_a": 0.0}, {"age": 50.0, "plan_a": 1.0}]}
```

**Worker success response:**

```json
{"id": 1, "ok": true, "outputs": [{"prediction": 0, "probability": 0.12}, {"prediction": 1, "probability": 0.91}]}
```

#### 4. Error response

If a prediction fails (e.g. missing features or invalid input):

**Worker error response:**

```json
{"id": 2, "ok": false, "error": "ValueError: missing features ['plan_a']"}
```

The host maps this to `Error::Runtime("worker error: ValueError: missing features ['plan_a']")`. **A single failed request does not crash or terminate the worker.**

#### Input & output representations

- **Inputs:** `worker.py` accepts either an object `{"feature": value}` (ordered using `MALLOPS_FEATURES` or
  the model's `feature_names_in_`) or a list of values already in column order.
- **Outputs:** `{"prediction": <val>}`. If the model provides `predict_proba` and has exactly two classes
  (`len(classes_) == 2`), `"probability": <p>` is included — the probability of the greater class
  (`classes[1]` in sorted ascending order, matching scikit-learn's `classes_[1]` and
  `SmartcorePredictor`). Consumers such as [`std/evaluate.classification`](evaluate.md) rely on this
  contract to compute `roc_auc` (using `1 - p` when `with.positive` is `classes[0]`).
- NumPy scalars and arrays are automatically converted to standard JSON primitives via `.tolist()` / `.item()`.

### Lifecycle, failure recovery, and process management

- **Serialized requests:** inference requests are serialized through an asynchronous `Mutex`.
- **Failure recovery:** if a request times out, receives an invalid reply, finds the worker dead, or if the
  request future is cancelled/dropped mid-flight, the worker process is killed (`kill_on_drop(true)`). The
  worker slot is vacated.
- **Automatic restart:** on the subsequent request, a fresh worker child process is spawned automatically. The
  failed request itself is not retried.
- **Drop cleanup:** dropping `LoadedPredictor` drops the active worker child process, killing it immediately.
- **Platform note (Windows):** process termination on drop or crash terminates only the direct child process.
  There is no process-group kill on Windows, so Python workers must not spawn detached subprocesses.

---

## Errors reference

| Situation | Error variant | Behavior / Message format |
|---|---|---|
| Registering predictor declaring no flavors | `Error::Validation` | `"predictor declares no flavors"` (registry unchanged) |
| Duplicate flavor in `register` | `Error::Validation` | `"duplicate predictor flavor `<flavor>`"` (registry unchanged) |
| Standard predictor registered twice | `Error::Validation` | `"duplicate predictor flavor `<flavor>`"` |
| Unknown flavor requested in `get` | `Error::Config` | `"no predictor for flavor `<flavor>`"` |
| Code-executing flavor without trust opt-in | `Error::Config` | `"flavor `<flavor>` executes code from the artifact; pass --trust-unsafe-flavors to serve it"` |
| Manifest kind is not `model` | `Error::Config` | `"expected a model artifact, got \`<kind>\`"` |
| Manifest format is not `json` (`SmartcorePredictor`) | `Error::Config` | `"expected model format \`json\`, got \`<format>\`"` |
| Missing manifest flavor (`SmartcorePredictor`) | `Error::Config` | `"model artifact manifest is missing \`flavor\`"` |
| Unsupported manifest flavor | `Error::Config` | `"unsupported smartcore flavor \`<flavor>\`"` / `"unsupported flavor <flavor:?>"` (external, missing flavor included: `None`) |
| Missing or invalid `model.json` / `model.pkl` | `Error::Runtime` | `<path>: <io error>` or `"invalid model.json: <serde error>"` |
| Unsupported `model.json` schema version | `Error::Runtime` | `"unsupported model schema version <v>, expected 1"` / `"expected 1 or 2"` / `"expected 2"` |
| Smartcore `framework_version` mismatch | `Error::Runtime` | `"model was trained with smartcore <v>, this build serves 0.7"` |
| Algorithm / flavor mismatch | `Error::Runtime` | `"manifest flavor \`<flavor>\` does not match model algorithm \`<alg>\`"` |
| Empty or duplicate `features` in `model.json` | `Error::Runtime` | `"model \`features\` list must not be empty"` / `"duplicate feature \`<f>\` in model payload"` |
| Empty, missing, or forbidden `target` in `model.json` | `Error::Runtime` | `"model \`target\` must not be empty"` / `"model is missing \`target\`"` / `"clustering model must not specify \`target\`"` |
| Structural validation failure on native `model.json` (cyclic tree, out-of-bounds feature/child/class index, mismatched dimensions) | `Error::Runtime` | descriptive message naming the invalid field or node |
| Native smartcore panic during prediction | `Error::Runtime` | `"smartcore panicked while predicting: malformed model"` / `"k-means predict panicked"` |
| Coefficient length mismatch | `Error::Runtime` | `"model has <N> coefficients for <M> features"` / `"model class <c> has <N> coefficients for <M> features"` |
| Non-finite intercept, coefficients, or threshold | `Error::Runtime` | `"model \`intercept\` must be finite"` / `"model \`intercepts\` must all be finite"` / `"model \`coefficients\` must all be finite"` / `"model \`coefficients_by_class\` must all be finite"` / `"logistic_regression \`threshold\` must be finite"` |
| Logistic model with invalid class count or duplicates | `Error::Runtime` | `"logistic_regression model requires exactly 2 classes, got <N>"` / `"multiclass logistic_regression model requires at least 3 classes, got <N>"` / duplicate classes |
| Linear model specifying classes or threshold | `Error::Runtime` | `"<alg> model must not specify \`<field>\`"` |
| Input missing expected features or extra keys | `Error::Runtime` | `"missing feature \`<name>\`"` / `"unexpected feature \`<name>\`"` |
| Input feature value is not finite number or bool | `Error::Runtime` | `"feature \`<name>\` must be a finite number or boolean"` |
| Non-JSON input passed to smartcore/onnx/external | `Error::Runtime` | `"predictor expects a JSON object of feature values"` (non-object JSON) / `"predictor expects JSON input"` (bytes) / `"sklearn-pickle takes JSON input, got bytes"` |
| Missing or empty `io_schema.input` (`OnnxPredictor`) | `Error::Runtime` | descriptive message requiring non-empty `io_schema.input` feature names |
| Malformed `io_schema.input` (not a list, or an element without a name) | `Error::Runtime` | `"io_schema.input must be a list of names or {"name", "type"}"` / `"io_schema.input element <i> has no name"` |
| Feature value too large for an `f32` ONNX input | `Error::Runtime` | `"onnx: a feature value overflows f32"` |
| `MALLOPS_FEATURES` above 100 KiB (`ExternalPythonPredictor`) | `Error::Runtime` | `"io_schema.input is too large for MALLOPS_FEATURES (<n> bytes, limit 102400)"`, before the worker is spawned |
| Ambiguous payload directory in onnx/external predictor | `Error::Runtime` | `"<dir>: expected model.onnx or exactly one file, found <N> files"` / `"<dir>: expected model.pkl or exactly one file, found <N> files"` |
| Invalid ONNX graph input/output (input count != 1, non-2-D shape, unsupported dtype, feature count mismatch, `ZipMap` / unsupported outputs) | `Error::Runtime` | descriptive message (suggests `zipmap=False` for sequence/map classifier outputs) |
| Corrupt `.onnx` payload, invalid tree ensemble, or `tract` panic | `Error::Runtime` | descriptive message naming the parse, validation, or runtime failure (never panics) |
| Worker handshake timed out | `Error::Runtime` | `"worker handshake timed out after <duration>"` |
| Request timed out | `Error::Runtime` | `"timed out after <duration>"` (worker killed, restarts on next request) |
| Worker crashed or closed pipes | `Error::Runtime` | `"worker exited unexpectedly; stderr: <tail>"` |
| Worker returned error reply (`ok: false`) | `Error::Runtime` | `"worker error: <error message>"` (worker stays alive) |
| Protocol line exceeds 64 MiB limit | `Error::Runtime` | `"worker line longer than 67108864 bytes"` |
