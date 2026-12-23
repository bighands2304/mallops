# `std/package`

<!-- md:feature package -->

Bundles the trained model with its preprocessing, metrics and input profile into one self-contained **package**: what
[`mallops serve`](serve.md), [`std/predict.batch`](predict-batch.md) and the [model registry](models.md) use.

```yaml
package:
  use: std/package
  in:
    model: model.model
    preprocess: features.transform   # optional
    metrics: eval.metrics            # optional
    profile: inputs.profile          # optional
```

No `with:` settings. Output: `package`, a folder artifact.

- **Include `preprocess`** so the package accepts raw data: the server and batch predictions apply the same
  preprocessing as training.
- **Include `metrics`** to stop at a failed quality gate: if `eval.metrics` records a failed gate, `std/package` is
  skipped and the previously served package stays. It is also needed by [`gate.baseline`](evaluate.md#compare-with-production).
- **Include `profile`**, from [`std/monitor.profile`](profile.md), to keep the expected ranges of the input columns
  with the model. <!-- md:since 0.3.0 --> An older mallops rejects a package that has one.
- The model must have a flavor.
- If the model expects columns that the preprocessing does not produce (or with another type), the block fails now
  instead of at serving time.

## Contents

```text
package.json
model/        the model files
transform/    the preprocessing (if any)
metrics/      the metrics (if any)
profile/      profile.json, the input profile (if any)
```

`package.json` records the flavor, the input and output columns, and the id and manifest of each part, so the package
works even after the original artifacts are deleted:

```json
{
  "schema_version": 1,
  "flavor": "smartcore-logistic",
  "io_schema": {
    "input": [{ "name": "age", "type": "int64" }],
    "output": [{ "name": "churned", "type": "bool" }]
  },
  "model": { "path": "model", "id": "<artifact-id>", "manifest": { "...": "..." } },
  "transform": { "path": "transform", "id": "<artifact-id>", "manifest": { "...": "..." } },
  "metrics": { "path": "metrics", "id": "<artifact-id>", "manifest": { "...": "..." } },
  "profile": { "path": "profile", "id": "<artifact-id>", "manifest": { "...": "..." } }
}
```

The input columns are the raw columns of the preprocessing, without the target.

## Loading a package from Rust

```rust
let pkg = mallops_std::Package::load(store.as_ref(), &package_id, &dest_dir).await?;
let predictor = registry.get(pkg.flavor(), trust_unsafe_flavors)?;   // the trust decision is yours
let model = predictor.load(pkg.model(), &pkg.model_dir()).await?;
```

`Package::load` checks the package's integrity (any modified file is detected) and its structure before returning.
It does **not** decide whether a code-executing flavor may be loaded: that is the caller's choice, through
`PredictorRegistry::get` (see [predictors](predictor.md)).

Not available yet: recording Python dependencies in the package, building an OCI image (planned for v0.5), signing (planned for v0.3).
