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

Not available yet: recording Python dependencies in the package, building an OCI image (planned for v0.5).

`Package::load` does not check signatures: `serve` does, when asked to (see [Signing](#signing)).

## Signing

<!-- md:since 0.3.0 -->

Sign a package, then tell the server to accept only signed ones:

```bash
# once: create a key pair
openssl genpkey -algorithm ed25519 -out signing.pem
openssl pkey -in signing.pem -pubout -out signing.pub.pem

# after each training
mallops run
MALLOPS_SECRET_SIGNING_KEY="$(cat signing.pem)" mallops sign --key-secret SIGNING_KEY

# on the server
mallops serve --require-signature signing.pub.pem
```

!!! note "macOS"
    `/usr/bin/openssl` is LibreSSL and may not support ed25519. Use OpenSSL, for example
    `$(brew --prefix openssl)/bin/openssl` from Homebrew.

Keep `signing.pem` secret; the server only needs `signing.pub.pem`.

| Command or flag | Meaning |
|---|---|
| `mallops sign [PACKAGE] --key-secret NAME` | sign a package with the private key (PEM, PKCS#8) in `MALLOPS_SECRET_NAME`. `PACKAGE` is chosen as for [`mallops serve`](serve.md): nothing, `model:<name>@<version\|stage>` or an id |
| `--require-signature FILE` | on [`mallops serve`](serve.md) and [`mallops-edge serve`](edge.md): load only packages signed by one of the public keys in `FILE` |

- `mallops sign` checks that the package is intact and prints what it signs: the reference, the id, the flavor and the key id.
  Only packages can be signed.
- **Sign right after `mallops run`**, before you copy or share the store: signing vouches for what is in the store
  at that moment.
- `FILE` holds one or more ed25519 public keys (`PUBLIC KEY` sections). An empty file, another kind of key or another
  kind of section stops the server at startup.
- The signature is checked before the package is loaded, also on reload.
- Signatures are kept in the store, in `signatures/<id>/` of its metadata. Copy them with the package.

### Rotate keys

1. Create the new key pair and add the new public key to `FILE` (`cat new.pub.pem >> signing.pub.pem`). Restart the
   server: a package signed by either key is accepted.
2. Sign the packages you still serve with the new key.
3. Remove the old public key from `FILE` and restart the server.

What a signature does not protect against: see [Security](../security.md#signed-packages).
