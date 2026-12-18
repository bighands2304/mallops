# Getting started

This guide uses the customer churn example in
[`examples/churn/`](https://github.com/bighands2304/mallops/blob/dev/examples/churn/README.md):
you will **validate**, **run** and **serve** a pipeline of eight blocks:

```mermaid
flowchart LR
    raw[ingest customers.csv] --> validate --> prep[preprocess + split] --> model[train] --> eval[evaluate: f1 ≥ 0.65]
    prep -->|test| eval
    model --> package
    prep -->|transform| package
    eval --> package
    holdout[ingest holdout.csv] --> score[batch scoring]
    package --> score
```

There are two variants of the same pipeline:

| File | Model | Needs Python |
|---|---|---|
| `mallops.smartcore.yaml` | smartcore logistic regression (pure Rust) | no |
| `mallops.yaml` | scikit-learn via [`std/external`](../reference/external.md) | yes, 3.13 |

**Prerequisites:** the `mallops` CLI ([Installation](installation.md)) and a clone of the repository.

## 1. Validate

```bash
cd examples/churn
mallops validate -f mallops.smartcore.yaml
# ok: churn-smartcore (8 blocks)
```

`validate` checks the YAML, the wiring between blocks and every block's `with:` settings, **without running anything**.

## 2. Run

```bash
mallops run -f mallops.smartcore.yaml
# holdout succeeded 54ms
# ...
# run 01M8V4W5FC7P0MNSAF300WHHHM: 8 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled
```

Every output is stored as an immutable artifact under `.mallops/smartcore/`. Run it again and nothing is recomputed:

```bash
mallops run -f mallops.smartcore.yaml
# run 01M8V4W5R40TYWCBDSCSKQFV7B: 0 executed, 8 cached, 0 failed, 0 skipped, 0 cancelled
```

Use `--no-cache` to force a full re-run.

## 3. Serve

The `serve:` section at the bottom of the file says which output to serve:

```yaml
serve: { package: package.package }
```

```bash
mallops serve -f mallops.smartcore.yaml
# serving 7ed1b5d7... on http://127.0.0.1:8080
```

In another terminal:

```bash
curl -s http://127.0.0.1:8080/health
# {"flavor":"smartcore-logistic","package":"7ed1b5d7...","status":"ok"}

curl -s -H 'Content-Type: application/json' \
  -d '{"tenure_months":3,"monthly_charges":89.5,"support_calls":4,"contract":"month"}' \
  http://127.0.0.1:8080/predict
# {"prediction":1,"probability":0.9375885533112376}
```

You send **raw** features: the package contains the fitted preprocessing, so scaling and encoding happen for you.
Stop the server with `Ctrl-C`.

!!! note "Why `serve:` is not a block"
    `mallops run` is a batch job that finishes; a server runs until stopped. So `run` produces the package and
    `serve` reads it from the last successful run. After a new run, `kill -HUP <pid>` makes a running server
    switch to the new package without dropping requests (Unix).

## The Python variant

`mallops.yaml` trains the model with a Python script instead. Activate a virtual environment first, because
both training and serving call `python3` from `PATH`:

```bash
cd examples/churn
python3.13 -m venv .venv && source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt && pip check

mallops validate && mallops run
mallops serve --trust-unsafe-flavors
```

Why the flag? Loading a pickle runs code from the file, so `mallops serve` refuses it unless you say you trust
the package. Pure-data formats like `smartcore-*` and ONNX need no flag. See [Security](../security.md#models-that-execute-code).

On Windows, activate with `.venv\Scripts\activate` and change `python3` to `python` in `mallops.yaml`.

## Next steps

- [Pipeline YAML](pipeline-yaml.md): how `mallops.yaml` is written.
- [`mallops serve`](../reference/serve.md): flags, authentication, hot swap.
- Other examples in [`examples/`](https://github.com/bighands2304/mallops/tree/dev/examples): time-series forecast, join, ONNX, Python SDK.
