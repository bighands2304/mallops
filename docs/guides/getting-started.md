# Getting started

This guide walks through the end-to-end customer churn example in [`examples/churn/`](https://github.com/bighands2304/mallops/blob/dev/examples/churn/README.md):

1. Validate the pipeline without executing code (`mallops validate`).
2. Run the batch DAG and observe content-addressed cache hits (`mallops run`).
3. Serve the packaged model over HTTP (`mallops serve`).

Both the **pure Rust** variant (`mallops.smartcore.yaml`, zero Python) and the **Python** variant (`mallops.yaml`, scikit-learn via `std/external`) share the same 8-block DAG: ingest `customers.csv` and `holdout.csv` → validate schema/ranges → preprocess & split → train (`model`) → evaluate (`f1 >= 0.65` quality gate) → package (`model` + preprocessing transform + metrics) and batch-score `holdout`. See [`examples/churn/README.md`](https://github.com/bighands2304/mallops/blob/dev/examples/churn/README.md) for the full node list.

Think of it as your first marshmallow skewer 🍡: eight blocks, wired together by their inputs, ready to toast.

## Prerequisites

- The `mallops` CLI installed ([Installation](installation.md)) and a clone of the repository.
- For the Python variant only: Python 3.13 with `venv` and `pip`.

## Why `serve:` sits outside `blocks:`

At the bottom of both pipeline files:

```yaml
serve: { package: package.package }
```

`serve:` is a **top-level section outside `blocks:`** ([ADR-0007 D5](../adr/0007-core-contracts-revision.md#d5-serve-outside-the-batch-dag)). A long-running HTTP server cannot be a node in a finite batch DAG:

- `mallops run` executes the batch DAG, commits content-addressed artifacts, and updates the store metadata key `runs/latest.json` (`.mallops/<store>/runs/latest.json`) only when every node succeeds.
- `mallops serve` reads `serve.package` from the store's `runs/latest.json` (or accepts a model registry reference `model:<name>@<version|stage>` or an explicit `PACKAGE_ID`) and serves HTTP inference until `Ctrl-C` or `SIGTERM`. On Unix, `kill -HUP <pid>` reloads `runs/latest.json` (or re-resolves `model:<name>@<version|stage>`) and hot-swaps the active package without dropping in-flight requests — unless an explicit `PACKAGE_ID` was passed on the CLI, in which case `SIGHUP` is ignored (see [`mallops serve` reference](../reference/serve.md#operational-notes-for-sighup)).

There is no `std/serve` block, and a custom block with `Stage::Serve` is rejected by `mallops validate`.

## 1. Pure Rust variant (`smartcore-logistic`)

No Python environment is required:

```bash
cd examples/churn
mallops validate -f mallops.smartcore.yaml
# ok: churn-smartcore (8 blocks)
```

`mallops validate` checks YAML, ports, types, and `with:` configs statically without executing code (see [Non-execution guarantee](../security.md#non-execution-guarantee-validate-and-graph)).

### Run and observe cache hits

```bash
mallops run -f mallops.smartcore.yaml
```

```text
holdout succeeded 54ms
...
score succeeded 21ms
run 01M8V4W5FC7P0MNSAF300WHHHM: 8 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled
```

Every output is stored as an immutable BLAKE3 content-addressed artifact under `.mallops/smartcore/`. Re-running the same command hits the cache for all 8 blocks (pass `--no-cache` to force re-execution):

```bash
mallops run -f mallops.smartcore.yaml
# holdout succeeded (cached) 0ms
# ...
# run 01M8V4W5R40TYWCBDSCSKQFV7B: 0 executed, 8 cached, 0 failed, 0 skipped, 0 cancelled
```

### Serve the packaged model

```bash
mallops serve -f mallops.smartcore.yaml
# serving 7ed1b5d700ffcc64649ee1e1fe38137ea31328b8a1ebf28b8230ae56df1b46eb on http://127.0.0.1:8080
```

In another terminal, query `/health` and `/predict`:

```bash
curl -s http://127.0.0.1:8080/health
# {"flavor":"smartcore-logistic","package":"7ed1b5d7...","status":"ok"}

curl -s -H 'Content-Type: application/json' \
  -d '{"tenure_months":3,"monthly_charges":89.5,"support_calls":4,"contract":"month"}' \
  http://127.0.0.1:8080/predict
# {"prediction":1,"probability":0.9375885533112376}
```

Because the package bundles the fitted preprocessing transform, `/predict` accepts raw features and applies scaling and one-hot encoding automatically. Stop the server with `Ctrl-C`.

## 2. Python variant (`sklearn-pickle`) and `--trust-unsafe-flavors`

`mallops.yaml` (the default `-f` file) swaps only `model` for `std/external` running `train.py`, storing artifacts under `.mallops/python/`. Both `std/external` and the `sklearn-pickle` predictor resolve `python3` from `PATH`, so activate a venv first:

```bash
cd examples/churn
python3.13 -m venv .venv
source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt && pip check

mallops validate && mallops run
```

Serving without `--trust-unsafe-flavors` is refused:

```bash
mallops serve
# error: config error: flavor `sklearn-pickle` executes code from the artifact; pass --trust-unsafe-flavors to serve it
```

### Why `smartcore-logistic` and `sklearn-pickle` differ

`smartcore-*` flavors deserialize pure data weights (`executes_code = false`) and serve without extra flags. Formats like `sklearn-pickle` execute arbitrary code on deserialization (`executes_code = true`), so `mallops serve` refuses them unless you explicitly opt in for trusted packages — see the [Predictor contract](../reference/predictor.md) and [Security and trust model](../security.md#model-flavors-and-trust-unsafe-flavors).

```bash
mallops serve --trust-unsafe-flavors
```

`/health` and `/predict` then accept the same requests as the pure Rust variant. (On Windows, activate `.venv\Scripts\activate` and change `python3` to `python` in `mallops.yaml`.)

## Next steps

- [`mallops serve` reference](../reference/serve.md) — CLI flags, bearer auth, `SIGHUP` hot-swaps, and reverse-proxy guidance.
- [`std/train.smartcore` reference](../reference/train-smartcore.md) and [`std/external` reference](../reference/external.md).
- [Security and trust model](../security.md) and [SPEC §4.1](../SPEC.md#41-trust-model).
