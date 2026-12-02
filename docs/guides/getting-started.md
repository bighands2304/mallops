# Getting started

This guide walks through the end-to-end customer churn example in `examples/churn/`:

1. Validate the pipeline definition without executing any code (`mallops validate`).
2. Run the batch DAG and observe content-addressed caching on re-run (`mallops run`).
3. Serve the produced model package over HTTP (`mallops serve`).

Both a **pure Rust** variant (`mallops.smartcore.yaml`, zero Python) and a **Python** variant (`mallops.yaml`, scikit-learn via `std/external`) share the same dataset and 8-block DAG.

## Prerequisites

- The `mallops` CLI installed (see [Installation](installation.md)).
- A clone of the repository containing `examples/churn/`.
- For the Python variant only: Python 3.13 with `venv` and `pip`.

## The churn pipeline

| Node | Block | Role |
|---|---|---|
| `raw` | `std/ingest.csv` | Loads `data/customers.csv` (400 labelled rows). |
| `holdout` | `std/ingest.csv` | Loads `data/holdout.csv` (50 unlabelled rows for batch scoring). |
| `validate` | `std/validate.tabular` | Checks column schema, row count, uniqueness, value ranges, nulls, and allowed values. |
| `features` | `std/preprocess.tabular` | Selects feature columns, splits train/test (`seed: 42`), standard-scales numeric features, and one-hot encodes `contract`. |
| `model` | `std/train.smartcore` or `std/external` | Trains a logistic regression classifier. |
| `eval` | `std/evaluate.classification` | Evaluates on `features.test` and enforces an `f1 >= 0.65` quality gate. |
| `package` | `std/package` | Bundles the model, fitted preprocessing transform, and metrics into a self-contained `package` artifact. |
| `score` | `std/predict.batch` | Runs batch inference on `holdout.dataset`, keeping `customer_id`. |

### Why `serve:` sits outside `blocks:`

At the bottom of both pipeline files you will see:

```yaml
serve: { package: package.package }
```

`serve:` is a **top-level section outside `blocks:`** ([ADR-0007 D5](../adr/0007-core-contracts-revision.md)). A long-running HTTP server cannot be a node in a finite batch DAG:

- `mallops run` executes the batch DAG to completion, stores content-addressed artifacts, and updates `runs/latest.json` only when every node succeeds (if the `eval` gate skips `package`, `runs/latest.json` stays on the previous accepted package).
- `mallops serve` is a separate long-running command that reads `serve.package` from `runs/latest.json` (or accepts an explicit `PACKAGE_ID`) and serves HTTP inference until `Ctrl-C` or `SIGTERM`. On Unix, `kill -HUP <pid>` reloads `runs/latest.json` and hot-swaps the active package without dropping in-flight requests.

Placing a `serve` entry under `blocks:` is rejected by `mallops validate`.

## 1. Pure Rust variant (`smartcore-logistic`)

Start with the pure Rust pipeline — no Python environment is required:

```bash
cd examples/churn
```

### Validate

```bash
mallops validate -f mallops.smartcore.yaml
```

```text
ok: churn-smartcore (8 blocks)
```

`mallops validate` (like `mallops graph`) parses YAML, checks block specs, ports, types, and `with:` configs, and **never** executes user code, spawns external processes, or creates the artifact store directory.

### Run the pipeline

```bash
mallops run -f mallops.smartcore.yaml
```

```text
holdout succeeded 54ms
raw succeeded 56ms
validate succeeded 28ms
features succeeded 47ms
model succeeded 24ms
eval succeeded 16ms
package succeeded 31ms
score succeeded 21ms
run 01M8V4W5FC7P0MNSAF300WHHHM: 8 executed, 0 cached, 0 failed, 0 skipped, 0 cancelled
```

Every block's output is stored as an immutable, BLAKE3 content-addressed artifact under `.mallops/smartcore/`.

### Re-run and observe cache hits

Run the exact same command a second time:

```bash
mallops run -f mallops.smartcore.yaml
```

```text
holdout succeeded (cached) 0ms
raw succeeded (cached) 0ms
validate succeeded (cached) 0ms
features succeeded (cached) 0ms
model succeeded (cached) 0ms
eval succeeded (cached) 0ms
package succeeded (cached) 0ms
score succeeded (cached) 0ms
run 01M8V4W5R40TYWCBDSCSKQFV7B: 0 executed, 8 cached, 0 failed, 0 skipped, 0 cancelled
```

Because inputs, block versions, and configuration are unchanged, all 8 blocks hit the cache (`0 executed, 8 cached`). Pass `--no-cache` to force re-execution.

### Serve the packaged model

```bash
mallops serve -f mallops.smartcore.yaml
```

```text
serving 7ed1b5d700ffcc64649ee1e1fe38137ea31328b8a1ebf28b8230ae56df1b46eb on http://127.0.0.1:8080
```

In another terminal, query `/health` and `/predict`:

```bash
curl -s http://127.0.0.1:8080/health
```

```json
{"flavor":"smartcore-logistic","package":"7ed1b5d700ffcc64649ee1e1fe38137ea31328b8a1ebf28b8230ae56df1b46eb","status":"ok"}
```

```bash
curl -s -H 'Content-Type: application/json' \
  -d '{"tenure_months":3,"monthly_charges":89.5,"support_calls":4,"contract":"month"}' \
  http://127.0.0.1:8080/predict
```

```json
{"prediction":1,"probability":0.9375885533112376}
```

The package bundles the fitted preprocessing transform (`std/preprocess.tabular`), so `/predict` accepts raw feature columns (`tenure_months`, `monthly_charges`, `support_calls`, `contract`) and applies scaling and one-hot encoding automatically. Stop the server with `Ctrl-C`.

## 2. Python variant (`sklearn-pickle`) and `--trust-unsafe-flavors`

The Python variant (`mallops.yaml`, the default `-f` file) replaces only `model` with `std/external` running `train.py` (`scikit-learn`), producing a `sklearn-pickle` model artifact stored in `.mallops/python/`.

Both `std/external` and the `sklearn-pickle` predictor clear the child environment except `PATH` (and `SYSTEMROOT` on Windows) and resolve `python3` from `PATH`. Create and activate a Python 3.13 virtual environment **before** running `mallops`:

```bash
cd examples/churn
python3.13 -m venv .venv
source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt && pip check

mallops validate
mallops run
```

Now try serving without `--trust-unsafe-flavors`:

```bash
mallops serve
```

`mallops serve` refuses to load the package and exits with an error:

```text
error: config error: flavor `sklearn-pickle` executes code from the artifact; pass --trust-unsafe-flavors to serve it
```

### Why `smartcore-logistic` and `sklearn-pickle` differ

Model formats that deserialize arbitrary code (`pickle`, `joblib`, `sklearn-pickle`, `torchscript`) declare `executes_code() = true` in the [Predictor contract](../reference/predictor.md):

| Flavor | Deserialization | `mallops serve` default |
|---|---|---|
| `smartcore-logistic` (and all `smartcore-*`) | Pure data weights (`executes_code = false`) | Allowed without flags |
| `sklearn-pickle` | Executes Python `pickle` opcodes (`executes_code = true`) | Refused unless `--trust-unsafe-flavors` is passed |

Only pass `--trust-unsafe-flavors` for model packages you trained or explicitly trust:

```bash
mallops serve --trust-unsafe-flavors
```

Once running, `/health` and `/predict` accept the exact same requests as the pure Rust variant.

> **Windows:** `python3` is often unavailable on Windows. Activate `.venv\Scripts\activate` and change `command` in `mallops.yaml` from `["python3", "./train.py"]` to `["python", "./train.py"]` (the `sklearn-pickle` predictor already invokes `python` on Windows).

## Next steps

- [`mallops serve` reference](../reference/serve.md) — CLI flags, bearer authentication (`--auth-token-secret`), `SIGHUP` hot-swaps, and production reverse-proxy guidance.
- [`std/train.smartcore` reference](../reference/train-smartcore.md) — supported pure-Rust algorithms and hyperparameter search.
- [`std/external` reference](../reference/external.md) — running external scripts in any language.
- [Trust model (SPEC §4.1)](../SPEC.md#41-trust-model) — full security boundaries for `mallops.yaml`, flavors, secrets, and stores.
