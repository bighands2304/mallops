# Customer Churn Example

End-to-end tabular classification pipeline in two variants sharing the same dataset (`data/customers.csv` and `data/holdout.csv`) and DAG — only the `model` block, `name`, and `store.path` differ:

- **Pure Rust** (`mallops.smartcore.yaml`): zero Python, trains a logistic regression model with `std/train.smartcore` (`smartcore-logistic`, store `.mallops/smartcore`).
- **Python** (`mallops.yaml`): runs `train.py` (scikit-learn) via `std/external` (`sklearn-pickle`, store `.mallops/python`).

## Pipeline

| Node | Block | What it does |
|---|---|---|
| `raw` | `std/ingest.csv` | Loads `data/customers.csv` (400 labelled rows). |
| `holdout` | `std/ingest.csv` | Loads `data/holdout.csv` (50 unlabelled rows for batch scoring). |
| `validate` | `std/validate.tabular` | Checks column schema, row count, uniqueness, ranges, nulls, and allowed values. |
| `features` | `std/preprocess.tabular` | Selects feature columns (dropping `customer_id`), splits train/test (`seed: 42`), standard-scales numeric features, and one-hot encodes `contract`. |
| `model` | `std/train.smartcore` or `std/external` | Trains a logistic regression classifier. |
| `eval` | `std/evaluate.classification` | Computes classification metrics on `features.test` and enforces an `f1 >= 0.65` gate (`on_fail: skip`). |
| `package` | `std/package` | Bundles the model, fitted preprocessing transform, and metrics into a deployable package (skipped if the gate fails). |
| `score` | `std/predict.batch` | Runs batch inference on `holdout.dataset` using the package, keeping `customer_id`. |

`serve:` sits at the top level outside `blocks:` and points at `package.package`.

## Run the pure Rust variant

No Python installation is required:

```bash
cd examples/churn
mallops validate -f mallops.smartcore.yaml
mallops run -f mallops.smartcore.yaml
mallops serve -f mallops.smartcore.yaml
```

A second `mallops run -f mallops.smartcore.yaml` hits the cache for all 8 blocks (`0 executed, 8 cached`).

## Run the Python variant

Both `std/external` (`train.py`) and the `sklearn-pickle` predictor clear the child environment except `PATH` (and `SYSTEMROOT` on Windows) and resolve `python3` from `PATH`. Create and activate a Python 3.13 virtual environment **before** running `mallops run` or `mallops serve` (otherwise `python3` resolves to the system interpreter without `scikit-learn`):

```bash
cd examples/churn
python3.13 -m venv .venv
source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt && pip check

mallops validate
mallops run
mallops serve --trust-unsafe-flavors
```

> **Windows:** `python3` is often unavailable on Windows. Activate the venv (`.venv\Scripts\activate`) and change `command` in `mallops.yaml` from `["python3", "./train.py"]` to `["python", "./train.py"]` (the `sklearn-pickle` predictor already invokes `python` on Windows).

### Security note (`--trust-unsafe-flavors`)

Python `pickle` files execute arbitrary code when deserialized (see [ADR-0007 D7](../../docs/adr/0007-core-contracts-revision.md)). Because of this, `mallops serve` refuses `sklearn-pickle` packages by default and exits with an error unless `--trust-unsafe-flavors` is explicitly passed. Only use `--trust-unsafe-flavors` with model packages you trained or trust. `mallops run` treats `mallops.yaml` as trusted code: it executes `train.py` and unpickles the model in `eval` and `score`. Only run pipelines and stores you trust (SPEC §4.1). The `smartcore-logistic` variant stores plain model weights and never requires this flag.

## Query the HTTP server

With either variant running on the default address (`127.0.0.1:8080`):

```bash
curl -s http://127.0.0.1:8080/health

curl -s -H 'Content-Type: application/json' \
  -d '{"tenure_months":3,"monthly_charges":89.5,"support_calls":4,"contract":"month"}' \
  http://127.0.0.1:8080/predict
```
