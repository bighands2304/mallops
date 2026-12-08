# Housing Price ONNX Example

End-to-end regression pipeline that trains a scikit-learn `GradientBoostingRegressor` in Python via
`std/external`, exports it to ONNX (`flavor: onnx`) with `skl2onnx`, and evaluates and serves the
packaged model in pure Rust using `OnnxPredictor` (`tract`) — **no Python at serve time** and **no
`--trust-unsafe-flavors` flag**.

## Pipeline

| Node | Block | What it does |
|---|---|---|
| `raw` | `std/ingest.csv` | Loads `data/houses.csv` (120 rows: `sqft`, `bedrooms`, `age_years`, `neighborhood`, `price_k`). |
| `features` | `std/preprocess.tabular` | Splits train/test (`seed: 42`), standard-scales numeric features, and one-hot encodes `neighborhood`. |
| `model` | `std/external` | Runs `train.py` to fit a `GradientBoostingRegressor` and export `out/model.onnx` (`flavor: onnx`, `FloatTensorType`). |
| `eval` | `std/evaluate.regression` | Evaluates the ONNX model in-process via `tract` on `features.test` and enforces an `r2 >= 0.75` gate. |
| `package` | `std/package` | Bundles `model.onnx`, the fitted preprocessing transform, and metrics into a deployable package. |

Tree models are exported with `FloatTensorType`: predictions then match scikit-learn (see the
[reference](../../docs/reference/predictor.md#onnxpredictor)).

`serve:` sits at the top level outside `blocks:` and points at `package.package`.

## Run

`std/external` (`train.py`) clears the child environment except `PATH` (and `SYSTEMROOT` on Windows)
and resolves `python3` from `PATH`. Create and activate a Python 3.13 virtual environment **before**
running `mallops run`:

```bash
cd examples/onnx
python3.13 -m venv .venv
source .venv/bin/activate
pip install --no-deps --only-binary=:all: -r requirements.txt && pip check

mallops validate
mallops run
```

A second `mallops run` hits the cache for all 5 blocks (`0 executed, 5 cached`).

> **Windows:** Activate the venv (`.venv\Scripts\activate`) and change `command` in `mallops.yaml`
> from `["python3", "./train.py"]` to `["python", "./train.py"]`.

## Serve (pure Rust, no Python needed)

`onnx` needs no `--trust-unsafe-flavors` and no Python environment ([details](../../docs/reference/predictor.md#onnxpredictor)):

```bash
mallops serve
```

Query the HTTP server on the default address (`127.0.0.1:8080`):

```bash
curl -s http://127.0.0.1:8080/health

curl -s -H 'Content-Type: application/json' \
  -d '{"sqft":1850.0,"bedrooms":3,"age_years":12,"neighborhood":"suburb"}' \
  http://127.0.0.1:8080/predict
```
