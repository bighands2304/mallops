Deterministic ONNX test fixtures for the `onnx` predictor (issue #78).

Regenerate with Python 3.12:
```sh
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python gen.py
```

`expected.json` holds, per model, the evaluation rows, class labels and onnxruntime outputs; model details are in `gen.py`.
