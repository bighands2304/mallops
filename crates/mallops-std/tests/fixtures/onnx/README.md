Deterministic ONNX test fixtures for the `onnx` predictor (issue #78).

Regenerate with Python 3.12:
```sh
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python gen.py
```

Models (inputs `temp, pressure, humidity, wind`; classifiers exported with `zipmap=False`): `linear` / `linear_f64`
(LinearRegression, f32 / f64 input), `gbr` / `gbr_f64` (GradientBoostingRegressor, SUM), `gbc` (binary GradientBoostingClassifier),
`rf_bin`, `rf_reg` (AVERAGE), `rf_multi` (3 int classes), `rf_str` (3 string classes). `expected.json` holds graph inputs/outputs,
the evaluation rows and the onnxruntime outputs.
