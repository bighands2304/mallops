Deterministic ONNX test fixtures for the `onnx` predictor (issue #78).

Regenerate with Python 3.12:
```sh
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python gen.py
```

Models (inputs `temp, pressure, humidity, wind`; classifiers exported with `zipmap=False`): `linear` / `linear_f64`
(LinearRegression, f32 / f64 input), `gbr` / `gbr_f64` (GradientBoostingRegressor, SUM), `gbc` (binary GradientBoostingClassifier),
`rf_bin`, `rf_reg` (skl2onnx writes SUM of pre-divided weights), `rf_multi` (3 int classes), `rf_str` (3 string classes).

Hand-built with `onnx.helper`: `rf_avg` (`rf_reg` rewritten to AVERAGE), `linear_cls` (LinearClassifier, unsorted
`classlabels_ints`), `bin_none_neg` / `bin_logistic_pos` / `bin_softmax` (binary tree classifiers on onnxruntime's corner
cases; the last two are refused by the predictor), `shape_reg_sum` / `shape_cls_ok` (accepted output shapes).
`expected.json` holds, for all of these, graph inputs/outputs, class labels, the evaluation rows and the onnxruntime outputs.
`shape_*` (other) and `zipmap` have unsupported outputs and are only saved: the predictor must refuse them at load.
