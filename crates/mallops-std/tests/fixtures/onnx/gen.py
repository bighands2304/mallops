#!/usr/bin/env python3
"""Deterministically generate small ONNX fixture models and onnxruntime reference outputs."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import DoubleTensorType, FloatTensorType
from sklearn.ensemble import (
    GradientBoostingClassifier,
    GradientBoostingRegressor,
    RandomForestClassifier,
    RandomForestRegressor,
)
from sklearn.linear_model import LinearRegression

SEED = 42
FEATURES = ["temp", "pressure", "humidity", "wind"]
OUT_DIR = Path(__file__).resolve().parent

ELEM_TYPE_NAME = {
    v: k.lower()
    for k, v in onnx.TensorProto.DataType.items()
}


def tensor_info(value_info: onnx.ValueInfoProto) -> dict:
    tt = value_info.type.tensor_type
    shape: list[int | str | None] = []
    if tt.HasField("shape"):
        for dim in tt.shape.dim:
            if dim.HasField("dim_value"):
                shape.append(int(dim.dim_value))
            elif dim.HasField("dim_param"):
                shape.append(dim.dim_param)
            else:
                shape.append(None)
    return {
        "name": value_info.name,
        "dtype": ELEM_TYPE_NAME.get(tt.elem_type, f"unknown({tt.elem_type})"),
        "shape": shape,
    }


def export_and_eval(
    filename: str,
    model: object,
    initial_type: object,
    x_eval: np.ndarray,
    options: dict | None = None,
    final_types: list | None = None,
) -> dict:
    onnx_model = convert_sklearn(
        model,
        name=Path(filename).stem,
        initial_types=[("features", initial_type)],
        options=options,
        final_types=final_types,
    )
    # skl2onnx builds opset_import from an unordered set (and may repeat the default domain).
    opsets = sorted({(op.domain, op.version) for op in onnx_model.opset_import})
    del onnx_model.opset_import[:]
    for domain, version in opsets:
        entry = onnx_model.opset_import.add()
        entry.domain = domain
        entry.version = version
    onnx.checker.check_model(onnx_model)
    path = OUT_DIR / filename
    path.write_bytes(onnx_model.SerializeToString())

    sess = ort.InferenceSession(str(path), providers=["CPUExecutionProvider"])
    input_name = sess.get_inputs()[0].name
    raw_outputs = sess.run(None, {input_name: x_eval})
    ort_outputs = {
        out.name: arr.tolist()
        for out, arr in zip(sess.get_outputs(), raw_outputs)
    }

    graph = onnx_model.graph
    return {
        "file": filename,
        "size_bytes": path.stat().st_size,
        "ir_version": int(onnx_model.ir_version),
        "opsets": [
            {"domain": op.domain or "ai.onnx", "version": int(op.version)}
            for op in onnx_model.opset_import
        ],
        "operators": [
            {"domain": n.domain or "ai.onnx", "op_type": n.op_type}
            for n in graph.node
        ],
        "inputs": [tensor_info(v) for v in graph.input],
        "outputs": [tensor_info(v) for v in graph.output],
        "rows": x_eval.tolist(),
        "outputs_ort": ort_outputs,
    }


def main() -> None:
    rng = np.random.default_rng(SEED)
    n_train = 80
    n_eval = 6

    x_train = rng.normal(loc=0.0, scale=1.0, size=(n_train, len(FEATURES)))
    weights = np.array([2.5, -1.2, 0.8, 0.4])
    noise = rng.normal(loc=0.0, scale=0.1, size=n_train)
    y_reg = x_train @ weights + 1.5 + 0.5 * (x_train[:, 0] > 0.0) + noise
    y_cls = (y_reg > np.median(y_reg)).astype(np.int64)

    x_eval_f64 = np.round(rng.normal(loc=0.0, scale=1.5, size=(n_eval, len(FEATURES))), 4)
    x_eval_f32 = x_eval_f64.astype(np.float32)

    linear = LinearRegression().fit(x_train, y_reg)
    gbr = GradientBoostingRegressor(
        n_estimators=5,
        max_depth=2,
        learning_rate=0.2,
        random_state=SEED,
    ).fit(x_train, y_reg)
    gbc = GradientBoostingClassifier(
        n_estimators=5,
        max_depth=2,
        learning_rate=0.2,
        random_state=SEED,
    ).fit(x_train, y_cls)

    # Three-class target (int and string labels) by tertiles of the regression target.
    y_multi = np.digitize(y_reg, np.quantile(y_reg, [1 / 3, 2 / 3])).astype(np.int64)
    y_str = np.array(["low", "mid", "high"])[y_multi]
    forest = {"n_estimators": 3, "max_depth": 3, "random_state": SEED}
    rf_bin = RandomForestClassifier(**forest).fit(x_train, y_cls)
    rf_reg = RandomForestRegressor(**forest).fit(x_train, y_reg)
    rf_multi = RandomForestClassifier(**forest).fit(x_train, y_multi)
    rf_str = RandomForestClassifier(**forest).fit(x_train, y_str)

    f32_type = FloatTensorType([None, len(FEATURES)])
    f64_type = DoubleTensorType([None, len(FEATURES)])
    no_zipmap = {"zipmap": False}
    gbc_opts = {id(gbc): no_zipmap}

    models = {
        "linear": export_and_eval("linear.onnx", linear, f32_type, x_eval_f32),
        "linear_f64": export_and_eval("linear_f64.onnx", linear, f64_type, x_eval_f64),
        "gbr": export_and_eval("gbr.onnx", gbr, f32_type, x_eval_f32),
        "gbr_f64": export_and_eval(
            "gbr_f64.onnx",
            gbr,
            f64_type,
            x_eval_f64,
            final_types=[("variable", FloatTensorType([None, 1]))],
        ),
        "gbc": export_and_eval("gbc.onnx", gbc, f32_type, x_eval_f32, options=gbc_opts),
        "rf_bin": export_and_eval(
            "rf_bin.onnx", rf_bin, f32_type, x_eval_f32, options={id(rf_bin): no_zipmap}
        ),
        "rf_reg": export_and_eval("rf_reg.onnx", rf_reg, f32_type, x_eval_f32),
        "rf_multi": export_and_eval(
            "rf_multi.onnx", rf_multi, f32_type, x_eval_f32, options={id(rf_multi): no_zipmap}
        ),
        "rf_str": export_and_eval(
            "rf_str.onnx", rf_str, f32_type, x_eval_f32, options={id(rf_str): no_zipmap}
        ),
    }

    expected = {
        "seed": SEED,
        "features": FEATURES,
        "models": models,
    }
    (OUT_DIR / "expected.json").write_text(
        json.dumps(expected, indent=2) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
