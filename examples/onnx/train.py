#!/usr/bin/env python3
"""Train a scikit-learn GradientBoostingRegressor and export it to ONNX.

Implements the mallops `std/external` v1 contract (docs/reference/external.md).
Reads the Parquet features produced by `std/preprocess.tabular`, fits a
GradientBoostingRegressor, exports `out/model.onnx` with `skl2onnx`
(`FloatTensorType`), and forwards `io_schema` with `flavor: onnx` so mallops
evaluates and serves the model in pure Rust via `OnnxPredictor` (`tract`)
without `--trust-unsafe-flavors`.
"""

import json
import sys
from pathlib import Path

import numpy as np
import onnx
import pyarrow.parquet as pq
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType
from sklearn.ensemble import GradientBoostingRegressor


def load_contract(filename: str) -> dict:
    data = json.loads(Path(filename).read_text(encoding="utf-8"))
    if data.get("protocol_version") != 1:
        sys.exit(f"{filename}: unsupported protocol_version {data.get('protocol_version')!r}")
    return data


def main() -> None:
    inp = load_contract("inputs.json")["inputs"]["train"]
    load_contract("config.json")

    io = inp["manifest"]["io_schema"]
    feature_names = [col["name"] for col in io["features"]]
    target_name = io["target"]["name"]

    table = pq.read_table(inp["path"])
    X = np.column_stack([table.column(name).to_numpy() for name in feature_names]).astype(
        np.float32
    )
    y = table.column(target_name).to_numpy().astype(np.float64)

    model = GradientBoostingRegressor(
        n_estimators=50,
        max_depth=3,
        learning_rate=0.1,
        random_state=42,
    ).fit(X, y)

    onnx_model = convert_sklearn(
        model,
        name="housing_gbr",
        initial_types=[("features", FloatTensorType([None, len(feature_names)]))],
    )
    # Canonicalize opset_import order for deterministic output bytes.
    opsets = sorted({(op.domain, op.version) for op in onnx_model.opset_import})
    del onnx_model.opset_import[:]
    for domain, version in opsets:
        entry = onnx_model.opset_import.add()
        entry.domain = domain
        entry.version = version
    onnx.checker.check_model(onnx_model)

    out_dir = Path("out")
    out_dir.mkdir(exist_ok=True)
    (out_dir / "model.onnx").write_bytes(onnx_model.SerializeToString())

    outputs = {
        "protocol_version": 1,
        "status": "produced",
        "outputs": {
            "model": {
                "path": "out/model.onnx",
                "kind": "model",
                "format": "onnx",
                "flavor": "onnx",
                "io_schema": {
                    "input": io["features"],
                    "output": [io["target"]],
                },
            }
        },
    }
    Path("outputs.json").write_text(json.dumps(outputs, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
