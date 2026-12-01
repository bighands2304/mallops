#!/usr/bin/env python3
"""Train a scikit-learn LogisticRegression model for the churn example.

Implements the mallops `std/external` v1 contract (docs/reference/external.md).
Reads the Parquet features produced by `std/preprocess.tabular`, fits a logistic
regression classifier, writes a standard pickle artifact (expected by the
`sklearn-pickle` predictor), and forwards `io_schema` from the input manifest.
"""

import json
import pickle
import sys
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
from sklearn.linear_model import LogisticRegression


def load(name: str) -> dict:
    doc = json.loads(Path(name).read_text(encoding="utf-8"))
    if doc.get("protocol_version") != 1:
        sys.exit(f"{name}: unsupported protocol_version {doc.get('protocol_version')!r}")
    return doc


def main() -> None:
    inp = load("inputs.json")["inputs"]["train"]
    config = load("config.json")

    io = inp["manifest"]["io_schema"]
    feature_names = [col["name"] for col in io["features"]]
    target_name = io["target"]["name"]

    parquet_files = sorted(Path(inp["path"]).glob("*.parquet"))
    if not parquet_files:
        sys.exit(f"no parquet files found in {inp['path']!r}")
    table = pq.read_table(parquet_files)

    X = np.column_stack([table.column(name).to_numpy() for name in feature_names])
    y = table.column(target_name).to_numpy()

    model = LogisticRegression(max_iter=1000).fit(X, y)

    out_dir = Path("out")
    out_dir.mkdir(exist_ok=True)
    model_path = out_dir / "model.pkl"
    with model_path.open("wb") as f:
        pickle.dump(model, f)

    outputs = {
        "protocol_version": 1,
        "status": "produced",
        "outputs": {
            "model": {
                "path": "out/model.pkl",
                "kind": "model",
                "format": "pickle",
                "flavor": config["flavor"],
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
