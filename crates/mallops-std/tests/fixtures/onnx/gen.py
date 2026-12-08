#!/usr/bin/env python3
"""Deterministically generate small ONNX fixture models and onnxruntime reference outputs."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
from onnx import TensorProto as T
from onnx import helper as h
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


def save(filename: str, onnx_model: onnx.ModelProto) -> Path:
    onnx.checker.check_model(onnx_model)
    path = OUT_DIR / filename
    path.write_bytes(onnx_model.SerializeToString())
    return path


def class_labels(graph: onnx.GraphProto) -> list | None:
    """`classlabels_*` of the graph's classifier node: the order of the probability columns."""
    for node in graph.node:
        for a in node.attribute:
            if a.name in ("classlabels_int64s", "classlabels_ints"):
                return list(a.ints)
            if a.name == "classlabels_strings":
                return [s.decode() for s in a.strings]
    return None


def save_and_eval(filename: str, onnx_model: onnx.ModelProto, x_eval: np.ndarray) -> dict:
    path = save(filename, onnx_model)
    sess = ort.InferenceSession(str(path), providers=["CPUExecutionProvider"])
    input_name = sess.get_inputs()[0].name
    raw_outputs = sess.run(None, {input_name: x_eval})
    ort_outputs = {
        out.name: arr.tolist()
        for out, arr in zip(sess.get_outputs(), raw_outputs)
    }

    graph = onnx_model.graph
    case = {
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
    classes = class_labels(graph)
    if classes is not None:
        case["classes"] = classes
    return case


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
    return save_and_eval(filename, onnx_model, x_eval)


def hand_model(name: str, nodes: list, outputs: list, initializers: tuple = ()) -> onnx.ModelProto:
    """A hand-built graph over the `features` input [N, 4] f32."""
    graph = h.make_graph(
        nodes,
        name,
        [h.make_tensor_value_info("features", T.FLOAT, [None, len(FEATURES)])],
        outputs,
        initializer=list(initializers),
    )
    return h.make_model(
        graph,
        opset_imports=[h.make_opsetid("", 17), h.make_opsetid("ai.onnx.ml", 1)],
        ir_version=10,
    )


def label_and_proba(c: int | None = 2) -> list:
    return [
        h.make_tensor_value_info("label", T.INT64, [None]),
        h.make_tensor_value_info("probabilities", T.FLOAT, [None, c]),
    ]


def binary_classifier(name: str, weights: list, base: list | None, post: str) -> onnx.ModelProto:
    """One tree on `temp <= 0` in skl2onnx's binary layout (every leaf adds to class 0)."""
    attrs = {
        "nodes_treeids": [0, 0, 0],
        "nodes_nodeids": [0, 1, 2],
        "nodes_featureids": [0, 0, 0],
        "nodes_modes": ["BRANCH_LEQ", "LEAF", "LEAF"],
        "nodes_values": [0.0, 0.0, 0.0],
        "nodes_truenodeids": [1, 0, 0],
        "nodes_falsenodeids": [2, 0, 0],
        "class_treeids": [0, 0],
        "class_nodeids": [1, 2],
        "class_ids": [0, 0],
        "class_weights": weights,
        "classlabels_int64s": [0, 1],
        "post_transform": post,
    }
    if base is not None:
        attrs["base_values"] = base
    node = h.make_node(
        "TreeEnsembleClassifier",
        ["features"],
        ["label", "probabilities"],
        domain="ai.onnx.ml",
        **attrs,
    )
    return hand_model(name, [node], label_and_proba())


def average_forest(rf_reg: onnx.ModelProto, n_trees: int) -> onnx.ModelProto:
    """`rf_reg` with AVERAGE instead of skl2onnx's SUM of pre-divided leaf weights: same outputs."""
    model = onnx.ModelProto()
    model.CopyFrom(rf_reg)
    node = next(n for n in model.graph.node if n.op_type == "TreeEnsembleRegressor")
    weights = next(a for a in node.attribute if a.name == "target_weights")
    weights.floats[:] = [w * n_trees for w in weights.floats]
    for a in list(node.attribute):
        if a.name == "aggregate_function":
            node.attribute.remove(a)
    node.attribute.append(h.make_attribute("aggregate_function", "AVERAGE"))
    model.graph.name = "rf_avg"
    return model


def linear_classifier() -> onnx.ModelProto:
    """Three classes with unsorted int labels (`classlabels_ints`, not `_int64s`)."""
    node = h.make_node(
        "LinearClassifier",
        ["features"],
        ["label", "probabilities"],
        domain="ai.onnx.ml",
        coefficients=[1.0, -0.5, 0.2, 0.0, -1.0, 0.3, 0.0, 0.4, 0.1, 0.1, -0.6, -0.2],
        intercepts=[0.1, -0.2, 0.0],
        classlabels_ints=[30, 2, 10],
        post_transform="SOFTMAX",
    )
    return hand_model("linear_cls", [node], label_and_proba(3))


def shape_models() -> dict[str, onnx.ModelProto]:
    """Graphs whose output shapes the predictor must accept (`ok`) or reject at load."""
    x = "features"
    axes = lambda name, v: h.make_tensor(name, T.INT64, [len(v)], v)  # noqa: E731
    var = lambda shape: [h.make_tensor_value_info("variable", T.FLOAT, shape)]  # noqa: E731
    argmax = h.make_node("ArgMax", [x], ["label"], axis=1, keepdims=0)
    proba = lambda node, c: hand_model("s", [argmax, node], label_and_proba(c))  # noqa: E731
    sliced = lambda end: proba(  # noqa: E731
        h.make_node("Slice", [x, "zero", "end", "one"], ["probabilities"]), end
    )
    slice_inits = lambda end: (axes("zero", [0]), axes("end", [end]), axes("one", [1]))  # noqa: E731
    models = {
        "shape_reg_sum": hand_model(
            "s",
            [h.make_node("ReduceSum", [x, "ax"], ["variable"], keepdims=0)],
            var([None]),
            (axes("ax", [1]),),
        ),
        "shape_reg_wide": hand_model("s", [h.make_node("Abs", [x], ["variable"])], var([None, 4])),
        "shape_reg_rank3": hand_model(
            "s",
            [h.make_node("Unsqueeze", [x, "ax"], ["variable"])],
            var([None, 4, 1]),
            (axes("ax", [2]),),
        ),
        "shape_reg_rows": hand_model(
            "s",
            [h.make_node("ReduceSum", [x, "ax"], ["variable"], keepdims=0)],
            var([4]),
            (axes("ax", [0]),),
        ),
        "shape_reg_scalar": hand_model(
            "s", [h.make_node("ReduceSum", [x], ["variable"], keepdims=0)], var([])
        ),
        "shape_cls_ok": proba(h.make_node("Sigmoid", [x], ["probabilities"]), 4),
        "shape_cls_label2d": hand_model(
            "s",
            [
                h.make_node("ArgMax", [x], ["label"], axis=1, keepdims=1),
                h.make_node("Sigmoid", [x], ["probabilities"]),
            ],
            [
                h.make_tensor_value_info("label", T.INT64, [None, 1]),
                h.make_tensor_value_info("probabilities", T.FLOAT, [None, 4]),
            ],
        ),
        "shape_cls_c1": sliced(1),
        "shape_cls_c0": sliced(0),
        "shape_cls_rank3": hand_model(
            "s",
            [argmax, h.make_node("Unsqueeze", [x, "ax"], ["probabilities"])],
            [
                h.make_tensor_value_info("label", T.INT64, [None]),
                h.make_tensor_value_info("probabilities", T.FLOAT, [None, 4, 1]),
            ],
            (axes("ax", [2]),),
        ),
        "shape_cls_sym": proba(
            h.make_node("MatMul", [x, "xt"], ["probabilities"]), None
        ),
    }
    models["shape_cls_c1"].graph.initializer.extend(slice_inits(1))
    models["shape_cls_c0"].graph.initializer.extend(slice_inits(0))
    models["shape_cls_sym"].graph.node.insert(
        0, h.make_node("Transpose", [x], ["xt"], perm=[1, 0])
    )
    return models


def zipmap_classifier() -> onnx.ModelProto:
    """A classifier exported with skl2onnx's default zipmap=True: probabilities as a ZipMap."""
    node = h.make_node(
        "ZipMap", ["features"], ["probabilities"], domain="ai.onnx.ml", classlabels_int64s=[0, 1, 2, 3]
    )
    seq = h.make_sequence_type_proto(h.make_map_type_proto(T.INT64, h.make_tensor_type_proto(T.FLOAT, [])))
    return hand_model("zipmap", [node], [h.make_value_info("probabilities", seq)])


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
    # Hand-built models (onnx.helper), outputs still from onnxruntime.
    rf_reg_onnx = onnx.load(OUT_DIR / "rf_reg.onnx")
    hand = {
        "rf_avg": average_forest(rf_reg_onnx, forest["n_estimators"]),
        "linear_cls": linear_classifier(),
        # Binary score corner cases: onnxruntime labels LOGISTIC over non-negative weights by
        # raw > 0.5 against the sigmoid, and skips SOFTMAX on one score (both rejected by the
        # predictor); NONE over mixed weights gives [-raw, raw] (replicated).
        "bin_logistic_pos": binary_classifier("bin_logistic_pos", [0.7, 1.5], [-0.5], "LOGISTIC"),
        "bin_none_neg": binary_classifier("bin_none_neg", [-0.3, 0.4], [0.1], "NONE"),
        "bin_softmax": binary_classifier("bin_softmax", [-0.3, 0.4], None, "SOFTMAX"),
    }
    shapes = shape_models()
    for name in ["shape_reg_sum", "shape_cls_ok"]:
        hand[name] = shapes.pop(name)
    for name, model in hand.items():
        models[name] = save_and_eval(f"{name}.onnx", model, x_eval_f32)
    # Rejected at load: saved only.
    shapes["zipmap"] = zipmap_classifier()
    for name, model in shapes.items():
        save(f"{name}.onnx", model)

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
