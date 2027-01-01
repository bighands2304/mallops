"""Two-phase feature preparation for hourly machine readings."""

from __future__ import annotations

import json
from typing import Any, Callable, Optional

import pyarrow as pa

import mallops.external as m

WINDOW = 3
MAX_HISTORY = 10
CODES_FILE = "codes.json"
DEFAULT_TEST_FRACTION = 0.25

FEATURE_SCHEMA = pa.schema(
    [
        ("kind_code", pa.int64()),
        ("temp", pa.float64()),
        ("temp_mean_3", pa.float64()),
        ("wear", pa.float64()),
    ]
)


def transform(
    row: dict[str, Any],
    memory: dict[str, dict[int, float]],
    codes: dict[str, int],
) -> Optional[dict[str, Any]]:
    """Encodes ``kind`` and computes the 3-hour rolling mean of ``temp`` per machine.

    Readings are stored by hour (at most ``MAX_HISTORY`` kept per machine), so a
    duplicate rewrites itself and produces the same answer, and a late reading is
    never counted twice. Returns ``None`` until ``WINDOW`` readings up to the row's
    hour are available.

    Args:
        row: Input reading with ``machine``, ``kind``, ``hour`` and ``temp``.
        memory: Per-machine map from ``hour`` to ``temp``, updated in place.
        codes: Learned ``kind`` to integer code mapping.

    Returns:
        Transformed feature dict, or ``None`` when not enough history exists yet.
    """
    machine = str(row["machine"])
    kind = str(row["kind"])
    hour = int(row["hour"])
    temp = float(row["temp"])

    hist = memory.setdefault(machine, {})
    hist[hour] = temp
    if len(hist) > MAX_HISTORY:
        for old_hour in sorted(hist)[:-MAX_HISTORY]:
            del hist[old_hour]

    up_to = [hist[h] for h in sorted(hist) if h <= hour]
    if len(up_to) < WINDOW:
        return None
    mean_temp = sum(up_to[-WINDOW:]) / WINDOW
    return {
        "kind_code": codes.get(kind, -1),
        "temp": temp,
        "temp_mean_3": mean_temp,
    }


def _to_table(rows: list[dict[str, Any]]) -> Any:
    return pa.Table.from_pylist(rows, schema=FEATURE_SCHEMA)


def build(ctx: m.Context) -> dict[str, m.Output]:
    """Splits readings by time, learns category codes on train only, and writes features."""
    raw = m.read_table(ctx.inputs["data"]).to_pylist()
    raw.sort(key=lambda r: (int(r["hour"]), str(r["machine"])))

    test_fraction = float(ctx.params.get("test_fraction", DEFAULT_TEST_FRACTION))
    hours = sorted({int(r["hour"]) for r in raw})
    split_idx = max(1, int(len(hours) * (1.0 - test_fraction)))
    cutoff = hours[min(split_idx, len(hours) - 1)]

    train_raw = [r for r in raw if int(r["hour"]) < cutoff]
    test_raw = [r for r in raw if int(r["hour"]) >= cutoff]

    codes = {kind: idx for idx, kind in enumerate(sorted({str(r["kind"]) for r in train_raw}))}
    (ctx.state / CODES_FILE).write_text(
        json.dumps(codes, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    memory: dict[str, dict[int, float]] = {}
    train_rows: list[dict[str, Any]] = []
    for row in train_raw:
        feat = transform(row, memory, codes)
        if feat is not None:
            train_rows.append({**feat, "wear": float(row["wear"])})

    test_rows: list[dict[str, Any]] = []
    for row in test_raw:
        feat = transform(row, memory, codes)
        if feat is not None:
            test_rows.append({**feat, "wear": float(row["wear"])})

    train_out = m.write_table(_to_table(train_rows), ctx.out("train"), kind="features")
    train_out.metadata = {"target": "wear"}
    test_out = m.write_table(_to_table(test_rows), ctx.out("test"), kind="features")
    test_out.metadata = {"target": "wear"}
    return {"train": train_out, "test": test_out}


def inference(ctx: m.Context) -> Callable[[list[dict[str, Any]]], list[Optional[dict[str, Any]]]]:
    """Loads learned category codes from ``ctx.state`` and transforms live batches."""
    codes: dict[str, int] = json.loads((ctx.state / CODES_FILE).read_text(encoding="utf-8"))
    memory: dict[str, dict[int, float]] = {}

    def predict(rows: list[dict[str, Any]]) -> list[Optional[dict[str, Any]]]:
        return [transform(row, memory, codes) for row in rows]

    return predict


if __name__ == "__main__":
    m.run(build=build, inference=inference)
