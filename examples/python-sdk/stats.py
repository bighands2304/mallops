"""Reads the CSV dataset and writes summary statistics as a metrics artifact."""

from __future__ import annotations

import csv
import json

import mallops.external as m


@m.block
def main(ctx: m.Context) -> dict[str, m.Output]:
    """Writes the row count and the mean of y as out/metrics/metrics.json."""
    with open(ctx.inputs["data"].path / "data.csv", encoding="utf-8", newline="") as f:
        ys = [float(r["y"]) for r in csv.DictReader(f)]
    if not ys:
        raise m.Skip("empty dataset")
    out = ctx.out("metrics")
    (out / "metrics.json").write_text(
        json.dumps({"rows": len(ys), "mean_y": sum(ys) / len(ys)}), encoding="utf-8"
    )
    return {"metrics": m.Output(out, kind="metrics", format="json")}


if __name__ == "__main__":
    main()
