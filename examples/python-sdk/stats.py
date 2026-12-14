"""Reads the CSV dataset and writes summary statistics as a metrics artifact."""

import csv
import json

import mallops as m


@m.block
def main(ctx):
    with (ctx.inputs["data"].path / "data.csv").open(newline="", encoding="utf-8") as f:
        values = [float(r["value"]) for r in csv.DictReader(f)]
    d = ctx.out("metrics")
    stats = {"count": len(values), "mean": sum(values) / len(values), "max": max(values)}
    (d / "metrics.json").write_text(json.dumps(stats), encoding="utf-8")
    return {"metrics": m.Output(d, kind="metrics", format="json")}


if __name__ == "__main__":
    main()
