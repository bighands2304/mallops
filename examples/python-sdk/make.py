"""Emits a small CSV dataset. Needs only the mallops SDK and the standard library."""

import csv

import mallops as m


@m.block
def main(ctx):
    d = ctx.out("data")
    rows = ctx.params["rows"]
    with (d / "data.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id", "value"])
        for i in range(rows):
            w.writerow([i, i * i])
    return {"data": m.Output(d, kind="dataset", format="csv", metadata={"rows": rows})}


if __name__ == "__main__":
    main()
