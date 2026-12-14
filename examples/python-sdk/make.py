"""Emits a small CSV dataset. Needs only the mallops SDK and the standard library."""

from __future__ import annotations

import mallops.external as m


@m.block
def main(ctx: m.Context) -> dict[str, m.Output]:
    """Writes `rows` rows of x, y = 2x as out/data/data.csv."""
    n = int(ctx.params.get("rows", 5))
    out = ctx.out("data")  # out/data, already created
    (out / "data.csv").write_text(
        "x,y\n" + "".join(f"{i},{2 * i}\n" for i in range(n)), encoding="utf-8"
    )
    return {"data": m.Output(out, kind="dataset", format="csv")}


if __name__ == "__main__":
    main()
