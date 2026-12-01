"""Generate the synthetic churn dataset (stdlib only, fixed seed).

Run from this directory: python3 generate.py
Writes customers.csv (with `churned`) and holdout.csv (without it).
Floats are always written with two non-zero decimals so that the CSV type
inference gives Float64 in both files.
"""

import math
import random

rng = random.Random(20260101)


def row(i):
    contract = "month" if rng.random() < 0.6 else "year"
    tenure = rng.randint(1, 72)
    charges = rng.uniform(20, 110)
    cents = round(charges * 100)
    if cents % 100 == 0:  # keep a non-zero fractional part
        cents += 7
    calls = min(8, int(rng.expovariate(0.6)))
    z = (
        -0.4
        - 0.045 * (tenure - 30)
        + 0.03 * (charges - 65)
        + 0.45 * (calls - 1.5)
        + (0.9 if contract == "month" else -0.9)
        + rng.gauss(0, 0.8)
    )
    churned = int(rng.random() < 1 / (1 + math.exp(-z)))
    return f"C{i:04d}", tenure, f"{cents / 100:.2f}", calls, contract, churned


def write(path, rows, with_target):
    with open(path, "w", newline="") as f:
        head = "customer_id,tenure_months,monthly_charges,support_calls,contract"
        f.write(head + (",churned\n" if with_target else "\n"))
        for r in rows:
            f.write(",".join(map(str, r if with_target else r[:-1])) + "\n")


train = [row(i) for i in range(1, 401)]
hold = [row(i) for i in range(401, 451)]
write("customers.csv", train, True)
write("holdout.csv", hold, False)
print("churn rate:", sum(r[-1] for r in train) / len(train))
