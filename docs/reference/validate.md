# `std/validate.tabular`

<!-- md:feature validate -->

Checks a dataset before it reaches training: columns and types, row count, nulls, ranges, allowed values, uniqueness.
If a check fails it stops the run (or skips what follows), and writes a report of every check.

```yaml
validate:
  use: std/validate.tabular
  in: { data: raw.dataset }
  with:
    schema:
      - { name: age, type: int64 }
      - { name: plan, type: string }
      - { name: signed_up, type: timestamp }
    allow_extra_columns: false
    min_rows: 100
    checks:
      age: { min: 18, max: 120, max_null_fraction: 0.05 }
      plan: { allowed: [free, pro, enterprise] }
      customer_id: { unique: true }
      signed_up: { min: "2020-01-01T00:00:00Z" }
    on_fail: fail
```

| Port | Kind | |
|---|---|---|
| `data` (in) | dataset | |
| `data` (out) | dataset | the same data, passed through: wire the next block to `validate.data` |
| `report` (out) | metrics | `report.json` |

Version `0.2.0` <!-- md:changed 0.2.0 --> (was `0.1.0`: integer bounds are now compared exactly and timestamp bounds were
added, so v0.1 cache entries are recomputed once).

## `with:`

| Field | Default | Description |
|---|---|---|
| `schema` | none | expected columns and types (`bool`, `int64`, `float64`, `string`, `date32`, `timestamp`) |
| `allow_extra_columns` | `true` | `false` also fails on columns not in `schema` |
| `min_rows` | none | at least this many rows |
| `checks` | none | per-column checks, below |
| `on_fail` | `fail` | `fail`: the run fails. `skip`: the blocks that need `validate.data` are skipped and the run exits `0` |

| Check | Columns | Passes when |
|---|---|---|
| `max_null_fraction` | any | the share of nulls is at most this (0 to 1) |
| `min`, `max` | numbers; timestamps <!-- md:since 0.2.0 --> as RFC 3339 text | every value is within the bounds (inclusive) |
| `allowed` | `string`, `int64`, `bool` | every value is in the list |
| `unique` | any | no value repeats |

Nulls count only for `max_null_fraction`. `NaN` always fails `min` and `max`. All checks run, even after a failure.
A missing column or a wrong type is a **failed check**, not an error: it goes in the report like the others.

## The report

```json
{
  "v": 1,
  "passed": false,
  "checks": [
    { "check": "schema", "passed": false,
      "observed": { "missing": ["plan"], "mismatched": [{ "column": "age", "found": "float64" }], "extra": [] },
      "expected": [{ "name": "age", "type": "int64" }, { "name": "plan", "type": "string" }] },
    { "check": "min_rows", "passed": true, "observed": 250, "expected": 100 },
    { "check": "min", "column": "age", "passed": false, "observed": 12, "expected": 18 },
    { "check": "allowed", "column": "plan", "passed": false,
      "observed": { "count": 2, "examples": ["legacy", "trial"] }, "expected": ["free", "pro", "enterprise"] }
  ]
}
```

Order: `schema`, `min_rows`, then the columns alphabetically. `allowed` and `unique` show up to 5 offending values.
With `on_fail: fail` the error names the failed checks (e.g. `checks.age.min`) without showing data values.

## Notes

- The whole dataset is loaded in memory.
- Configuration mistakes (`min > max`, a fraction outside 0–1, an empty `checks.<column>`, `allow_extra_columns: false`
  without `schema`) are reported by `mallops validate`.
- A skipped or failed validation is not cached.
