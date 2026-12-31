# `std/validate.tabular`

<!-- md:feature validate -->

Checks a dataset before it reaches training: columns and types, row count, nulls, ranges, allowed values, uniqueness.
If a check fails it stops the run (or skips what follows), and writes a report of every check.
The same rules can also check [live requests](#on-live-requests). <!-- md:since 0.3.0 -->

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
| `step` (out) <!-- md:since 0.3.0 --> | transform | the rules, for [live requests](#on-live-requests); only when every check passes |

Version `0.3.0` <!-- md:changed 0.3.0 --> adds the `step` output, so the block runs again once over older cache entries.
Since `0.2.0` <!-- md:changed 0.2.0 -->, integer bounds are compared exactly and timestamps can have bounds.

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

## On live requests

<!-- md:since 0.3.0 -->

Put the block in both [`build` and `inference`](../guides/pipeline-yaml.md#build-and-inference): the rules you wrote
once then check every request to [`mallops serve`](serve.md#inference-graph) and [`mallops-edge`](edge.md).

```yaml
build:                                   # training
  raw: {}
  validate: { data: raw.dataset }
  features: { data: validate.data }
  model: { train: features.train }
inference:                               # each request
  api: {}
  validate: { data: api.rows }
  features: { data: validate.rows }
  model: { data: features.rows }
  reply: { data: model.rows }
```

With `tenure_months: { min: 0, max_null_fraction: 0 }`, a second row with a negative value gets a `400`:

```json
{"error": "row 1 refused by `validate`: checks.tenure_months.min: check failed", "node": "validate", "index": 1}
```

| Field | Meaning |
|---|---|
| `error` | the row, the node, the rule and the column; never the value |
| `node` | the node that refused |
| `index` | the row in the request, from 0 |

One refused row refuses the whole request, and the rows that pass go on unchanged.

| Check | Live requests | `mallops run` |
|---|---|---|
| type of each column, as seen in the training data (also without `schema`) | yes | yes, for `schema` columns |
| `min`, `max`, `allowed` | yes | yes |
| `max_null_fraction: 0` | yes: no `null` allowed | yes |
| `allow_extra_columns: false` | yes | yes |
| `max_null_fraction` above 0 | no | yes |
| `unique`, `min_rows` | no | yes |
| `on_fail` | no: a refused row is always a `400` | yes |

- **A missing key is not a `null`.** The rules of a column apply only to the rows that have its key. To predict a row
  whose target is unknown, leave the target out: `"churned": null` is refused if the target does not allow nulls.
- **A missing column** that is needed later is refused by the node that uses it, e.g.
  ``row 1 refused by `features`: missing column 'x2'``.
- A column that nothing later needs, but that is in the request, is still checked.
- With `allow_extra_columns: false` the error is `schema: unexpected column`, without the name of the key.
- For `allowed` the message is `checks.<column>.allowed: 1 violating row(s)`.
- A `null` that the rules accept but the model does not is a `500`: use `max_null_fraction: 0` to make it a `400`.
- When a package goes into service, the log lists the rules that apply only in `mallops run`. If it cannot tell which
  columns are needed later, it also lists the columns whose absence is not checked.
- A column with live rules must have one of the types listed for `schema`, else `mallops run` fails.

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
