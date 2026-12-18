---
since: 0.2.0
---

# `std/join`

<!-- md:feature join -->

Joins two datasets on key columns, like a SQL join: e.g. sensor readings + weather per site and time + device data.

```yaml
with_weather:
  use: std/join
  in: { left: readings.dataset, right: weather.dataset }
  with:
    on: [site, timestamp]
    how: left
with_devices:
  use: std/join
  in: { left: with_weather.data, right: devices.dataset }
  with:
    on: [{ left: device_id, right: id }]   # different names on the two sides
    validate: many_to_one
```

Complete example: [`examples/join/`](https://github.com/bighands2304/mallops/tree/dev/examples/join).
Inputs `left` and `right`, output `data` (all Parquet datasets).

## `with:`

| Field | Default | Description |
|---|---|---|
| `on` | required | key columns: a name present on both sides, or `{ left, right }` |
| `how` | `inner` | `inner`: only matching rows. `left`: every left row, with nulls when nothing matches |
| `suffix` | `_right` | added to a right column whose name already exists on the left |
| `validate` | none | `many_to_one`: fail if a key repeats on the right. `one_to_one`: also on the left |

## Result

- Rows: left order, then right order for multiple matches, so the result is the same at every run.
- Columns: all left columns, then the right ones except the keys.
- Keys can be `int64`, `string`, `bool`, `date32`, `timestamp`, with the same type on both sides. Set a `schema` in the
  ingest blocks so types do not depend on inference.
- A null key never matches anything.
- No matches is not an error: the result is empty.

!!! tip "Use `validate: many_to_one` for lookup tables"
    If a key accidentally repeats on both sides, a join multiplies rows and can run out of memory. `validate` stops
    the run on the first duplicate key instead.

Both datasets are loaded in memory. Not available: right and outer joins, nearest-time (as-of) joins.
