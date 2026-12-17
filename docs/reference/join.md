---
since: 0.2.0
---

# `std/join`

<!-- md:feature join -->

Joins two tabular datasets on key columns, so features that live in several sources (sensor
readings, weather per site and timestamp, static device metadata) are assembled natively instead
of in a [`std/external`](external.md) script. Behind the optional `join` Cargo feature of
`mallops-std` (not in `default`, no new crate dependency; enabled in `mallops-cli`).
See [SPEC FR-PRE-5](../SPEC.md#33-preprocessing-data-features).

```yaml
blocks:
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
      on: [{ left: device_id, right: id }]
      validate: many_to_one
```

A complete three-source chain is in `examples/join/`.

## Configuration (`with:`)

Unknown fields are rejected (`deny_unknown_fields`). `validate_config` uses the same parser as
`run`, so `mallops validate` catches configuration errors before execution.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `on` | non-empty list | required | Key columns. Each item is a column name present in both datasets, or a `{ left, right }` pair when the names differ; the two styles can be mixed. Duplicate keys (per side) are rejected. |
| `how` | `inner` \| `left` | `inner` | `inner` keeps matched rows only; `left` also keeps unmatched `left` rows, with `null` in the `right` columns. |
| `suffix` | string or `null` | `_right` | Appended to a non-key `right` column whose name already exists in `left`. `null` or `""` means no suffix. |
| `validate` | `one_to_one` \| `many_to_one` | none | Fails the run on duplicate keys (see below). |

Validation rules (`validate_config`):

- `on` is required and non-empty; an item that is neither a name nor `{ left, right }` is rejected.
- Duplicate key names within `on` (per side) are rejected.
- Strings containing `${secret:` anywhere in the config are rejected (as in
  [`std/validate.tabular`](validate.md)).

## Ports

`version: "0.1.0"`, `Stage::Preprocess`:

- **Block ID:** `std/join`
- **Inputs:**
  - `left` (required): `kind: dataset`, `format: parquet`.
  - `right` (required): `kind: dataset`, `format: parquet`.
- **Output:**
  - `data`: `kind: dataset`, `format: parquet`.

## Semantics

- **Algorithm:** in-memory hash join. For each `left` row, in order, the matching `right` rows are
  emitted in `right` order.
- **Row order is deterministic:** `left` order, then `right` order for many-to-many matches, so the
  output has a stable `ArtifactId` and the block is cacheable.
- **Columns:** all `left` columns in their order, then the non-key `right` columns in their order.
  `right` key columns are dropped (with `{ left, right }` pairs of different names, the `left` name
  is kept). `right` columns are nullable.
- **Name clashes:** a non-key `right` column whose name exists in `left` becomes `<name><suffix>`.
  With no suffix, or if the suffixed name still collides, the run fails with `Error::Config`
  naming the column (this needs the schemas, so it is detected at run time).
- **Key types:** `int64`, `string`, `bool`, `date32` and `timestamp` (UTC milliseconds). Both sides
  must have the same type: use an explicit `schema` in the ingest blocks so keys do not depend on
  inference. A different type on the two sides, or an unsupported one (e.g. `float64`), fails with
  `Error::Runtime` naming the column.
- **Null keys never match** (SQL semantics): a row with a `null` in any key column matches nothing.
  With `how: left` it is kept with `null` right columns; with `inner` it is dropped.
- **`validate`:**
  - `many_to_one`: fails with `Error::Runtime` (column and value) when a key is duplicated in
    `right`. Use it when `right` is a lookup table: it prevents a silent row explosion.
  - `one_to_one`: additionally fails on duplicate keys in `left`.
  - Rows with null keys are ignored by the check (they never match).
- **Empty result:** zero output rows is not an error; the Parquet file keeps the schema.
- **Cancellation:** checked between fetches, every 64Ki rows while building and probing, and per batch on read/write.
- **Metadata:** the output manifest carries no metadata from the inputs.

## Cache

`CachePolicy::Deterministic { extra_hash: None }`. Same input artifacts, config, node `seed:` and
block version hit the cache; changing join semantics requires bumping `BlockSpec.version`.

## Errors

| Situation | Error |
|---|---|
| Unknown field, missing or empty `on`, malformed `on` item, duplicate keys in `on`, `${secret:` in config | `Error::Config` (in `mallops validate`, aggregated under `blocks.<id>.with`) |
| Output column name clash with no `suffix` (or still colliding after it) | `Error::Config` (at run time) |
| Key column missing, key types differing between sides, unsupported key type | `Error::Runtime` (names side and column) |
| `validate` violated (duplicate key) | `Error::Runtime` (column and value) |
| `left` or `right` with more than `u32::MAX` rows | `Error::Runtime` |
| Unreadable input Parquet, cancellation | `Error::Runtime`, `Error::Cancelled` |

## Known limitations

- **In-memory:** both inputs are loaded into memory; out-of-core joins are planned
  ([SPEC NFR-8](../SPEC.md#4-non-functional-requirements)).
- **Many-to-many multiplies rows (no output-row cap):** every `left` row is paired with every
  matching `right` row and there is no hard limit on output rows, so unintended duplicate keys on
  both sides can exhaust memory instead of failing early. Set `validate: many_to_one` (or
  `one_to_one`) to reject duplicate keys before materializing the output.
- **No `right`/`outer` joins and no as-of (nearest-time) joins.**
