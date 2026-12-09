# `std/ingest.csv` and `std/ingest.parquet`

<!-- md:feature ingest -->

Local file ingestion blocks that read a CSV or Parquet file and emit a deterministic, uncompressed
Parquet `dataset` artifact (`data.parquet`). Both blocks are enabled by default in `mallops-std`
(features `ingest-csv` and `ingest-parquet`, grouped under `ingest`, and enabled in `mallops-cli`).
See [SPEC §3.1 Data ingestion](../SPEC.md#31-data-ingestion) and
[ADR-0002](../adr/0002-arrow-default-interchange.md).

## Examples

Ingesting a local CSV file with schema inference (as in `examples/churn/mallops.yaml`):

```yaml
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data/customers.csv
```

Ingesting a CSV file with explicit delimiter, header flag, and schema enforcement:

```yaml
blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data/customers.csv
      delimiter: ","
      has_header: true
      schema:
        - { name: customer_id, type: string }
        - { name: tenure_months, type: int64 }
        - { name: monthly_charges, type: float64 }
        - { name: support_calls, type: int64 }
        - { name: contract, type: string }
        - { name: churned, type: int64 }
```

Ingesting a local Parquet file with an optional schema check:

```yaml
blocks:
  raw:
    use: std/ingest.parquet
    with:
      path: data/customers.parquet
      schema:
        - { name: customer_id, type: string }
        - { name: tenure_months, type: int64 }
        - { name: monthly_charges, type: float64 }
        - { name: support_calls, type: int64 }
        - { name: contract, type: string }
        - { name: churned, type: int64 }
```

## Ports

Both blocks have `version: "0.2.0"` <!-- md:changed 0.2.0 --> (was `0.1.0`: the version is part of the cache key, so v0.1 cache entries are recomputed once), `Stage::Ingest`, no input ports, and one output port:

| Block ID | Direction | Port | Kind | Format | Notes |
|---|---|---|---|---|---|
| `std/ingest.csv` | Output | `dataset` | `dataset` | `parquet` | Single uncompressed `data.parquet` file (`created_by: "mallops-std"`). |
| `std/ingest.parquet` | Output | `dataset` | `dataset` | `parquet` | Single uncompressed `data.parquet` file (`created_by: "mallops-std"`). |

## Configuration (`with:`)

Unknown fields anywhere in `with:` (including inside `schema` entries) are rejected
(`deny_unknown_fields`). `validate_config` uses the same parser as `run`, so `mallops validate`
catches configuration errors before execution.

### `std/ingest.csv`

| Field | Type | Default | Description |
|---|---|---|---|
| `path` | string (path) | required | Local path to the input CSV file. |
| `delimiter` | single ASCII char | `,` | Field separator. Must be an ASCII character other than `\n`, `\r`, or `"`. |
| `has_header` | `bool` | `true` | Whether the first row contains column names. When `false` and `schema` is omitted, columns are named `column_1`, `column_2`, … |
| `schema` | list of `{ name, type }` | none (infer) | Expected columns in exact order. Supported types: `bool`, `int64`, `float64`, `string`, `date32`, `timestamp`. All declared fields are nullable. |
| `timestamp_format` | string (strftime, [jiff `strtime`](https://docs.rs/jiff/latest/jiff/fmt/strtime/)) | none | Layout of every `timestamp` column of `schema`, e.g. `"%d/%m/%Y %H:%M"`. Must be a valid non-empty strftime pattern and requires at least one `timestamp` column in `schema` (`Error::Config` otherwise). |

### `std/ingest.parquet`

| Field | Type | Default | Description |
|---|---|---|---|
| `path` | string (path) | required | Local path to the input Parquet file. Supports uncompressed files as well as Snappy, LZ4_RAW, GZIP, and ZSTD compression. |
| `schema` | list of `{ name, type }` | none | Optional expected columns in exact order. Column names and Arrow types must match; nullability is ignored. Supported types: `bool`, `int64`, `float64`, `string`, `date32`, `timestamp` (any `Timestamp` unit or time zone in the file matches `timestamp`). |

## Execution semantics

### `std/ingest.csv`

- **Full-file inference:** when `schema` is omitted, Arrow infers column types across the entire
  file rather than a fixed prefix sample.
- **Timestamps:** every timestamp column, declared (`type: timestamp`) or inferred, is written as
  `Timestamp(Millisecond, UTC)`, which non-Arrow readers (such as pandas or pyarrow) read as a
  timestamp. The parser accepts ISO-8601 / RFC 3339 (`2024-01-01T00:00:00Z`, `+02:00` offsets are
  converted to UTC), a space instead of `T`, and plain `YYYY-MM-DD`. A value without an offset is
  read as UTC. Sub-millisecond digits are truncated (rounded down: `1969-12-31T23:59:59.9985Z` becomes `-2 ms`).
- **`timestamp_format`:** <!-- md:since 0.2.0 --> for other layouts, give a strftime pattern (jiff `strtime` syntax) shared by all
  `timestamp` columns; the columns are then parsed row by row. With an offset specifier (`%z`, `%:z`, `%::z`, `%#z`, `%+`) the offset is honoured,
  otherwise the value is read as UTC; date-only patterns mean midnight UTC; `%s` is epoch seconds.
  An unparsable value fails with an error naming the column, the (1-based, header excluded) row and
  the value. Empty cells stay `null`.

  ```yaml
  with:
    path: data/meter.csv
    schema:
      - { name: id, type: int64 }
      - { name: read_at, type: timestamp }
    timestamp_format: "%d/%m/%Y %H:%M"   # 01/02/2024 13:30 -> 2024-02-01T13:30:00Z
  ```
- **Explicit `schema`:**
  - With `has_header: true`, header names must match `schema` in exact order (no missing, extra, or
    reordered columns).
  - With `has_header: false`, the column count must match `schema`; the first row is parsed as data
    using the declared column names.
  - Any value that cannot be parsed into its declared type fails with `Error::Runtime`.
- **Empty vs. header-only files:** a completely empty CSV (0 columns) fails with `Error::Runtime`
  (`empty CSV: no columns`). A header-only CSV (0 data rows) succeeds and writes a 0-row
  `data.parquet`.

### `std/ingest.parquet`

- **Normalized output:** compressed source files are decoded and rewritten as uncompressed
  `data.parquet` with `created_by: "mallops-std"`.
- **Metadata stripping:** source schema and field key-value metadata (such as `pandas` or `polars`
  metadata) is stripped before writing, so identical rows from different writers produce
  byte-identical Parquet artifacts.
- **Timestamps:** <!-- md:since 0.2.0 --> every `Timestamp` column, whatever its unit (s/ms/µs/ns) or time zone (or none,
  read as UTC), is written as `Timestamp(Millisecond, UTC)`. Sub-millisecond precision is truncated
  toward zero (so `-1.5 ms` becomes `-1 ms`).
- **Schema check:** when `schema` is set, the source Parquet schema is checked before any batches
  are read, after timestamp normalization (a `Timestamp(ns)` file matches `type: timestamp`).

!!! note "Blocking I/O and cancellation"
    File reading, BLAKE3 hashing, and Parquet writing run on `tokio::task::spawn_blocking`.
    `ctx.cancel()` is checked at run start and between record batches.

## Cache

Both blocks return `CachePolicy::Deterministic { extra_hash: Some(digest) }`, where `digest` is the
streaming **BLAKE3** hash of the local file at `with.path`.

!!! tip "Automatic invalidation on file edits"
    Editing the file at `with.path` changes `extra_hash` and invalidates the cache key automatically
    without changing `mallops.yaml`. Downstream blocks whose inputs depend on `dataset` re-run only
    if the ingested `data.parquet` bytes change.

If the file at `with.path` is missing or unreadable when computing the cache policy, `cache_policy`
returns `Error::Runtime`.

## Errors

| Situation | Error |
|---|---|
| Missing `path`, unknown field in `with:` or `schema`, unsupported `schema` type, (CSV) `timestamp_format` that is empty, not a valid strftime pattern, or set without a `timestamp` column in `schema`, or (CSV) `delimiter` that is non-ASCII, multi-character, `\n`, `\r`, or `"` | `Error::Config` (caught by `mallops validate`) |
| Missing or unreadable source file (during `cache_policy` or `run`) | `Error::Runtime` |
| Empty CSV file (`empty CSV: no columns`) | `Error::Runtime` |
| Schema mismatch (wrong column names, order, count, or Parquet types) or unparseable CSV value | `Error::Runtime` |
| Non-Parquet or corrupted Parquet file | `Error::Runtime` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |
