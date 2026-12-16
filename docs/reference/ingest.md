# `std/ingest.csv` and `std/ingest.parquet`

<!-- md:feature ingest -->

File ingestion blocks that read a CSV or Parquet file — from a local path or a remote URL
(`https://`, `http://`, `s3://`, `gs://`, `az://`) — and emit a deterministic, uncompressed
Parquet `dataset` artifact (`data.parquet`). Both blocks are enabled by default in `mallops-std`
(features `ingest-csv` and `ingest-parquet`, grouped under `ingest`, and enabled in `mallops-cli`);
remote URLs require the `ingest-remote` feature (enabled by default in `mallops-cli`).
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

Ingesting a remote Parquet file over HTTPS with an `Authorization` header from a secret:

```yaml
blocks:
  raw:
    use: std/ingest.parquet
    with:
      path: https://data.example.com/exports/customers.parquet
      auth_secret: DATA_API_AUTH   # env MALLOPS_SECRET_DATA_API_AUTH="Bearer …"
      max_bytes: 536870912         # 512 MiB
      timeout_secs: 120
```

## Ports

Both blocks have `version: "0.2.0"` <!-- md:changed 0.2.0 --> (was `0.1.0`: the version is part of the cache key, so v0.1 cache entries are recomputed once), `Stage::Ingest`, no input ports, and one output port:

| Block ID | Direction | Port | Kind | Format | Notes |
|---|---|---|---|---|---|
| `std/ingest.csv` | Output | `dataset` | `dataset` | `parquet` | Single uncompressed `data.parquet` file (`created_by: "mallops-std"`). |
| `std/ingest.parquet` | Output | `dataset` | `dataset` | `parquet` | Single uncompressed `data.parquet` file (`created_by: "mallops-std"`). |

## Configuration (`with:`)

A `${secret:...}` reference anywhere in `with:` is rejected with `Error::Config` (secrets come only from `auth_secret`).

Unknown fields anywhere in `with:` (including inside `schema` entries) are rejected
(`deny_unknown_fields`). `validate_config` uses the same parser as `run`, so `mallops validate`
catches configuration errors before execution.

### `std/ingest.csv`

| Field | Type | Default | Description |
|---|---|---|---|
| `path` | string (path or URL) | required | Local path or remote URL (`https://`, `http://`, `s3://`, `gs://`, `az://`) <!-- md:since 0.2.0 --> to the input CSV file. |
| `delimiter` | single ASCII char | `,` | Field separator. Must be an ASCII character other than `\n`, `\r`, or `"`. |
| `has_header` | `bool` | `true` | Whether the first row contains column names. When `false` and `schema` is omitted, columns are named `column_1`, `column_2`, … |
| `schema` | list of `{ name, type }` | none (infer) | Expected columns in exact order. Supported types: `bool`, `int64`, `float64`, `string`, `date32`, `timestamp`. All declared fields are nullable. |
| `timestamp_format` | string (strftime, [jiff `strtime`](https://docs.rs/jiff/latest/jiff/fmt/strtime/)) | none | Layout of every `timestamp` column of `schema`, e.g. `"%d/%m/%Y %H:%M"`. Must be a valid non-empty strftime pattern and requires at least one `timestamp` column in `schema` (`Error::Config` otherwise). |
| `auth_secret` <!-- md:since 0.2.0 --> | string (secret name) | none | Name of a secret resolved via `ctx.secret` (`MALLOPS_SECRET_<NAME>`), sent as the full `Authorization` header value (e.g. `Bearer <token>`). Allowed only with `https://` (`Error::Config` on `http://`, cloud URLs, or local paths). |
| `max_bytes` <!-- md:since 0.2.0 --> | integer (`u64`) | `1073741824` (1 GiB) | Maximum download size in bytes, checked on reported size and while streaming. Allowed only with a URL (`Error::Config` on local paths); `0` is `Error::Config`. |
| `timeout_secs` <!-- md:since 0.2.0 --> | integer (`u64`) | `300` | Total download timeout in seconds. Allowed only with a URL (`Error::Config` on local paths); `0` is `Error::Config`. |

### `std/ingest.parquet`

| Field | Type | Default | Description |
|---|---|---|---|
| `path` | string (path or URL) | required | Local path or remote URL (`https://`, `http://`, `s3://`, `gs://`, `az://`) <!-- md:since 0.2.0 --> to the input Parquet file. Supports uncompressed files as well as Snappy, LZ4_RAW, GZIP, and ZSTD compression. |
| `schema` | list of `{ name, type }` | none | Optional expected columns in exact order. Column names and Arrow types must match; nullability is ignored. Supported types: `bool`, `int64`, `float64`, `string`, `date32`, `timestamp` (any `Timestamp` unit or time zone in the file matches `timestamp`). |
| `auth_secret` <!-- md:since 0.2.0 --> | string (secret name) | none | Name of a secret resolved via `ctx.secret` (`MALLOPS_SECRET_<NAME>`), sent as the full `Authorization` header value (e.g. `Bearer <token>`). Allowed only with `https://` (`Error::Config` on `http://`, cloud URLs, or local paths). |
| `max_bytes` <!-- md:since 0.2.0 --> | integer (`u64`) | `1073741824` (1 GiB) | Maximum download size in bytes, checked on reported size and while streaming. Allowed only with a URL (`Error::Config` on local paths); `0` is `Error::Config`. |
| `timeout_secs` <!-- md:since 0.2.0 --> | integer (`u64`) | `300` | Total download timeout in seconds. Allowed only with a URL (`Error::Config` on local paths); `0` is `Error::Config`. |

## Remote sources

<!-- md:since 0.2.0 -->

`with.path` accepts either a local filesystem path (relative paths resolve against the directory of
`mallops.yaml`, unchanged from v0.1) or a remote URL with one of the following schemes and a
non-empty object key:

- `https://` and `http://` (plain HTTP is allowed explicitly, without `auth_secret`).
- `s3://bucket/key`, `gs://bucket/key`, and `az://container/key`.

`memory://` is rejected as a `path`. URLs containing `@` (user info), a query string (`?...`), or a
fragment (`#...`) are rejected with `Error::Config`; the rejection message never echoes the URL
(validated URLs may appear in runtime errors).

### Features

- **In `mallops-std`:** remote ingestion lives behind the optional `ingest-remote` Cargo feature
  (not in `default`), which enables `https://` and `http://` over rustls with the `ring` provider
  (no OpenSSL or aws-lc). Reading `s3://`, `gs://`, or `az://` also requires the matching
  `store-s3`, `store-gcs`, or `store-azure` feature.
- **In `mallops-cli`:** the `ingest-remote` feature (enabled by default, like `store-remote`)
  enables `mallops-std/ingest-remote` together with `store-s3`, `store-gcs`, and `store-azure`.
- Using a remote URL without the required feature compiled in fails with a clear `Error::Config`
  naming the missing feature (e.g. `ingest-remote` or `store-s3`), rather than treating the URL as
  a local path.

### Authentication and cloud credentials

- **HTTPS (`auth_secret`):** set `auth_secret` to the **name** of a secret resolved through
  `ctx.secret` (`MALLOPS_SECRET_<NAME>` in the CLI). Its entire value is sent as the
  `Authorization` HTTP header (for example `Bearer <token>` or `Basic <base64>`). The secret value
  never enters `with:` config, cache keys, lineage, or error messages. `auth_secret` is allowed
  only with `https://` (rejected with `Error::Config` on `http://`, cloud URLs, or local paths).
  HTTP redirects are followed, but the `Authorization` header is not sent to another origin.
- **Cloud object stores (`s3://`, `gs://`, `az://`):** credentials come only from the environment
  and the `object_store` provider chain (`AWS_*`, `GOOGLE_*`, `AZURE_STORAGE_*`, or instance /
  workload identity), with no extra YAML fields — identical to
  [remote artifact stores](store.md#credentials).

### Limits

- **No presigned URLs or SAS tokens:** because URLs with `@`, query strings, or fragments are
  rejected, presigned S3/GCS URLs and Azure SAS URLs are not supported.
- **`Content-Length` required for HTTP(S):** the underlying `object_store` HTTP client requires a
  `Content-Length` response header; servers that respond with chunked transfer encoding and no
  `Content-Length` fail with `Error::Runtime`.
- **Size and timeout:** `max_bytes` (default `1073741824`, 1 GiB) is checked both against the
  reported object size and by counting bytes while streaming. `timeout_secs` (default `300`) caps
  the **total** download duration, and `ctx.cancel()` is checked during the transfer.
- **One download even on a cache hit:** see [Cache](#cache) below.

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

Both blocks return `CachePolicy::Deterministic { extra_hash: Some(digest) }`, where `digest` is a
streaming **BLAKE3** hash of the source bytes:

- **Local path:** `cache_policy` hashes the file at `with.path` directly. Editing the file changes
  `extra_hash` and invalidates the cache key automatically without changing `mallops.yaml`.
  (Because `run` reads the local file again on a cache miss, modifying it concurrently during a run
  has a TOCTOU window.)
- **Remote URL:** <!-- md:since 0.2.0 --> `cache_policy` streams the remote object into
  `ctx.workdir()/source` while computing its BLAKE3 digest. On a cache miss, `run` reuses that
  already-downloaded file directly (downloading it only if caching was bypassed via `cache: false`
  or `--no-cache`), so there is **one download per run** and **no TOCTOU** window between hashing
  and reading.
- **Cache hits on remote URLs:** because `extra_hash` is computed from the downloaded bytes, a
  remote source is still downloaded once even when the cache hits (an ETag/version shortcut is
  deferred to v0.3).
- **Config invalidation:** `max_bytes` and `timeout_secs` are part of `with:`, so changing either
  changes `config_hash` and invalidates the cache key. Rotating the value of the secret named by
  `auth_secret` does not invalidate the cache (only the secret name is in `with:`).

!!! tip "Automatic invalidation on source changes"
    Updating the local file or remote object at `with.path` changes `extra_hash` and invalidates
    the cache key automatically without changing `mallops.yaml`. Downstream blocks whose inputs
    depend on `dataset` re-run only if the ingested `data.parquet` bytes change.

If the source file is missing, unreadable, or fails to download when computing the cache policy,
`cache_policy` returns `Error::Runtime` (or `Error::Secret` if `auth_secret` cannot be resolved).

## Errors

| Situation | Error |
|---|---|
| Missing `path`, unknown field in `with:` or `schema`, unsupported `schema` type, (CSV) `timestamp_format` that is empty, not a valid strftime pattern, or set without a `timestamp` column in `schema`, (CSV) `delimiter` that is non-ASCII, multi-character, `\n`, `\r`, or `"`, `auth_secret` / `max_bytes` / `timeout_secs` used with a local path, `auth_secret` used with a non-`https://` URL, `max_bytes` or `timeout_secs` equal to `0`, malformed or disallowed URL (`memory://`, empty host or bucket, invalid host, bucket or path characters, `.` / `..` / empty path segments, empty object key, `@`, query, or fragment), or URL scheme whose Cargo feature (`ingest-remote`, `store-s3`, `store-gcs`, `store-azure`) is not enabled | `Error::Config` (caught by `mallops validate`) |
| `${secret:...}` anywhere in `with:` | `Error::Config` (caught by `mallops validate`) |
| Missing secret named by `auth_secret` | `Error::Secret` |
| `auth_secret` value that is not a valid HTTP header value, or missing / wrong cloud credentials (checked when the download starts, not by `mallops validate`) | `Error::Config` at run time |
| Missing or unreadable source file, failed remote download, missing `Content-Length`, download exceeding `max_bytes`, or total download time exceeding `timeout_secs` (during `cache_policy` or `run`) | `Error::Runtime` |
| Empty CSV file (`empty CSV: no columns`) | `Error::Runtime` |
| Schema mismatch (wrong column names, order, count, or Parquet types) or unparseable CSV value | `Error::Runtime` |
| Non-Parquet or corrupted Parquet file | `Error::Runtime` |
| Cancellation via `ctx.cancel()` | `Error::Cancelled` |
