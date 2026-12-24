# `std/ingest.csv` and `std/ingest.parquet`

<!-- md:feature ingest -->

Read a CSV or Parquet file, local or remote <!-- md:since 0.2.0 -->, into a Parquet `dataset` for the next blocks.

```yaml
raw:
  use: std/ingest.csv
  with: { path: data/customers.csv }   # relative to mallops.yaml
```

Output: `dataset` (Parquet). Version `0.2.0` <!-- md:changed 0.2.0 --> (was `0.1.0`: v0.1 cache entries are recomputed once).

## `with:`

| Field | Blocks | Default | Description |
|---|---|---|---|
| `path` | both | required | local path, or URL: `https://`, `http://`, `s3://`, `gs://`, `az://` <!-- md:since 0.2.0 --> |
| `schema` | both | inferred (CSV) | expected columns, in order: `[{ name, type }]`, types `bool`, `int64`, `float64`, `string`, `date32`, `timestamp` |
| `delimiter` | CSV | `,` | one ASCII character |
| `has_header` | CSV | `true` | without a header and a schema, columns are named `column_1`, `column_2`, … |
| `timestamp_format` <!-- md:since 0.2.0 --> | CSV | ISO 8601 | strftime pattern for the `timestamp` columns of `schema`, e.g. `"%d/%m/%Y %H:%M"` |
| `auth_secret` <!-- md:since 0.2.0 --> | both | none | secret whose value is sent as the `Authorization` header (HTTPS only) |
| `max_bytes` <!-- md:since 0.2.0 --> | both | 1 GiB | download size limit (URLs only) |
| `timeout_secs` <!-- md:since 0.2.0 --> | both | 300 | download time limit (URLs only) |
| `cache_by` <!-- md:since 0.3.0 --> | both | `content` | what invalidates the cache of a URL: `content` (BLAKE3 of the file) or `etag` (strong `ETag` / version from a `HEAD` request, no download on a cache hit) |

```yaml
raw:
  use: std/ingest.csv
  with:
    path: data/meter.csv
    delimiter: ";"
    schema:
      - { name: id, type: int64 }
      - { name: read_at, type: timestamp }
    timestamp_format: "%d/%m/%Y %H:%M"     # 01/02/2024 13:30 -> 2024-02-01T13:30:00Z
```

## CSV

- Without `schema`, column types are inferred from the **whole** file.
- With `schema`, the header must list exactly those columns in that order, and every value must parse; otherwise the block fails.
- A file with only the header gives an empty dataset; a completely empty file is an error.

## Parquet

- Compressed files (Snappy, LZ4, GZIP, ZSTD) are accepted; the output is rewritten uncompressed, without the
  writer's metadata, so the same rows always give the same artifact.
- `schema`, if given, is checked before reading the data.

## Timestamps

All timestamps become UTC with millisecond precision. CSV accepts `2024-01-01T00:00:00Z`, `+02:00` offsets, a space
instead of `T`, and plain dates; a value without an offset is read as UTC. Use `timestamp_format` for other layouts.

## Remote files

<!-- md:since 0.2.0 -->

```yaml
raw:
  use: std/ingest.parquet
  with:
    path: https://data.example.com/exports/customers.parquet
    auth_secret: DATA_API_AUTH     # MALLOPS_SECRET_DATA_API_AUTH="Bearer …"
    max_bytes: 536870912           # 512 MiB
```

- **HTTPS**: `auth_secret` names a secret whose whole value is the `Authorization` header (`Bearer …`, `Basic …`).
  It is not sent to another host after a redirect.
- **S3, GCS, Azure**: credentials come from the usual environment variables or the machine identity, as for
  [remote stores](store.md#remote-stores).
- Not supported: URLs with user, query string or fragment (so no presigned URLs or SAS tokens), and HTTP servers that
  do not send `Content-Length`.

## Cache

The block hashes the file content, so **editing the source file re-runs the pipeline** even if `mallops.yaml` does not change.
With `cache_by: content` (default), a remote file is downloaded once per run, also when the result comes from the cache (to hash it).
With `cache_by: etag` <!-- md:since 0.3.0 -->, a cache hit only sends a `HEAD` request when the server returns a strong `ETag` (or object version), and falls back to the content hash otherwise; on a miss the download checks `If-Match` and fails if the object changed meanwhile.
Changing the secret's value does not invalidate the cache.

## Errors

Configuration mistakes (unknown keys, `auth_secret` on plain HTTP, download options on a local path, invalid URL,
`${secret:…}` in `with:`) are reported by `mallops validate`. A missing file, a failed download, a size or time limit,
a schema mismatch or a value that does not parse fail at run time.
