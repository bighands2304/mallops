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

## `std/ingest.mqtt`

<!-- md:since 0.3.0 -->
<!-- md:feature ingest-mqtt -->

Reads messages from one or more MQTT 5 topics until a bound is reached and writes them as a Parquet `dataset`.

```yaml
readings:
  use: std/ingest.mqtt
  with:
    connection:
      url: mqtts://broker.example.com:8883
      client_id: edge-ingest-01
      username: ingest
      password_secret: MQTT_PASSWORD   # MALLOPS_SECRET_MQTT_PASSWORD="…"
    topics: ["sensors/+/readings"]
    max_messages: 20
    max_duration_secs: 60
    idle_timeout_secs: 10
    schema:
      - { name: device_id, type: string }
      - { name: temp_c, type: float64 }
```

Output: `dataset` (Parquet).

### `with:` (MQTT)

| Field | Default | Description |
|---|---|---|
| `connection` | required | broker connection settings (table below) |
| `topics` | required | non-empty list of MQTT topic filters (e.g. `sensors/+/readings`, `$share/group/sensors/+`). Changing `topics` while reusing the same `client_id` drops and acknowledges messages from earlier subscriptions with a warning; they do not count toward `max_messages` |
| `max_messages` | none | stop after receiving this many messages matching `topics` (≥ 1), including messages skipped under `on_invalid: skip` |
| `max_duration_secs` | none | stop after this many seconds (≥ 1) |
| `idle_timeout_secs` | none | stop after this many seconds without a message, from subscribe or the last message (≥ 1) |
| `max_payload_bytes` | `1048576` (1 MiB) | maximum payload size in bytes (≥ 1). The client advertises an MQTT 5 Maximum Packet Size of at least 4 MiB (`max_payload_bytes + 64 KiB` when larger); conformant brokers drop packets above that limit before delivery, so they do not trigger `on_invalid: fail` or count toward `skip` |
| `schema` | none | expected JSON object fields: `[{ name, type }]` using the same types as CSV/Parquet; missing fields become null, extra fields are ignored. `topic`, `timestamp`, and `qos` are reserved |
| `on_invalid` | `fail` | what to do on an oversized payload, non-UTF-8 payload (without `schema`), or JSON not matching `schema`: `fail` stops without acknowledging (redelivered next run); `skip` acknowledges, drops, and logs the count |

At least one of `max_messages`, `max_duration_secs`, or `idle_timeout_secs` is required; the block stops at the **first** bound reached.

### `connection:`

Shared by `std/ingest.mqtt`, [`std/storage.mqtt`](storage-mqtt.md), and [`mallops serve`](serve.md#mqtt) (`serve.mqtt`).

| Field | Default | Description |
|---|---|---|
| `url` | required | `mqtt://host[:1883]` or `mqtts://host[:8883]` (no userinfo, path, query, or fragment). Plaintext `mqtt://` to a non-loopback host logs a warning |
| `client_id` | required | non-empty fixed MQTT client identifier; must be unique per block (reusing it in `std/storage.mqtt` or another clean-session client deletes the persistent session and its queued messages) |
| `keep_alive_secs` | `30` | MQTT keep-alive interval in seconds (≥ 1) |
| `session_expiry_secs` | `86400` | MQTT 5 session expiry interval in seconds for persistent sessions (≥ 1) |
| `username` | none | optional broker username |
| `password_secret` | none | secret name resolved via `MALLOPS_SECRET_<NAME>` |
| `tls` | none | `mqtts://` only: `{ ca?, cert?, key_secret? }` — PEM CA bundle path (defaults to system roots); for mTLS, `cert` (PEM path) and `key_secret` (secret name holding the PEM private key) must be set together |

### Output columns

Every output dataset has `topic` (`string`), `timestamp` (`timestamp`, UTC milliseconds, receive time), and `qos` (`int64`), followed by either `payload` (`string`, UTF-8) when `schema` is omitted, or the declared `schema` columns. Zero messages produce a valid empty dataset with the same schema.

### Delivery and cache

- **Uncacheable:** each run reads live messages from the broker. Downstream blocks cache normally on the stored dataset.
- **Persistent session (QoS 1):** uses a persistent MQTT 5 session with the configured `client_id`, so messages published while no run is active are queued by the broker for the next run. Messages published before the first run creates the session, or after `session_expiry_secs` has elapsed while offline, are not queued and will not be read.
- **Broker in-flight window:** because acknowledgements are sent only after the Parquet file is written, one run can read at most the broker's in-flight window (defaults are small, e.g. 32 on EMQX via `mqtt.max_inflight`, 20 on Mosquitto via `max_inflight_messages`). Raise that broker setting if you need larger batches per run. When neither `max_duration_secs` nor `idle_timeout_secs` is set and at least one message is awaiting acknowledgement, the block closes the batch after 60 s without a new message and logs a warning so the next run can read the rest; with zero messages received it keeps waiting.
- **At-least-once and duplicates:** messages are acknowledged only after the Parquet file is written, just before the block returns. If a run fails or is cancelled before that point, the broker redelivers them on the next run. Once the Parquet file is written, a `PUBACK` flush error or timeout logs a warning and the block still succeeds so already-acknowledged messages are not lost (unacknowledged ones may be redelivered). Duplicates are possible, so consumers should dedupe.
- **Commit-failure loss window:** if committing the dataset to the artifact store fails after the block has acknowledged the messages and returned, that batch is lost (see [ADR-0009](https://github.com/bighands2304/mallops/blob/dev/docs/adr/0009-mqtt-blocks-and-serve-transport.md) D1).

### Errors (MQTT)

`mallops validate` rejects missing bounds, unknown keys, reserved column names, invalid URLs, `tls` on `mqtt://`, unpaired `tls.cert`/`tls.key_secret`, and `${secret:…}` in `with:`. Broker connection errors, missing secrets, and invalid messages (with `on_invalid: fail`) fail at run time.
