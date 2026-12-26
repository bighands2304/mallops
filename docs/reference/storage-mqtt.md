# `std/storage.mqtt`

<!-- md:since 0.3.0 -->
<!-- md:feature storage-mqtt -->

Publishes rows of a `dataset` or `features` artifact, or a `metrics` artifact, to an MQTT 5 broker.

```yaml
publish:
  use: std/storage.mqtt
  in: { dataset: predict.predictions }
  with:
    connection:
      url: mqtts://broker.example.com:8883
      client_id: edge-publish-01
      username: publisher
      password_secret: MQTT_PASSWORD   # MALLOPS_SECRET_MQTT_PASSWORD="…"
    topic: "devices/{device_id}/predictions"
    qos: 1
    retain: false
```

| Port | Kind | |
|---|---|---|
| `dataset` (in, optional) | dataset | Parquet dataset; publishes one JSON object per row |
| `features` (in, optional) | features | Parquet features; publishes one JSON object per row |
| `metrics` (in, optional) | metrics | JSON metrics; publishes one message with `metrics.json` |
| `metrics` (out) | metrics | `metrics.json` with `{"published": n, "failed": n}` |

Wire **exactly one** of `dataset`, `features`, or `metrics`.

## `with:`

| Field | Default | Description |
|---|---|---|
| `connection` | required | broker settings — same fields as [`std/ingest.mqtt`](ingest.md#connection) (`url`, `client_id`, `keep_alive_secs`, `session_expiry_secs`, `username`, `password_secret`, `tls`). `session_expiry_secs` is accepted by the shared schema but ignored here because `std/storage.mqtt` always uses a clean session |
| `topic` | required | destination topic or template. For `dataset`/`features`, `{column}` placeholders expand to each row's value; placeholders are not allowed for `metrics`. Placeholder values reject `+`, `#`, and NUL, while `/` is allowed (e.g. when routing from a `{topic}` column), so untrusted values containing `/` can target other topic levels |
| `qos` | `1` | `0` or `1` (`2` is rejected) |
| `retain` | `false` | set the MQTT retain flag on published messages |

## Delivery and cache

- **Uncacheable:** publishing is an external side effect, so a cache hit never skips it.
- **Session:** uses a clean (non-persistent) MQTT 5 session. Use a `client_id` unique to this block: reusing an `std/ingest.mqtt` `client_id` discards that block's broker-side persistent session and queued messages.
- **At-least-once and duplicates:** with `qos: 1` (default), the block waits for every `PUBACK` before returning. Duplicates are possible on retries or re-runs, so consumers should dedupe. With `qos: 0`, a message counts as published once sent.
- **Failure handling:** connect and `PUBACK` waits time out after 10 s. Publishing stops at the first error, broker rejection, or timeout, counting all remaining messages toward `failed`. The block succeeds and writes `metrics.json` only when `failed == 0`; otherwise it fails with an error reporting both counts.

## Errors

`mallops validate` rejects unknown keys, invalid `topic` template syntax, `qos` other than `0` or `1`, invalid `connection` settings, and `${secret:…}` in `with:`. Wiring zero or more than one input, using a `{column}` placeholder with `metrics`, or referencing an unknown column or a null value in `topic` fails at run time.
