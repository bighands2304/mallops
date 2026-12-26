# 0017 — MQTT blocks refinements

- Status: Accepted · 2026-12-24
- Refines: [0009](0009-mqtt-blocks-and-serve-transport.md) (D1, D2, D4, D5)

## Context

Implementing `std/ingest.mqtt` and `std/storage.mqtt` ([#36](https://github.com/bighands2304/mallops/issues/36)) surfaced five concrete details where [ADR-0009](0009-mqtt-blocks-and-serve-transport.md) needed refinement to stay consistent with the rest of `mallops-std`, the core contracts, and `cargo-deny`:

1. Every other ingest block (`std/ingest.csv`, `std/ingest.parquet`) emits a Parquet `dataset` ([ADR-0002](0002-arrow-default-interchange.md)), and every downstream tabular block reads Parquet. Emitting `jsonl` by default in `std/ingest.mqtt` would break pipeline composability whenever `schema` is omitted.
2. Standard blocks reference secrets by name in dedicated `*_secret` fields (`auth_secret`, `token_secret`, `api_key_secret`) and reject `${secret:...}` strings in `with:`, keeping `validate_config` uniform and avoiding raw secret keys like `password`.
3. `rumqttc` 0.25 pulls in `rustls-webpki` 0.102, which fails `cargo-deny` with 5 RUSTSEC advisories.
4. A `Port` in `mallops-core` accepts a single `ArtifactKind`, whereas `std/storage.mqtt` needs to publish `dataset`, `features`, or `metrics` artifacts.
5. Online input drift events from `mallops serve` ([#86](https://github.com/bighands2304/mallops/issues/86)) belong to the MQTT serving transport rather than the batch DAG blocks.

## Decision

### D1 — `std/ingest.mqtt` always emits a Parquet `dataset`
- The output of `std/ingest.mqtt` is always a Parquet `dataset` (`format: parquet`, `data.parquet`), never `jsonl`.
- Columns are always `topic` (`string`), `timestamp` (`timestamp`, UTC milliseconds, receive time), and `qos` (`int64`), followed by either `payload` (`string`, UTF-8) when `schema` is omitted or the declared `schema` columns (`bool`, `int64`, `float64`, `string`, `date32`, `timestamp`) parsed from each JSON object payload (missing fields become null, extra fields are ignored). Column names `topic`, `timestamp`, and `qos` are reserved.
- Zero messages produce a valid empty Parquet dataset with the same schema.
- `qos` is fixed to `1` and not exposed in `with:`.
- `on_invalid: fail | skip` (default `fail`) controls invalid messages (payload over `max_payload_bytes`, non-UTF-8 payload without `schema`, or JSON not matching `schema`): `fail` fails the block without acknowledging the batch (messages are redelivered); `skip` acknowledges and drops invalid messages and logs only the skipped count.
- The delivery semantics of ADR-0009 D1 are unchanged: QoS 1, persistent session, manual acknowledgements after the Parquet draft is written (at-least-once up to block return, with the documented commit-failure loss window), and `CachePolicy::Uncacheable`. Because messages are acknowledged only after the draft is written, a single run reads at most the broker's in-flight window (with a 60 s stall fallback when only `max_messages` is set), and a `PUBACK` flush error or timeout after the draft is written logs a warning and still returns `Ok` to avoid losing already-acknowledged messages.

### D2 — `std/storage.mqtt` uses three optional input ports
- `std/storage.mqtt` declares three optional input ports — `dataset` (`kind: dataset`, Parquet), `features` (`kind: features`, Parquet), and `metrics` (`kind: metrics`, JSON) — and requires **exactly one** to be wired, checked at run time with `Error::Config`.
- This keeps `Port` in `mallops-core` unchanged (one `ArtifactKind` per port).

### D4 — Connection nesting and `*_secret` fields
- Shared broker settings are nested under `connection:` in `with:` (`url`, `client_id`, `keep_alive_secs`, `session_expiry_secs`, `username`, `password_secret`, `tls: { ca, cert, key_secret }`).
- `password_secret` and `tls.key_secret` hold a secret **name** resolved through `ctx.secret()`. Literal `password` / unknown keys (`deny_unknown_fields`) and `${secret:...}` anywhere in `with:` are rejected. Secret values never appear in errors, logs, outputs, or metrics.

### D5 — `rumqttc-v5-next` client and `rumqttd` test broker
- The MQTT client dependency is `rumqttc-v5-next` (MQTT 5, `use-rustls-ring`, no aws-lc or OpenSSL) instead of `rumqttc` 0.25, avoiding the 5 RUSTSEC advisories on `rustls-webpki` 0.102 while also providing MQTT 5 features needed by `#37` (`correlation_data`, `response_topic`, session expiry interval).
- Integration tests use `rumqttd` 0.20 as an in-process MQTT 5 broker (`dev-dependency` of `mallops-std`).

### Scope — Serving drift events move to `#37`
- Publishing online input drift and recovery events from `mallops serve` to an MQTT topic is moved from `#36` to `#37` (the MQTT serving transport), which owns the long-lived broker connection of `mallops serve`.

## Consequences
- `std/ingest.mqtt` plugs directly into `std/validate.tabular`, `std/preprocess.tabular`, `std/join`, and `std/monitor.drift` without a conversion step.
- `mallops-core` needs no changes for `#36`.
- `cargo-deny` stays clean with `rustls` + `ring` across all network features.
- Brokers must support MQTT 5 (all current brokers — Mosquitto ≥ 2.0, EMQX, HiveMQ, VerneMQ, NanoMQ, rumqttd — do).
