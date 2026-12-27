# 0018 — MQTT serving transport

- Status: Accepted · 2026-12-26
- Refines: [0009](0009-mqtt-blocks-and-serve-transport.md) (D3)

## Context

Implementing `mallops serve --transport mqtt` ([#37](https://github.com/bighands2304/mallops/issues/37)) required concrete protocol, concurrency, acknowledgement, and CLI decisions beyond the high-level sketch in [ADR-0009](0009-mqtt-blocks-and-serve-transport.md) D3. In particular, `rumqttc-v5-next` (`EventLoop::poll` cancel-safety, `max_packet_size` reconnect loops), MQTT 5 acknowledgement ordering (`MQTT-4.6.0-2`), `rumqttd` behavior (`receive_maximum` ignored, strict out-of-order `PUBACK` disconnects), and consistency with [ADR-0017](0017-mqtt-blocks-refinements.md) all needed explicit rules.

## Decision

### D1 — Configuration types, validation, and secrets
- `mallops-core` defines plain serde types (`Transport::Mqtt`, `MqttConfig`, `MqttConnection`, `MqttTls`) with no MQTT crate dependency ([ADR-0007](0007-core-contracts-revision.md)).
- `mallops-std` owns connection validation and client construction (`ConnectionExt`) behind the internal `_mqtt` feature.
- `mallops-core` implements `SecretProvider` for `Context` so blocks and `Server::run_mqtt` resolve secrets through the same trait.
- `${env:NAME}` is interpolated in string fields of `serve.mqtt` (broker URL, client id, topics, TLS paths, secret names). Secret values are referenced by name in `password_secret` and `tls.key_secret`; `${secret:…}` strings and literal `password` keys are rejected.

### D2 — Event loop and request dispatch
- A dedicated task owns the `EventLoop` and only calls `poll()` in a loop, forwarding events to the dispatcher over a channel. `poll()` is not cancel-safe while writing, so it is never placed inside `select!` and an in-flight poll is never dropped.
- The dispatcher never awaits the client command channel or a concurrency permit (it uses non-blocking `try_*` operations, with client channel capacity ≥ `2 × max_concurrency` + margin), preventing inbound bursts from deadlocking outbound publishes and `PUBACK`s.
- Each request task awaits `Semaphore::acquire_owned` outside the per-request timeout: backpressure queues requests rather than returning `503`.
- The server subscribes to `request_topic` at QoS 1 with `RetainForwardRule::OnNewSubscribe` only once the initial package is loaded (`Shared.loaded`), and re-subscribes after every reconnect. A rejected `SUBACK` is fatal.

### D3 — Packet and concurrency limits
- `receive_maximum` is set to `min(max_concurrency, 65535)`. Because `rumqttd` ignores `receive_maximum` and can deliver up to 100 in-flight packets, the server also enforces an in-flight limit of `max(max_concurrency, 128)`: at the limit only incoming QoS 0 requests are dropped (with power-of-two rate-limited `WARN` logs); QoS 1 requests remain bounded by `receive_maximum`.
- Incoming `max_packet_size` is advertised as `max_body_bytes + 64 KiB` (capped to `u32`): conformant brokers drop larger packets before delivery. A payload larger than `max_body_bytes` that still fits within the packet limit returns error status `413`.

### D4 — Ordered acknowledgements and reconnect generations
- `PUBACK`s for incoming requests are sent from a FIFO queue strictly in arrival order (`MQTT-4.6.0-2`; `rumqttd` disconnects on out-of-order acks and drops the message). A request becomes ack-eligible only after its response or error has been acknowledged by the broker (`qos: 1`) or flushed (`qos: 0`).
- A generation counter increments on every connection error. Pending acks from an older generation are dropped and never sent; the broker redelivers unacknowledged messages on reconnect, so duplicates are possible.
- On `SessionReset` or `Recv` publish errors, the response is published again (the broker also lost the request state).

### D5 — Broker packet limits and topic errors
- The broker's `max_packet_size` is read from every `CONNACK` and checked against the encoded packet size before publishing; without this check, `rumqttc-v5-next` would drop the connection and reconnect in a loop. An oversized response sends a small `500` error on `error_topic` and then acknowledges the request.
- A broker rejection (`PUBACK` error reason) on a configured `response_topic` or `error_topic` without placeholders is fatal: the configuration is wrong for every request, so `run_mqtt` returns an error and the request stays unacknowledged.
- With `{topic.N}` placeholders the publisher chooses part of the topic, so a rejection must not stop the server (the redelivered request would stop it again after every restart): a rejected `response_topic` is reported on `error_topic` with status `400`, a rejected `error_topic` is only logged (without the topic), and the request is acknowledged. The prediction is lost.
- Rendered `response_topic` templates and requester-chosen `response_topic` values (when `serve.mqtt.response_topic` is omitted) are validated as non-empty publish topics of at most 65 535 bytes with no wildcards or NUL. A missing, invalid, broker-rejected, or self-matching requester `response_topic` (or an invalid rendered `response_topic`) is routed to `error_topic`.
- When no valid or small-enough error topic/payload exists (invalid rendered `error_topic`, or an error response that still exceeds the broker's `max_packet_size` even without properties), the server logs a `WARN` without the topic, counts the error in metrics, acknowledges the request, and continues.
- `NoMatchingSubscribers` on `PUBACK` is treated as success.

### D6 — Startup topic and config validation
- Checked at startup with `Error::Config` before connecting:
  - `request_topic` must be a valid MQTT topic filter; `qos` must be `0` or `1`.
  - `{topic.N}` placeholders (0-based level of the request topic; for `$share/<group>/…`, levels are counted on the underlying filter) are allowed only for levels guaranteed to exist by `request_topic`. No other placeholder syntax is accepted.
  - `drift_topic` must not contain placeholders.
  - `error_topic` is required when `response_topic` is omitted.
  - `response_topic`, `error_topic`, and `drift_topic` are rejected if they can match `request_topic` (treating placeholder levels as wildcards), preventing self-triggering loops.

### D7 — Reconnection and graceful shutdown
- Failure on the initial broker connection is fatal.
- After the first connection, drops trigger reconnection with growing delay (capped at 30 s, reset on `CONNACK`), cancelling tasks still waiting for a concurrency permit on each drop.
- Five consecutive drops without progress in between (an incoming broker `PUBACK` for a response/error, or an outgoing `PUBACK` completing a request) while work was in flight is fatal.
- On shutdown, no new requests are accepted (they remain unacknowledged on the broker); running requests finish up to the drain limit (30 s), publish their responses, send their `PUBACK`s, and the client sends `DISCONNECT`.

### D8 — Correlation, payloads, metrics, and logs
- Responses and errors copy the request's MQTT 5 `correlation_data` when present; otherwise they attach user properties `request_topic` and `request_packet_id`.
- Response payloads are identical to `POST /predict`. Error payloads are `{"error": "<msg>", "status": <code>}` with statuses `400`, `413`, `500`, and `504`.
- Inference runs through the shared `answer()` path with the guard timeout and the exact same message validation as `/predict`.
- Prometheus metrics record `metrics.request("mqtt", status, seconds)` and `in_flight`. Logging emits one `INFO` line per request without topic or body.

### D9 — Online input drift over MQTT
- When `drift_topic` is configured, each drift transition publishes one JSON message: `{"source":"mallops-serve","status":"firing"|"resolved","package":"<id>","column":"<col>","out":<float>,"consecutive":<int>}`. Request values are never included.
- Drift publishing is best-effort: failures are logged and never delay or block predictions.

### D10 — CLI integration
- `mallops serve --transport mqtt` reads MQTT settings exclusively from `serve.mqtt` in `mallops.yaml` and opens no HTTP serving port.
- Once the initial package is loaded, the CLI prints `loaded <id>, connecting to MQTT (<request_topic>)`; the transport logs an `INFO` line on `SUBACK` (initial subscribe and reconnects).
- `--port` is an error with `mqtt`.
- `--metrics-port` is allowed with both `grpc` and `mqtt` (`--host` applies to the metrics listener).
- `--auth-token-secret` with `mqtt` requires `--metrics-port`, where it protects `/metrics` and `/monitor`; inference clients are authenticated by the broker.

## Deviations from `#37`

- **Secrets by name:** `password_secret` and `tls.key_secret` take a secret name instead of `${secret:NAME}`, matching [ADR-0017](0017-mqtt-blocks-refinements.md) D4.
- **Message validation:** Incoming messages use the existing `/predict` validation path (JSON shape, transform, predictor) rather than a separate explicit `io_schema` check.
- **Deduplication key:** `request_packet_id` is correlation metadata only and is not a deduplication key (MQTT packet identifiers are session-scoped and reused); consumers that need deduplication must send `correlation_data`.

## Consequences

- `mallops serve` supports HTTP, gRPC, and MQTT 5 through the same `Server` state, dynamic batcher, drift detector, and `SIGHUP` hot-swap.
- Requests are delivered at least once; consumers must handle duplicates (using `correlation_data`) and must not assume responses arrive in request order.
- Brokers must support MQTT 5.
- `mallops-core` adds no dependency; `mallops-std` reuses `_mqtt` (`rumqttc-v5-next` + `rustls`/`ring`) under `serve-mqtt`.
