# 0021 — Deployment metrics in the control API

- Status: Accepted · 2026-12-28
- Refines: [0014](0014-http-control-api.md) D5

## Context

`GET /v1/deployments` says whether a deployment is up, not how it is doing. `mallops serve` exposes `GET /metrics` and `GET /monitor`, but each server has its own address and may have its own token ([#269](https://github.com/bighands2304/mallops/issues/269)). [ADR-0014](0014-http-control-api.md) D5 says the API never resolves secrets, so it could not read a server that asks for a token.

## Decision

- **Endpoint.** `GET /v1/deployments/{name}/metrics`, read-only, returns the metrics and the input drift of a recorded deployment as typed JSON.
- **One exception to D5.** When the record has `auth_token_secret`, the API resolves that secret (`MALLOPS_SECRET_<NAME>` in its own environment) and sends it to that server only. The value is never in a response, an error or a log. No other secret is resolved.
- **Address.** It comes from the deployment record, never from the client. It is resolved once and used for every request.
- **Identity, right before the request.** Local: the recorded pid is alive and `/health` reports that pid, and the package or none yet. Docker: the container carries our label and runs, and `/health` reports the package, or none yet. If this fails, no token is sent.
- **Untrusted answers.** An answer, headers included, is limited to 1 MiB and parsed into fixed types; errors never quote them. A refused token is `409 token_rejected`, never `401`, which means the token of the API.
- **No gRPC.** A gRPC server exposes its metrics on a separate HTTP port (`--metrics-port`), which the deploy blocks do not open. Those deployments answer `409 metrics_unavailable`.

## Residual risk

The check is evidence, not proof: `/health` is public and says whatever the process that answers wants. A hostile local process that takes over the port and imitates `/health` receives the token. For Docker the port is not proven to be the one of the container: on some systems another process can bind `127.0.0.1` on a port published on `0.0.0.0`. The pid inside the container cannot be compared.

## Considered options

- **The client calls each server itself**: it needs every address and token, and a browser also needs CORS on each server. Rejected.
- **Prometheus only**: it stays the way to keep a history, but it is one more service to run for a current value. Not a replacement.
- **A proof of identity (a challenge on `/health`)**: would close the residual risk, at the price of a new protocol between API and server. Deferred.

## Consequences

- The token secrets of the deployments must be set in the environment of `mallops api`.
- Who can read the API can read the metrics of the deployments, which before needed their tokens.
- Only recorded deployments are covered: not servers started by hand, nor MQTT.
