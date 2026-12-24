# 0016 — Drift trigger by push

- Status: Accepted · 2026-12-24
- Refines: [0015](0015-retrain-triggers.md)

## Context

[ADR-0015](0015-retrain-triggers.md) D6 left the drift trigger to [#251](https://github.com/bighands2304/mallops/issues/251), with a sketch: the scheduler polls `GET /monitor` of `mallops serve`, plus an adapter for external alerts. `mallops serve` is the process that detects drift, and external alert managers already push their alerts, so one endpoint that receives both covers the two cases. An alert cannot use `POST /v1/runs`, as ADR-0015 D6 explains.

## Decision

- **Endpoint.** `mallops api` gets `POST /v1/triggers/alert`. It needs the API token, not `--allow-write`. The body is ignored, except that a JSON body with `status: "resolved"` starts nothing (`202 {"signalled": false}`). Any other request signals the scheduler (`202 {"signalled": true}`).
- **Consent.** The endpoint works only with `--triggers` and `triggers.alerts: true` in `mallops.yaml`, read at each request. Otherwise it answers `404 triggers_off`, or `422 pipeline_invalid` if the file is invalid.
- **Same path as the schedule.** Cron fires and alerts feed one scheduler, with the coalescing and the locks of ADR-0015 D3 and D4: any number of signals during a run produce one run after it, with no pending state in the run manager.
- **Push from serve.** `mallops serve --on-drift URL [--on-drift-token-secret NAME]` sends one `POST` for each `/predict` request that turns at least one column to drifting: `{"source":"mallops-serve","status":"firing","package":"<id>","columns":["age"]}`. It runs apart from the request, with a 5 s timeout and no retry; a failure logs a warning without the URL or any value. Recovery sends nothing. A token needs `https` or a loopback host, and redirects are not followed. It works with both transports.

## Considered options

- **Polling `/monitor` every 60 s**: adds a delay, puts an HTTP client and the drift state in the API, and starts a run at every restart while the input is still drifting. Rejected.
- **Calling `POST /v1/runs` directly**: the body is strict (`deny_unknown_fields`), so the JSON of an alert manager is rejected, and `409 run_active` loses an alert that arrives during a run. Rejected.
- **A minimum interval between runs (`min_interval`)**: `consecutive` and `max_out` of the profile already filter isolated values. Deferred.
- **A message bus**: publishing the event on MQTT or NATS belongs to optional blocks, and must not be a requirement to retrain. Rejected.

## Consequences

- A drifting input, or an external alert, retrains the pipeline with nobody at a terminal.
- An event sent while the API is down is lost: there is no retry. A schedule in `triggers.schedule` still fires.
- A failed run is not repeated until the drift ends and starts again, or serve starts counting again (a restart or a package swap).
- With several sensors in the same input stream, one faulty sensor can put a column in drift. Raise `max_out`, or wait for windows per key ([#250](https://github.com/bighands2304/mallops/issues/250)).
- There is one token for the whole API, so whoever sends alerts can also read it. Give alerts a process with `--triggers` and without `--allow-write`.
