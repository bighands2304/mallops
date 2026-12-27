# 0019 — Shared `serve` command in `mallops-edge`

- Status: Accepted · 2026-12-27
- Refines: [0001](0001-modular-workspace.md), [0008](0008-edge-build-profiles-and-on-device-training.md)

## Context
[ADR-0008](0008-edge-build-profiles-and-on-device-training.md) asks for an inference-only `mallops-edge`. It has to serve a package exactly like `mallops serve`, without pulling the training blocks of `mallops-cli` into the device binary ([#38](https://github.com/bighands2304/mallops/issues/38)).

## Decision

### D1 — One implementation of `serve`
The `serve` command (flags, package resolution, `SIGHUP` reload) lives in the library of `mallops-edge`. The `mallops-edge` binary uses it, and `mallops-cli` depends on `mallops-edge` for `mallops serve`. `mallops-edge` is therefore published on crates.io with the other crates.

### D2 — `anyhow` in the `mallops-edge` library
The library uses `anyhow`, although libraries normally use `thiserror`: it is the common code of two programs, not a stable API.

### D3 — "No training" is checked on features
CI checks which features of `mallops-std` are active in the default build of `mallops-edge`: no `train-*`, `external`, `predict-external` or `evaluate`. It does not check crate names, because some training crates, such as `smartcore`, are also needed to predict.

### D4 — Contents of the profiles

| Profile of `mallops-std` | Features |
|---|---|
| `profile-edge` | `serve-mqtt` (with `serve-http`), `predict-smartcore`, `predict-onnx`, `preprocess-tabular` |
| `profile-server` | `ingest`, `preprocess-tabular`, `train-smartcore`, `evaluate`, `package`, `serve-http`, `predict-smartcore`, `predict-onnx` |

`predict-smartcore` and `predict-onnx` take the place of `predict-linfa` and `predict-tract` of ADR-0008 D1. The `online` and `fl` features of `mallops-edge` and the local metrics buffer are deferred to v0.4.

## Consequences
- `mallops serve` and `mallops-edge serve` cannot drift apart. The default edge build has no gRPC and no `--on-drift`; `mallops-cli` turns both on.
- The first release with `mallops-edge` needs the new crate set up on crates.io.
