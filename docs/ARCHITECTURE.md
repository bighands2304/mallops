# mallops — Architecture

> Companion to [SPEC.md](SPEC.md). Decisions are recorded in [adr/](adr/README.md).

## 1. Overview

```mermaid
flowchart LR
    subgraph User
        Y[mallops.yaml]
        L[Rust code]
    end
    subgraph Core["mallops-core"]
        P[Config parser + validator]
        G[DAG builder]
        R[Runtime / scheduler]
        REG[Block registry]
        S[(ArtifactStore trait<br/>local · memory)]
        LIN[Lineage events<br/>JSON sink]
    end
    subgraph Backends["Optional backends"]
        RS3[(S3 / GCS / Azure)]
        LS[SQLite · OpenLineage · MLflow]
    end
    S -.-> RS3
    LIN -.-> LS
    subgraph Blocks
        STD[mallops-std<br/>feature-gated]
        RS[User Rust blocks]
        W[WASM components]
        X[External process<br/>gRPC / CLI]
    end
    Y --> P --> G --> R
    L --> G
    REG --> R
    R <--> S
    R --> LIN --> S
    STD & RS --> REG
    W & X --> REG
```

The core knows only three things: **blocks**, **artifacts**, and **the graph** between them. Everything ML-specific lives in blocks.

Store and lineage are not blocks: blocks are *nodes* of the DAG, while store and lineage act on *every edge*. The core owns their **contracts** and a minimal default; every real backend is optional ([ADR-0006](adr/0006-store-and-lineage-contracts.md)).

## 2. Workspace layout

```
mallops/
├── crates/
│   ├── mallops-core/   # traits, artifacts, store & lineage contracts, config, runtime
│   ├── mallops-cli/    # `mallops` binary              (v0.1)
│   ├── mallops-std/    # standard blocks, feature-gated (v0.1)
│   └── mallops-edge/   # `serve` command + `mallops-edge` binary (v0.3); edge agent + FL (v0.4)
├── python/             # Python SDK for std/external (on PyPI as `mallops-py` from v0.3, imported as `mallops`)
├── docs/
└── examples/
```

Crates are created only when implemented. Splitting `mallops-std` into per-stage crates is deferred until compile times or dependency weight demand it ([ADR-0001](adr/0001-modular-workspace.md)).

| Crate | Depends on | Dependencies |
|---|---|---|
| `mallops-core` | — | Core allowlist: `tokio`, `serde`, `serde_json`, `blake3`, `tracing`, `thiserror`, `ulid`, `tempfile`; optional features: `yaml` (`yaml_serde`, default), `schema` (`schemars`), `conformance` (no extra dependency) ([ADR-0007](adr/0007-core-contracts-revision.md)) |
| `mallops-std` | core | workspace `blake3`, `serde`, `serde_json`, `tokio` (already in the graph via core); optional behind per-block Cargo features (`--no-default-features` pulls in no Arrow or Parquet crate): `ingest-csv` (`arrow-csv` `60`, `jiff` `1.1` with `default-features = false, features = ["std"]` (no time zone database) for `timestamp_format`), `ingest-parquet`, meta-feature `ingest = ["ingest-csv", "ingest-parquet"]` (default), `ingest-remote` (`_ingest`, `_store-cloud`, `object_store/http-base`, `futures-util` `0.3` with `default-features = false, features = ["alloc"]`, `tokio/time`; HTTPS via rustls + `ring` from `_store-cloud`, not `object_store/http`; `s3://`/`gs://`/`az://` use `store-s3`/`store-gcs`/`store-azure`), `ingest-mqtt` (`_mqtt`, `_ingest`), `storage-mqtt` (`_mqtt`, `_ingest`, `_read_parquet`), `serve-mqtt` (`serve-http`, `_mqtt`; all three sharing internal `_mqtt`: `rumqttc-v5-next` `0.35` with `default-features = false, features = ["use-rustls-ring"]`, `rustls`, `tracing`, `tokio/time`; dev: `rumqttd` `0.20`; [ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md), [ADR-0017](adr/0017-mqtt-blocks-refinements.md), [ADR-0018](adr/0018-mqtt-serving-transport.md)), `preprocess-tabular` (default; `arrow-ord` `60`, `arrow-select` `60`, internal SplitMix64+Fisher-Yates PRNG with no `rand`), `external` (`_ingest`, `_read_parquet`, `tracing`, `tokio` features `io-util`, `process`, `time`; Unix only: `nix` `0.32` with `default-features = false, features = ["signal"]` for a safe `killpg`), `predictor` (the `Predictor` contract and registry, no extra dependency), `predict-smartcore` (`predictor`, `smartcore` `0.7` with `default-features = false, features = ["std", "serde"]` — pulls in transitive `typetag`, `typetag-impl`, `erased-serde`, `inventory`, `typeid` in `mallops-std` only, [ADR-0010](adr/0010-smartcore-model-format.md)), `predict-onnx` (`predictor`, `tract-onnx` `0.23` with `default-features = false`, `tract-onnx-opl` `0.23`; serves `onnx` models in pure Rust — used by `profile-edge`, named `predict-tract` in [ADR-0008](adr/0008-edge-build-profiles-and-on-device-training.md)), `deploy-local` (`std/deploy.local`, Unix only: `package`, `nix`, `tokio` `process`/`net`/`time`/`io-util`, `tonic` with `channel` and `tonic-health` for the gRPC probe), `deploy-docker` (`std/deploy.docker`: `package`, `docker` CLI, same `tokio` features, `tonic` with `channel` and `tonic-health`), `predict-external` (Python worker over NDJSON; `tokio` features `io-util`, `process`, `time`), `train-smartcore` (`smartcore` `0.7` with `default-features = false, features = ["std", "serde"]`, `std_rand` disabled for determinism, plus `arrow-select` `60`; [ADR-0010](adr/0010-smartcore-model-format.md)), `evaluate` (`predictor`, `_ingest`, `arrow-select` `60`, no new dependency), `explain` (`evaluate`, `package`, no new dependency; enables `std/explain.permutation`, `std/explain.package`, `std/evaluate.*` and `std/package`), `package` (no extra dependency), `predict-batch` (`package`, `predictor`, `_ingest`, `_read_parquet`, `arrow-select` `60`, no new dependency), `predict-forecast` (`predict-batch`, `preprocess-tabular`, no new dependency; also enables `std/predict.batch`), `validate` (`_ingest`, `arrow-select` `60`, no new dependency), `join` (`_ingest`, `_read_parquet`, `arrow-select` `60`, no new dependency), the Arrow blocks all sharing internal `_ingest` (`arrow-array` `60`, `arrow-cast` `60`, `arrow-schema` `60`, `parquet` `60` with `default-features = false, features = ["arrow", "snap", "lz4", "flate2-zlib-rs", "zstd"]` — codecs are for reading external Parquet files while outputs stay uncompressed); `store-object` (`object_store` `0.14` with `default-features = false`; the `store` module with the in-memory backend), `store-s3` / `store-gcs` / `store-azure` (one cloud backend each, over internal `_store-cloud`: `object_store` features `reqwest` + `ring`, plus `reqwest` `0.13` with `rustls-no-provider` and `rustls` `0.23` with `ring`, so HTTPS is rustls + `ring` with no aws-lc or OpenSSL); `lineage-openlineage` (`reqwest`, `rustls`, `tracing`, `tokio/time`: no new dependency; not in `default`, enabled in `mallops-cli`; the `openlineage` module with `OpenLineageSink`), `lineage-mlflow` (`reqwest`, `rustls`, `tracing`, `tempfile`, `tokio/time`: no new dependency; not in `default`, enabled in `mallops-cli`; the `mlflow` module with `MlflowSink`), `schema` (optional `schemars`, derives `JsonSchema` on std types returned by the API, e.g. deployment records), `lineage-sqlite` (`rusqlite` `0.44` with `default-features = false, features = ["bundled"]`: SQLite compiled in, JSON1 included; not in `default`, enabled in `mallops-cli`; the `lineage` module with `SqliteSink`); package signatures (v0.3, [ADR-0020](adr/0020-package-signing.md)) are behind the `signing` feature, which adds `rustls` and `ring` `0.17` (`dep:ring`) as a direct dependency, already compiled in every build through rustls, and PEM parsing from `rustls::pki_types`; profiles that only combine the features above ([ADR-0019](adr/0019-shared-serve-command-in-mallops-edge.md) D4): `profile-edge` (`serve-mqtt`, `predict-smartcore`, `predict-onnx`, `preprocess-tabular`, `validate`) and `profile-server` (`ingest`, `preprocess-tabular`, `train-smartcore`, `evaluate`, `package`, `serve-http`, `predict-smartcore`, `predict-onnx`, `validate`); future features: `ort`, … |
| `mallops-cli` | core, edge (`serve-grpc`, `serve-on-drift`; no default features; provides `mallops serve`), std (features `external`, `train-smartcore`, `evaluate`, `explain`, `package`, `predict-batch`, `predict-forecast`, `validate`, `join`, `monitor-drift`, `monitor-profile`, `ingest-mqtt`, `storage-mqtt`, `predict-smartcore`, `predict-onnx`, `predict-external`, `serve-grpc` (implies `serve-http`), `serve-mqtt` (implies `serve-http`, `_mqtt`), `signing`, `deploy-local`, `deploy-docker`, `lineage-sqlite`, `lineage-openlineage`, `lineage-mlflow`, `schema`) | `clap` (`derive`), `anyhow`, `serde`, `serde_json`, `tracing-subscriber` (`fmt`), `tokio` (`rt-multi-thread`, `signal` for run cancellation on Ctrl-C, SIGTERM and SIGHUP, and for `serve` shutdown and SIGHUP reload); features `store-remote` (default: std `store-s3`, `store-gcs`, `store-azure`) and `ingest-remote` (default: std `ingest-remote`, `store-s3`, `store-gcs`, `store-azure`); `schemars` (direct, JSON Schemas of the `mallops api` responses), `axum` (`http1`, `json`, `tokio`: `mallops api`), `getrandom` (its generated token), `futures-util` (`default-features = false`: its event stream); dev: `insta`, `tempfile` |
| `mallops-edge` | core, std (`serve-mqtt`, `signing`, plus `profile-edge` by default; [ADR-0008](adr/0008-edge-build-profiles-and-on-device-training.md), the external-process feature it excludes now being `external`) | `clap` (`derive`), `anyhow` ([ADR-0019](adr/0019-shared-serve-command-in-mallops-edge.md) D2), `serde_json`, `tokio`, `tracing-subscriber` (`fmt`); features `profile-edge` (default), `serve-grpc`, `serve-on-drift` |

`mallops-std` exposes `pub fn register_std(registry: &mut BlockRegistry) -> Result<(), Error>`, registering only the blocks whose Cargo features are enabled and returning `Error::Validation` if a block id is already registered. `std/ingest.csv` and `std/ingest.parquet` share the internal `ingest` module: local paths (relative paths resolve against the process cwd, which `mallops run` sets to the directory of `mallops.yaml`) and, behind `ingest-remote`, remote URLs (`https://`, `http://`, `s3://`, `gs://`, `az://` via `object_store`, with `auth_secret` on HTTPS, `max_bytes`, `timeout_secs`, and `cache_by: content | etag`, default `content`; cloud credentials from the environment/provider chain; `@`/query/fragment rejected); expected `schema` columns (`bool | int64 | float64 | string | date32 | timestamp`, the last one stored as `Timestamp(ms, UTC)`; every `Timestamp` read or inferred is normalized to it); uncompressed `data.parquet` output with fixed `created_by: "mallops-std"` (`kind: dataset`, `format: parquet`; deterministic per `mallops-std` version, source schema/field metadata stripped); streamed BLAKE3 `extra_hash` in `CachePolicy::Deterministic` (for remote URLs with `cache_by: content`, `cache_policy` streams into `ctx.workdir()/source` and `run` reuses that file, so there is one download and no TOCTOU; with `cache_by: etag`, `cache_policy` uses `HEAD` and hashes `(source, strong ETag or version, size)` with fallback to content on weak/absent ETag and `GET` strong ETag on failed `HEAD`, while `run` downloads with `If-Match` and checks the received ETag to prevent TOCTOU, skipping the download on a cache hit); and `tokio::task::spawn_blocking` with between-batch `CancelToken` checks for file I/O and conversion. Known limitations are documented in [SPEC §3.1](SPEC.md#31-data-ingestion) (TOCTOU between `cache_policy` and `run` for **local paths only**, `Content-Length` required for HTTP(S), one download on a remote cache hit under `cache_by: content`, server trust under `cache_by: etag`, and the inferred CSV type `Null` outside the `schema:` subset).

Behind the `ingest-mqtt`, `storage-mqtt`, and `serve-mqtt` features (sharing the internal `_mqtt` module with `ConnectionExt` over `mallops_core::config::MqttConnection`, `rumqttc-v5-next` over `rustls` + `ring`, and an in-process `rumqttd` 0.20 test broker; [ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md), [ADR-0017](adr/0017-mqtt-blocks-refinements.md), [ADR-0018](adr/0018-mqtt-serving-transport.md)), `mallops-std` provides `std/ingest.mqtt` (`Stage::Ingest`, bounded QoS 1 persistent-session read into a Parquet `dataset`, manual acks after writing the draft, `CachePolicy::Uncacheable`; see [`std/ingest.mqtt`](reference/ingest.md#stdingestmqtt)), `std/storage.mqtt` (`Stage::DataStorage`, three optional inputs `dataset`/`features`/`metrics` with exactly one wired, clean session, `topic` template, QoS 0/1 with `PUBACK` wait, `metrics` output, `CachePolicy::Uncacheable`; see [`std/storage.mqtt`](reference/storage-mqtt.md)), and the MQTT 5 serving transport (`Server::run_mqtt`, [§7](#7-serving)).

Behind the `preprocess-tabular` feature, `mallops-std` provides the `preprocess` module implementing `std/preprocess.tabular`: `mod.rs` (config validation, dynamic `validation` output port via `resolve_ports`, and `spawn_blocking` orchestration; v0.1 loads the full input Parquet dataset into memory), `split.rs` (seeded SplitMix64 + Fisher-Yates row partitioning with `floor(n * ratio)` counts in `f64`, or time-ordered with `split.by`, ties pushed to the later partition), `series.rs` (unfitted time-series steps `lag`, `window`, `diff` on past rows per `(group_by, order_by)` series, row order preserved, replayed from `transform.json`), `calendar.rs` (unfitted `calendar` step: UTC `hour`/`weekday`/`day`/`month`/`day_of_year` and optional cyclic sin/cos from a `timestamp`/`date32` column, also replayed from `transform.json`), `steps.rs` (trait-free Arrow kernels for `filter`, `fit`, and `FittedStep::apply`), and `transform.rs`. `mallops-std` re-exports `FittedTransform` and `TRANSFORM_FILE` (`"transform.json"`) so `package` (#16) and `serve` (#17) can reload the canonical artifact `{"v":1,"target":…,"input":[…],"steps":[…]}` with `FittedTransform::from_dir` and replay the exact training preprocessing on Arrow batches (`apply_batch`, projecting onto `input` with type checks) or JSON inference rows (`apply_json`, target optional, missing non-target keys rejected, explicit `null` allowed, unknown keys ignored).

Behind the `validate` feature (`validate = ["_ingest", "_read_parquet", "dep:arrow-select"]`, not in `default`, no new dependency; enabled in `mallops-cli`), `mallops-std` provides `std/validate.tabular` (`Stage::Preprocess`, version `0.3.0` since v0.3, `CachePolicy::Deterministic`): it loads the input `data` Parquet in memory, evaluates all configured `schema`, `min_rows`, and per-column `checks` (`max_null_fraction`, `min`, `max`, `allowed`, `unique`; every data mismatch is a failed check rather than a runtime error), emits a deterministic `report.json` (`kind: metrics`) plus a pass-through `data` output (same payload and manifest, new `ArtifactId` via runtime-injected `parents`, ADR-0007 D3), and enforces `on_fail: fail | skip` (default `fail`, returning `Error::Validation` with report paths; `skip` returning `BlockOutcome::Skipped` so downstream consumers with required inputs are skipped; see [`std/validate.tabular`](reference/validate.md)). Since `#287`, when all checks pass it also emits `step` (`transform`, flavor `mallops-rules`, `rules.json`), and the same checks run on live rows ([ADR-0024](adr/0024-build-and-inference-pipelines.md) D2, D4): `rules.json` is read and checked before any model is loaded (writing needs `validate`; reading and checking rows also need `package`).

Behind the `monitor-drift` feature (`monitor-drift = ["_ingest", "_read_parquet"]`, not in `default`, no new dependency; enabled in `mallops-cli`), `mallops-std` provides `std/monitor.drift` (`Stage::Monitor`, version `0.1.0`, `CachePolicy::Deterministic`): it loads the `reference` and `current` Parquet inputs in memory, bins from `reference` only, computes PSI, two-sample KS or chi² per column (pure functions in `monitor/stats.rs`), writes `metrics.json` and `drift.json` as one `metrics` artifact and enforces `on_alert: continue | fail | skip` (see [`std/monitor.drift`](reference/drift.md)).

Behind the `monitor-profile` feature (`monitor-profile = ["_ingest", "_read_parquet"]`, not in `default`, no new dependency; enabled in `mallops-cli`), `mallops-std` provides `std/monitor.profile` (`Stage::Monitor`, version `0.2.0`, `CachePolicy::Deterministic`): it fits per-column bounds of the numeric columns of a `dataset` or `features` (`with.input: features`, excluding `metadata.target`) and writes `profile.json` as `step` (`kind: transform`, `format: json`, `flavor: mallops-profile`), which `std/package` bundles or an `inference` graph carries at any node and `mallops serve` checks (see [`std/monitor.profile`](reference/profile.md)).

Behind the `join` feature (`join = ["_ingest", "_read_parquet", "dep:arrow-select"]`, not in `default`, no new dependency; enabled in `mallops-cli`), `mallops-std` provides `std/join` (`Stage::Preprocess`, version `0.1.0`, `CachePolicy::Deterministic`): it loads the `left` and `right` Parquet inputs in memory, builds a hash map from the `right` key tuples (`int64`, `string`, `bool`, `date32`, `timestamp`; null keys never match), probes it in `left` order (`how: inner | left`, optional `validate: one_to_one | many_to_one` failing on duplicate keys) and materializes the result with `arrow_select::take`, so the output row order (`left`, then `right` for many-to-many) and `ArtifactId` are deterministic; `left` columns come first, then non-key `right` columns renamed with `suffix` on clashes (see [`std/join`](reference/join.md)).

Behind the `evaluate` feature, `mallops-std` provides `std/evaluate.classification`, `std/evaluate.regression`, and `std/evaluate.clustering` (version `0.2.0`) sharing a single `PredictorRegistry` populated via `register_std_predictors`: they load the `test` Parquet in memory, run one `predict_batch`, compute standard metrics (`metrics.json`) and emit `predictions` (Parquet, `metadata.role: "predictions"`), and enforce an optional quality gate (`min`/`max` thresholds and/or v0.2 `baseline` comparison against a registry model's `production` version within `max_regression`, with `extra_hash` keyed on the current production version and the node id when `baseline` is set; from a `mallops-graph` package it reads the entry `<node>.metrics` of `package.json`, else the only one; `skip` via `BlockOutcome::Skipped` with committed `metrics` and `predictions`, or `fail` via `Error::Block`; see [`std/evaluate`](reference/evaluate.md)).

Behind the `explain` feature (`explain = ["evaluate", "package"]`, not in `default`, no new dependency; enabled in `mallops-cli`), `mallops-std` provides `std/explain.permutation` (version `0.2.0`) and `std/explain.package` (version `0.1.0`), both `Stage::Evaluate`, `CachePolicy::Deterministic`, with the same code and `with:`, sharing the same `PredictorRegistry` and evaluation helpers as `std/evaluate.*` (and the shared internal `SplitMix64` PRNG in `rng.rs`): they run one baseline `predict_batch`, then for each explained unit (a `with.groups` group, permuted together, or an ungrouped column) × `n_repeats` shuffle it with a per-unit `blake3(seed ‖ unit_name)` stream and Fisher-Yates (`(1 + U · R)` calls, checking `ctx.cancel()` at each repeat). `std/explain.permutation` takes `model` and the transformed `test` features; `std/explain.package` takes `package` and a raw `data` dataset, permutes raw columns (`arrow_select::take`) and replays the `FittedTransform` on a blocking thread before each call (needs `preprocess-tabular` if the package has a transform; the target is never permuted, and panel `order_by`/`group_by` columns are excluded unless named in `with.groups` or `with.features`, and listed in `metadata.excluded`). Bad or unknown groups and features are `Error::Config`; a `with.target` that contradicts the data or the transform is `Error::Runtime`, as in `std/evaluate.*`. Both measure performance degradation (`mean` and population `std` with `ddof = 0`), and emit a flat `metrics.json` (`kind: metrics`, `metadata.role: "explanation"`, `metadata.ranking`, `metadata.positive` for binary classification; units are iterated by name, which does not affect the values; see [`std/explain`](reference/explain.md)).

Behind the `package` feature (no extra dependency), `mallops-std` provides the `package` module implementing `std/package` and re-exporting `Package`: it skips packaging when a wired `metrics` input carries `metadata.gate.passed == false`, materializes `model` and optional `preprocess`/`metrics`/`profile` via `store.fetch` into a deterministic `format: dir` layout with a self-contained `package.json` (embedded source manifests, `flavor`, and target-filtered `io_schema` validated for transform→model schema coherence), and exposes `Package::load(store, id, dest)` (calling `get` and `fetch`, without `store.verify`, then recomputing the `ArtifactId` of the materialized copy with `ArtifactId::compute_from_dir` before reading `package.json`, `StoreError::Corrupted` if it differs, and checking `package.json` against the manifest, leaving predictor and signature trust policy to consumers; see [`std/package`](reference/package.md)). `Package::load` and `resolve_for_block` (`predict.*`, `explain.package`) refuse a `mallops-graph` manifest before fetching the package; `serve`, `mallops-edge`, and `deploy.*` load it with `InferencePackage::load` instead.

The same feature provides the `inference` module ([ADR-0024](adr/0024-build-and-inference-pipelines.md) D2–D6, D9): `std/inference`, the declarations of `std/source.http`, `std/source.grpc` and `std/sink.reply` (`run` fails), and `InferencePackage`. One set of graph checks serves `validate_config`, `run` and the reader, so a package never holds a node that `validate` refuses; the only inference-only nodes accepted are source http and grpc, sink reply and `std/external` (with `files` and `outputs: {}`; `${env:…}` is allowed only in `command`, and its `files` are regular files without `..` or links, hashed into the cache key; a shared `std/external` with `files` and no model output emits a `step` of flavor `mallops-rows` with `step.json`, `files/` and `state/`). `run` also follows the columns from node to node, deriving `io_schema` (a list is empty if not known) and failing on a missing column at `inference.<id>.<port>`. `InferencePackage::load` recomputes the `ArtifactId` on the fetched copy, checks every node and recomputes `io_schema` and `metadata.inference`; a `schema_version: 1` package is refused with "run the pipeline again".

`inference/exec.rs` is the one executor of the graph (ADR-0024 D4, D7), internal, used by `serve` (`std/predict.batch`: #293). `Graph::load` takes a loaded `InferencePackage` and checks every node and flavor (`PredictorRegistry::get`, with its trust policy) before it loads any model; it runs preprocessing, models, `std/validate.tabular` rules (with the `validate` feature, `#287`), `std/monitor.profile` monitors (`#290`: rows pass through unchanged, flags are computed during `process` and recorded into each node's `Drift` only on `confirm`), and `std/external` script nodes (with the `external` feature, `#289`), and refuses unsupported nodes with ``this build cannot run `<use>` (node `<id>`)``. `Graph::process` passes the rows of a request through one node at a time in topological order and returns those for each sink: branches share the rows and rejoin by position, and a node that does not answer one JSON object per row fails. It has no side effects: nothing is counted or sent until `confirm`. Preprocessing, the rules and the selection of a model's columns run in `spawn_blocking`; cancellation is checked before each node and after the last. A `Failure` names the node and is a refusal (400, with the row index if it is a single row), a failure (500, whose text is only for the log) or a stop. A model is called through a `Call` function given by the caller: the server routes it through its queue.

Behind the `predict-batch` feature (`predict-batch = ["package", "predictor", "_ingest", "_read_parquet", "dep:arrow-select"]`, not in `default`, no new dependency; enabled in `mallops-cli`), `mallops-std` provides `std/predict.batch` (`Stage::Deploy`) sharing the same `PredictorRegistry` as `std/evaluate.*`: it loads a `package` via `Package::load` and a raw Parquet `data` dataset in memory, optionally replays the bundled `FittedTransform::apply_batch`, runs one `predict_batch`, and writes an uncompressed `data.parquet` (`kind: dataset`, `metadata.role: "predictions"`, `metadata.rows`) with columns `[keep_columns…, prediction, probability?]` (see [`std/predict.batch`](reference/predict-batch.md)).

Behind the `predict-forecast` feature (`predict-forecast = ["predict-batch", "preprocess-tabular"]`, not in `default`, no new dependency; enabling it also enables `std/predict.batch`; enabled in `mallops-cli`), `mallops-std` provides `std/predict.forecast` (`Stage::Deploy`) sharing the same `PredictorRegistry` as `std/evaluate.*` and `std/predict.batch`: it loads a `package` via `Package::load` and a raw Parquet `history` dataset in memory, derives `(order_by, group_by, required_rows)` from the bundled `FittedTransform`, validates history length, continuity, target type (`float64`), and absence of exogenous columns, loops `1..=horizon` recursively (appending future rows with `step_size`, replaying `FittedTransform::apply_batch`, calling `predict_batch`, and feeding predictions back as `target`), and writes an uncompressed `data.parquet` (`kind: dataset`, `metadata.role: "forecast"`, `metadata.rows`, `metadata.horizon`) with columns `[group_by…, order_by, step, prediction]` (see [`std/predict.forecast`](reference/predict-forecast.md)).

## 3. Core abstractions

Extensible public structs and enums are marked `#[non_exhaustive]` with dedicated constructors/builders so new fields and variants remain semver-compatible toward 1.0 ([ADR-0007](adr/0007-core-contracts-revision.md)).

```rust
/// Static description of a block: identity, version, I/O ports, optional config schema.
#[non_exhaustive]
pub struct BlockSpec {
    pub id: Cow<'static, str>,               // "std/external"
    pub version: Cow<'static, str>,          // "0.1.0" (included in cache key & lineage)
    pub stage: Stage,                        // Ingest, Preprocess, Train, …
    pub inputs: Vec<Port>,                   // name + kind + accepted formats/flavors (empty = any) + required
    pub outputs: Vec<Port>,
    pub config_schema: Option<serde_json::Value>, // JSON Schema of `with:`, decoupled from `schemars` (std: derived, feature `schema`)
}

#[non_exhaustive]
pub enum BlockOutcome {
    Produced(OutputDrafts),                  // runtime commits drafts to ArtifactStore
    Skipped { reason: String, outputs: OutputDrafts },
}

#[non_exhaustive]
pub enum CachePolicy {
    Deterministic { extra_hash: Option<Digest> },
    Uncacheable,
}

pub trait Block: Send + Sync {
    fn spec(&self) -> &BlockSpec;
    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> { Ok(()) }
    fn resolve_ports(&self, config: &serde_json::Value) -> Result<ResolvedPorts, Error> { /* default: spec ports */ }
    // `'a` on self and ctx: the future may use `ctx` (cancel, secrets, config, workdir).
    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>>;
    fn run<'a>(&'a self, ctx: &'a Context, inputs: Inputs) -> BoxFuture<'a, Result<BlockOutcome, Error>>;
}

/// `name` + `kind` + accepted `formats`/`flavors` (empty = any; several = any of them).
/// `required` defaults to `true`; `Port::optional()` clears it (read with `Inputs::try_get`).
#[non_exhaustive]
pub struct Port { pub name: Cow<'static, str>, pub kind: ArtifactKind,
    pub formats: Vec<Cow<'static, str>>, pub flavors: Vec<Cow<'static, str>>, pub required: bool }

/// Owned payload of an `OutputDraft` (`PayloadSource` borrows, so it cannot live in a draft).
/// The runtime must confine `File`/`Dir` paths inside `ctx.workdir()` before `put`.
#[non_exhaustive]
pub enum DraftPayload { File(PathBuf), Dir(PathBuf), Bytes(Vec<u8>), Files(BTreeMap<RelPath, Vec<u8>>) }

/// Given to each block during execution (runtime instruments `run()` with a tracing span).
/// Fields are private; blocks read them through accessors.
#[non_exhaustive]
pub struct Context { /* run_id, workdir, store, config, cancel, secrets, node_id */ }
impl Context {
    pub fn run_id(&self) -> RunId;
    pub fn workdir(&self) -> &Path;                          // scratch dir, also mounted for external blocks
    pub fn store(&self) -> &Arc<dyn ArtifactStore>;
    pub fn config(&self) -> &serde_json::Value;              // `with:` with `${env:…}` resolved; NEVER contains secrets
    pub fn cancel(&self) -> &CancelToken;                    // cooperative cancellation (`watch::Receiver<bool>`)
    pub fn secret(&self, name: &str) -> Result<Secret, Error>;
    pub fn node_id(&self) -> Option<&str>;                   // set by the runtime with `with_node_id`
    pub fn config_as<T: DeserializeOwned>(&self) -> Result<T, Error>;
}
// Blocks never touch lineage and never call `store.put()` for outputs:
// the runtime commits outputs, injects `parents`, validates ports, and emits lineage events.

#[non_exhaustive]
pub struct Artifact {
    /* id: ArtifactId,                          validated 32-byte canonical BLAKE3 digest
       manifest: Manifest,                      schema_version, kind, format, flavor, io_schema, metadata, parents */
}                                            // read through `id()` and `manifest()`

#[non_exhaustive]
pub enum ArtifactKind { Dataset, Features, Transform, Model, Metrics, Package, Blob }

#[non_exhaustive]
pub enum Error {
    InvalidArtifactId(String),
    InvalidDigest(String),
    InvalidPath(String),
    UnsupportedSchemaVersion { found: u32, expected: u32 },
    Config(String),
    Conflict(String),                        // lost a race with a concurrent change (retry), e.g. `models::register`
    Validation(Vec<ValidationError>),        // all problems of one pass; ValidationError { path, message }
    Store(StoreError),
    Runtime(String),
    Cancelled,
    Secret(String),
    Block { id: String, source: Box<dyn std::error::Error + Send + Sync> },
}

/// Runtime settings: `new(store)` defaults to available parallelism, `EnvSecretProvider`,
/// `std::env::temp_dir()`, a cancel token that never fires, one `JsonSink` on `store`,
/// `SystemTime::now`, `HostInfo::current()`, `git_commit: None` and `run_id: None`.
#[non_exhaustive]
pub struct RuntimeConfig {
    pub max_jobs: usize,                     // `--jobs`; 0 counts as 1
    pub store: Arc<dyn ArtifactStore>,
    pub secret_provider: Arc<dyn SecretProvider>,
    pub workdir_root: PathBuf,               // per-run temporary workdirs are created here
    pub cancel: CancelToken,                 // external cancellation, seen by blocks via ctx.cancel()
    pub no_cache: bool,                      // `--no-cache`: every node runs, no cache entry read or written
    pub lineage: Vec<Arc<dyn LineageSink>>,  // empty = `lineage: off`; YAML mapping lives in `mallops-cli`
    pub clock: fn() -> SystemTime,           // injectable for deterministic tests
    pub host: HostInfo,                      // recorded in `RunStarted`
    pub git_commit: Option<String>,          // `None` in core; set by `mallops run` via `git rev-parse HEAD`
    pub run_id: Option<RunId>,               // `None` = a new id per run; set by `mallops api`, which must know it first
}

pub struct Runtime { /* config */ }
impl Runtime {
    pub fn new(config: RuntimeConfig) -> Self;
    // Err only for runtime failures; node outcomes are in the summary.
    pub async fn run(&self, pipeline: &ValidatedPipeline) -> Result<RunSummary, Error>;
}

#[non_exhaustive]
pub struct RunSummary { pub run_id: RunId, pub nodes: BTreeMap<String, NodeSummary> } // is_success()

#[non_exhaustive]
pub struct NodeSummary {
    pub status: Status,
    pub duration: Duration,                  // zero if the node never started or its task panicked
    pub outputs: BTreeMap<String, ArtifactId>, // committed outputs by port
    pub reason: Option<String>,              // why skipped / cancelled
    pub error: Option<Error>,                // Failed node, or Error::Cancelled from a cancelled block
    pub cached: bool,                        // outputs served from the cache, block not run
}

#[non_exhaustive]
pub enum Status { Succeeded, Failed, Skipped, Cancelled }
```

- **Validation**: `PipelineConfig::validate(&BlockRegistry) -> Result<ValidatedPipeline, Error>` checks DAG, resolved ports, `with:` configs, `serve.package`, and `register` (`serve:` presence and `register.model` name) in one pass without running any block, aggregating `ValidationError { path, message }` (dotted paths such as `blocks.eval.in.test`, `serve.package`, `register.model`, see SPEC §5). `ValidatedPipeline` holds nodes in topological order (ties by id), each with its `Arc<dyn Block>`, `BlockConfig` and `ResolvedPorts`. `PipelineBuilder` builds the same `PipelineConfig` in Rust, available without the `yaml` feature, and `build(&registry)` goes through the same validator.
- **Reading to serve (ADR-0024 D16)**: `PipelineConfig::from_yaml_file_for_serving`, used by `mallops serve` and `mallops-edge serve`, resolves only `store.path` for a file with the sections and refuses `serve:` in it; `mallops serve` does not validate such a file. A file of the form of 0.2 is resolved in full (and validated by `mallops serve`, not by `mallops-edge`).
- **Secrets (`Secret`)**: opaque newtype whose `Debug`/`Display` renders `"***"` and which does not implement `Serialize`. Resolved on demand via `ctx.secret("NAME")` (backed in v0.1 by `MALLOPS_SECRET_<NAME>` env vars) and excluded from `config.json`, cache keys, `config_hash`, logs, and lineage.
- **`Predictor` placement**: in v0.1, the minimal `Predictor` / `LoadedPredictor` contract lives in `mallops-std` (shared by `evaluate`, `explain.*`, `predict.batch`, `predict.forecast`, and `serve`; see [§7 Serving](#7-serving)) and will be promoted to `mallops-core` before 1.0 once validated across backends ([ADR-0007](adr/0007-core-contracts-revision.md)).

No ML type appears in core signatures: tensors and dataframes are payload files or plugin-internal types. This is what keeps mallops library-agnostic ([ADR-0004](adr/0004-agnostic-artifacts-and-flavors.md)).

## 4. Execution model

```mermaid
sequenceDiagram
    participant CLI
    participant Core as Runtime
    participant Store
    participant B as Block
    CLI->>Core: run(mallops.yaml)
    Core->>Core: parse, validate config & resolved ports, topo-sort (PipelineConfig::validate)
    Core->>Core: emit RunStarted → sinks
    loop each ready node (parallel when independent)
        Core->>Core: emit BlockStarted → sinks (after job slot & cancel check)
        Core->>B: cache_policy(ctx)
        Core->>Core: cache key = hash(block id, version, config_hash, seed, input ids, extra_hash) [skipped if Uncacheable, cache: false or no_cache]
        Core->>Store: lookup(cache/<key>)
        alt cache hit (entry readable, all outputs exist)
            Core->>Core: outputs from entry, NodeSummary.cached = true, block not run
        else
            Core->>B: run(ctx, inputs) [instrumented with node span]
            B-->>Core: BlockOutcome (Produced drafts | Skipped)
            Core->>Store: put(manifest + parents, payload)
            Store-->>Core: ArtifactId
            Core->>Store: record(cache/<key>) [Succeeded only]
        end
        Core->>Core: emit ArtifactProduced (per output, incl. cache hit) + BlockFinished → sinks
    end
    Core->>Core: emit RunFinished → sinks
    Core-->>CLI: run summary
```

- Scheduler: nodes in topological order start as soon as all their upstream nodes have finished, as `tokio` tasks in a `JoinSet`, bounded by a `Semaphore` of `max_jobs` permits (`--jobs`); `spawn_blocking` for heavy CPU/hashing/filesystem work (+ `kill_on_drop` for external child processes). Each node runs through one function (`run_node`: job slot → cancel check → `BlockStarted` → instrumented `execute` (`Context` → `cache_policy` → cache lookup → on a miss load inputs with `store.get` → `block.run` → commit → cache record) → `ArtifactProduced` per output (including cache hits) → `BlockFinished`), the single place where caching (#8) and lineage (#9) hook in. Once the node holds a job slot and the run is not cancelled, `execute` is wrapped with `.instrument(info_span!("node", id, block))`; the span never lives in `Context`. Nodes that never start (stopped by `gate` as `Skipped` or `Cancelled`, or cancelled before starting) emit only `BlockFinished` with `duration: Duration::ZERO`. A block that panics makes its node `Failed` (`Error::Runtime`, duration 0) and emits `BlockFinished` instead of crashing the run. `RunStarted` is emitted before scheduling any node, and `RunFinished` after all nodes settle and the workdir is cleaned up.
- Cache (`runtime/cache.rs`): The cache is bypassed (no lookup, no record) when the node has `cache: false` or `RuntimeConfig::no_cache` is set; `cache_policy` is then not called. Otherwise `cache_policy` is asked (an error fails the node) and an `Uncacheable` policy bypasses it too. `extra_hash` must not depend on secret values (NFR-4). `cache_policy` may also be called outside a run by the new-data trigger probe (`mallops __probe-sources`, see [§7.3](#73-retrain-triggers)), so implementations must avoid side effects outside `ctx.workdir()`. A hit makes the node `Succeeded` with `NodeSummary::cached = true` and outputs from the entry; the block does not run and inputs are not loaded (the node span still exists). On a miss the node runs as usual and, only if `Succeeded`, `record` stores the entry; `Skipped`, `Failed` and `Cancelled` are never cached. A `record` error, or a store error during `lookup`, is a `tracing::warn!` (the lookup error counts as a miss and the entry is rewritten), never a node failure. An unreadable or other-version entry, or one referencing an artifact missing from the store (`exists`), is a miss and gets overwritten.
- Failure: a node whose block or commit fails is `Status::Failed` (with its `error`); all its descendants are `Cancelled` without running, with a reason naming the failed node. Independent branches still finish. Re-running resumes from cache.
- Skipping: `BlockOutcome::Skipped` (e.g. a failed quality gate) marks the node `Skipped`; outputs it still returns are committed. A consumer with any **required** input from a `Skipped` node, or whose required upstream output was not committed, is `Skipped` without running, even when its other inputs succeeded (fan-in). Optional inputs without a committed artifact are absent from `Inputs`. A failed or cancelled parent wins over a skipped one (`Cancelled`).
- Cancellation: cooperative through `RuntimeConfig::cancel`, the token blocks see as `ctx.cancel()`. Once it fires no new node starts (`Cancelled`, reason `run cancelled`); a block that returns `Error::Cancelled` is `Cancelled` with that error, not `Failed`. In-flight tasks are never aborted.
- Commit (`runtime/commit.rs`): drafts are checked before any `store.put`, and all violations are reported at once as `Error::Validation` with paths `out.<port>`: unknown output port, `Port::accepts_manifest` mismatch (kind/format/flavor), missing required output on `Produced` (optional on `Skipped`), `File`/`Dir` payloads that do not canonicalize inside the node workdir (no `..` or symlink escapes) or are not a regular file / a directory. `put` receives the canonical path; the window between check and `put` is accepted by the trust model (ADR-0007 D7). `manifest.parents` is replaced by the node's input ids, sorted and deduplicated. Payload content (nested symlinks, special files in a `Dir`) is rejected by the store during `put` (`ArtifactStore` contract); outputs of the same node committed before stay as unreferenced, immutable artifacts until a later GC.
- Workdir: each run creates a `tempfile::TempDir` (prefix `mallops-run-<run_id>-`) in `workdir_root` and canonicalizes it, so `ctx.workdir()` (one subdirectory per node, named by its index) is absolute and canonical even for a relative or symlinked root. Each node subdirectory is removed (best effort, `spawn_blocking`, a failure is a `warn`) as soon as its `execute` returns, so peak disk use is one workdir per running node; the run directory is removed with `spawn_blocking` when the run ends.
- Result: `run` returns `Err` only for runtime-level failures (e.g. the run workdir cannot be created); node outcomes go to the `RunSummary`.
- Sections `build` and `inference` (`pipeline/sections.rs`, [ADR-0024](adr/0024-build-and-inference-pipelines.md)): `validate()` turns them into the same DAG. The nodes are the blocks of `build`, with `config.in` filled from `build.<id>`, so scheduler, cache, hashes and lineage do not change. With `inference` it adds one node `inference` (`std/inference` from the registry, ports computed by the core, `with` = `{"nodes":{"<id>":{"use","in","with"?}}}`, `with` only for inference-only nodes and literal). Errors of `std/inference` are reported at `inference.<id>[.<port>]` or `blocks.<id>.with…`. The parser does none of this, as it needs no registry; it only keeps, for checking, a copy of the `with` outside `build` with the set variables resolved. `PipelineBuilder::inference` and `inference_block` produce the same config. `BlockRegistry::list` leaves `std/inference` out, and `__probe-sources` skips the automatic node. `PipelineConfig::package_ref()` is `inference.package` with the section, else `serve.package`; `run`, `register`, the API, `serve` and `sign` use it.
- Batch DAG only: `serve` is not a batch DAG node. `mallops run` executes `blocks:` (with the sections: those of `build`) and produces a `package` artifact; `mallops serve` consumes that package separately ([ADR-0007](adr/0007-core-contracts-revision.md)).

## 5. Plugin model

```mermaid
flowchart TB
    R[Runtime] --> N[Native Rust block<br/>explicit registry in v0.1]
    R --> W[WASM component<br/>wasmtime, sandboxed]
    R --> X[External process<br/>gRPC or CLI contract]
    X --> PY[Python / R / Julia / containers]
```

| Kind | Use when | Isolation | Overhead |
|---|---|---|---|
| Native | Rust, performance critical | none (trusted) | zero |
| WASM | portable, untrusted, light compute | strong (sandboxed, v0.5) | low |
| External | other languages, GPUs, heavy frameworks | process/container (trusted, not a sandbox) | process spawn + IPC |

Distribution ([ADR-0012](adr/0012-plugin-distribution.md)): WASM plugins are fetched from an OCI registry and pinned by digest; gRPC plugins ship as a container or a user installation.

- **Explicit registry in v0.1**: `BlockRegistry` is an explicit, instance-local map populated via `registry.register(...)`. `mallops-cli` registers the built-in `core/noop` block and calls `mallops_std::register_std(&mut registry)` (returning `Result<(), Error>` so duplicate block ids fail with `Error::Validation`). The deploy blocks are the one exception, registered with `register_deploy` (see [§7.1](#71-deploy-blocks)). This supersedes compile-time `inventory` registration from [ADR-0003](adr/0003-plugins-wasm-and-grpc.md) for v0.1 to avoid linker stripping and global test state ([ADR-0007](adr/0007-core-contracts-revision.md)). Blocks are keyed by their `spec().id`, parsed as a `BlockRef` (grammar in SPEC §5); registering an id twice returns `Error::Validation` and keeps the original, and `list()` returns specs sorted by id.
- **External CLI contract** (`std/external`, details in [reference](reference/external.md)): mallops materializes read-only inputs into the node workdir (the child's cwd), writes `inputs.json` and `config.json` (both `protocol_version: 1`; `config.json` never contains secrets) and runs `command` as `argv` (never `sh -c`) with a cleared environment (`env_clear` + allowlist: `PATH`, `SYSTEMROOT` on Windows, `MALLOPS_PIPELINE_DIR` only without `files`, the names in `env`, and `secrets` as env vars only), in its own process group killed on timeout or cancel (on Windows only the direct child is killed, grandchildren may survive). The command writes `outputs.json`; mallops validates every path with `RelPath`, rejects symlinks and accepts only regular files or directories before the runtime commits the outputs; a `dataset` or `features` output is Parquet unless it declares another `format`, and must hold a readable `data.parquet`. With `files` ([ADR-0024](adr/0024-build-and-inference-pipelines.md) D9) the command runs on a copy of them in `files/`, `config.json` carries `phase` (`"build"` here, `"inference"` in `serve`, `#289`), what the script learns goes in `state/`, and a block without a model output adds `step` (`mallops-rows`: `step.json`, `files/`, `state/`) for the package. The command is trusted, not sandboxed (ADR-0007 D7). The gRPC variant adds long-lived workers and streaming. See [ADR-0003](adr/0003-plugins-wasm-and-grpc.md).

## 6. Artifact store and lineage

Two kinds of "storage" exist and must not be confused:

| | Data storage blocks | Artifact store |
|---|---|---|
| What | Persist user data to lakes, DBs, feature stores | Hand artifacts from one block to the next |
| Where in the DAG | A node | Every edge |
| In the core | No (`mallops-std` / plugins) | Contract + `local` and `memory` impls |
| Optional | Yes | The backend is; the mechanism is not |

### 6.1 Artifact store

```rust
pub trait ArtifactStore: Send + Sync {
    // Immutable content-addressed artifacts (ArtifactId = canonical BLAKE3 digest)
    fn put(&self, manifest: Manifest, payload: PayloadSource<'_>) -> BoxFuture<'_, Result<ArtifactId, Error>>;
    fn get(&self, id: &ArtifactId) -> BoxFuture<'_, Result<Option<Artifact>, Error>>;
    /// Materialize the payload into `dest` (isolated writable copy locally; download + verify remotely).
    /// Never returns a writable path inside the store itself.
    fn fetch(&self, id: &ArtifactId, dest: &Path) -> BoxFuture<'_, Result<PathBuf, Error>>;
    fn verify(&self, id: &ArtifactId) -> BoxFuture<'_, Result<(), Error>>;
    fn exists(&self, id: &ArtifactId) -> BoxFuture<'_, Result<bool, Error>>;
    /// Committed artifacts with their write time, sorted by id (v0.2; default: StoreError::Unsupported).
    fn list(&self) -> BoxFuture<'_, Result<Vec<(ArtifactId, SystemTime)>, Error>>;
    /// Remove the whole artifact; idempotent (v0.2; default: StoreError::Unsupported).
    fn delete(&self, id: &ArtifactId) -> BoxFuture<'_, Result<(), Error>>;

    // Auxiliary metadata keyed by validated RelPath (cache index, lineage.json, runs/latest.json, v0.2 registry)
    fn put_meta(&self, key: &RelPath, data: &[u8]) -> BoxFuture<'_, Result<(), Error>>;
    /// Create-only write: true = written, false = key existed (v0.2; default: non-atomic get + put).
    fn put_meta_if_absent(&self, key: &RelPath, data: &[u8]) -> BoxFuture<'_, Result<bool, Error>>;
    fn get_meta(&self, key: &RelPath) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>>;
    fn list_meta(&self, prefix: &RelPath) -> BoxFuture<'_, Result<Vec<RelPath>, Error>>;
    fn delete_meta(&self, key: &RelPath) -> BoxFuture<'_, Result<(), Error>>;
}
```

- Validated types: `ArtifactId` (strict 64 lowercase hex) and `RelPath` (normalized POSIX UTF-8 relative path, no `..`, no root prefixes) prevent path traversal across all store operations.
- Immutability: `put` writes atomically (temp dir + idempotent rename), rejects symlinks and special files, and marks stored payloads read-only on `LocalStore` (`0444` files / `0555` dirs where supported). `fetch` always materializes an isolated writable copy into `dest` so no block can mutate stored artifacts in place. An artifact is never modified, only removed whole by `delete` (garbage collection, `#130`); `delete` turns `exists` false first (a rename into `.tmp/del-*` on `LocalStore`, the manifest first on `ObjectArtifactStore`) and is not safe concurrently with a `put` or `fetch` of the same id ([ADR-0013](adr/0013-store-delete-list-and-cas.md)).
- Metadata durability (`LocalStore`): `put_meta` replaces a key atomically (staged in `.tmp/` + rename), which survives a process crash. Only `put_meta_if_absent` (registry versions, never rewritten) and the `runs/latest.json` pointer are also fsynced (file and parent directories), so they survive a power loss; other keys (lineage, cache entries, run configs, stage transitions) may be empty or stale after one on file systems without ext4's `auto_da_alloc`, since an fsync per lineage event would cost more than it protects. `put_meta_if_absent` publishes with a hard link, which fails atomically if the key exists; there is no fallback on file systems without hard links (FAT32/exFAT, some FUSE/SMB mounts): it fails with `StoreError::Io`, because `create_new` + write would let concurrent readers see a partial file.
- Core implementations: `LocalStore` (filesystem, default, `./.mallops`, resolved by the CLI relative to the directory of `mallops.yaml`) and `MemoryStore` (ephemeral; tests and throwaway runs).
- Remote: `ObjectArtifactStore` in `mallops-std` (module `store`, ADR-0006) over the `object_store` crate: S3, GCS, Azure and an in-memory backend, one feature per backend (`store-s3`, `store-gcs`, `store-azure`; HTTPS via rustls with the `ring` provider, no aws-lc or OpenSSL). It has the same layout as `LocalStore` under a key prefix. `put` is idempotent on an existing id: payload files are uploaded first and `manifest.json` last, and the manifest is the commit. `fetch` and `verify` download and recompute the `ArtifactId`, so a tampered object is `StoreError::Corrupted`. `list` is one delimiter listing plus a `HEAD` of each manifest (its `last_modified` is the write time); `put_meta_if_absent` is a `PutMode::Create` put (S3, GCS, Azure; a backend without it gives `StoreError::Unsupported`). Credentials come only from the environment / provider chain, URLs with user info are rejected. The payload helpers (`mallops_core::store::payload`) are public in `mallops-core`; the conformance suite (`mallops_core::store::conformance::check_store`) is public behind the `conformance` feature (off by default, so production builds do not compile it): a backend crate enables `mallops-core = { …, features = ["conformance"] }` in its `[dev-dependencies]` and runs the same tests. Anything else is a plugin.
- What depends on it: data hand-off between nodes and processes, caching (`cache/<key>.json`), resume via cached re-runs, `JsonSink` (`runs/<run-id>/lineage.json`), run configs (`runs/<run-id>/config.json`), latest run pointer (`runs/latest.json`), model registry (v0.2), and package signatures (v0.3).
- Layout (`LocalStore`; `ObjectArtifactStore` uses the same keys under its prefix, with `artifacts/<hash>/payload/…` and `artifacts/<hash>/manifest.json`): `artifacts/<hash>/…`, `meta/cache/<key>.json`, `meta/runs/<run-id>/lineage.json`, `meta/runs/<run-id>/config.json`, `meta/runs/latest.json`, `meta/signatures/<id-hex>/<key-id>.json` (detached package signature `{schema_version, alg, signature}`, `key_id` = BLAKE3 of the raw public key; v0.3, [ADR-0020](adr/0020-package-signing.md)), `meta/registry/<model>/<n>.json` (immutable version: `{"v":1,"package","run","registered_at"}`) and `meta/registry/<model>/stages/<ulid>.json` (append-only stage transition `{"v":1,"version","stage"}`, state = replay in ULID order, malformed entries are `StoreError::Backend`; v0.2, [ADR-0011](adr/0011-model-registry.md)), `.tmp/` (staging of writes and trash of `delete`, `LocalStore` only: `ObjectArtifactStore` has no staging area, its `manifest.json` written last is the commit). The registry is a garbage-collection root through the `package` field of each version (`#130`). `models::register` writes the version key with the create-only `put_meta_if_absent`, so concurrent registers of one model never overwrite a version (the loser gets `Error::Conflict` "retry"; [ADR-0013](adr/0013-store-delete-list-and-cas.md)); promotions need no CAS (append-only ULID transitions).
- Run config (`runs/<run-id>/config.json`): written by `mallops run` (`mallops-cli`, not `mallops-core`) via `put_meta` immediately after `Runtime::run` returns and before summary output, failure exit, or the skipped branch — so it is recorded for every run status (`Succeeded`, `Failed`, `Skipped`, `Cancelled`; omitted only if `Runtime::run` returns `Err` and produces no `RunId`). Stored as `{"v":1,"pipeline":"<name>","blocks":…,"env":{…}}` (`v` stays `1`; with the sections also `build` and `inference`, and `env` has only the variables used in the `with` of the blocks in `build`): `blocks:` (`use`, `in`, `with`, `cache`, `seed`) is serialized as written in `mallops.yaml` (`${env:…}` and `${secret:…}` stay literal), while `env` (always present on new runs, even `{}`; absence identifies an older `config.json`) is a sorted map of `(NAME, value)` for every `${env:NAME}` referenced in block `with:` string values, captured from the same `std::env::var` lookup used during YAML load (in the form of 0.2: `store.path`, `lineage[*].with`, `use`, `in`, and unused variables are excluded; `${secret:…}` is never recorded, and `MALLOPS_SECRET_*` names are excluded with a `warning:` on stderr). Write errors log `warning:` on stderr and never fail the run (warn-only).
- Latest run pointer (`runs/latest.json`): written by `mallops run` via `put_meta` only when every node is `Succeeded` (with `inference`: no failure and the node `inference` produced the package, whatever else was skipped), as `{"v":1,"pipeline":"<name>","run":"<run-id>","outputs":{"<node>":{"<port>":"<artifact-id>"}}}` (deterministic `BTreeMap` key ordering). Without `inference`, runs with `Skipped` nodes leave any previous `runs/latest.json` untouched, print `latest.json not updated: <S> skipped`, and exit `0`; failed runs leave it untouched and exit `1`.
- Cache key (`cache_key`, domain-separated BLAKE3): block id, `BlockSpec.version`, `config_hash` (canonical JSON of `with:`, secrets stay as literal `${secret:NAME}` so rotating a value does not invalidate), `seed`, the sorted `(port, input artifact id)` pairs, and `extra_hash` of `CachePolicy::Deterministic`. Node id and `use:` are not part of it. Entry: `cache/<key-hex>.json` = `{"v":1,"outputs":{"<port>":"<artifact-id>"}}`, stored through `put_meta`.
- Garbage collection (`mallops gc`, v0.2, `#130`; roots, options and limits: [`mallops gc`](reference/cli.md#mallops-gc), [Artifact stores](reference/store.md#garbage-collection)): mark-and-sweep in the CLI over `ArtifactStore::list` / `delete`, fail-closed under `--delete`. Two explicit design choices:
  - **Cache entries are not roots** (deviation from the original `#130` issue text): every cacheable output writes a `cache/<key>.json` entry, so treating cache entries as roots would prevent cached artifacts from ever being collected. Instead, `--delete` removes `cache/*.json` entries pointing to missing artifacts (`delete_meta`); `lookup` already treats missing artifacts as a miss. It also removes the signatures of the deleted artifacts. Lineage and `runs/<id>/config.json` are kept (pruned runs remain visible in `mallops runs list`).
  - **No concurrency lock in v0.2** (explicit choice with respect to [ADR-0013](adr/0013-store-delete-list-and-cas.md) Consequences, which noted `#130` could introduce a lock): `mallops gc` must not run concurrently with an active pipeline run on the same store. `--grace` (default `1h`) protects recently written artifacts and `.tmp/` entries (purged on `LocalStore` via `LocalStore::purge_tmp(older_than)`), but does not cover deduplicated `put`s of old artifacts, cache hits, or long single-file writes whose `.tmp/` mtime does not advance. Locking is deferred to a follow-up; orphaned payload keys on `ObjectArtifactStore` are not managed.

### 6.2 Lineage

```rust
/// Wall-clock instant; serializes as RFC 3339 UTC with millisecond precision.
pub struct Timestamp(SystemTime);

#[non_exhaustive]
pub struct HostInfo {
    pub os: String,              // std::env::consts::OS
    pub arch: String,            // std::env::consts::ARCH
    pub hostname: String,        // HOSTNAME / COMPUTERNAME env var, or "unknown"
    pub mallops_version: String, // CARGO_PKG_VERSION
}

#[non_exhaustive]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum LineageEvent {
    #[non_exhaustive]
    RunStarted {
        run: RunId,
        timestamp: Timestamp,
        pipeline_hash: Digest,
        git_commit: Option<String>,
        host: HostInfo,
    },
    #[non_exhaustive]
    BlockStarted {
        run: RunId,
        timestamp: Timestamp,
        node: String,
        block: BlockRef,         // serialized via Display as a string (e.g. "std/external")
        block_version: String,
        config_hash: Digest,
        seed: Option<u64>,
        inputs: Vec<ArtifactId>,
    },
    #[non_exhaustive]
    ArtifactProduced { run: RunId, timestamp: Timestamp, node: String, artifact: ArtifactId },
    #[non_exhaustive]
    BlockFinished {
        run: RunId,
        timestamp: Timestamp,
        node: String,
        status: Status,          // snake_case: succeeded | failed | skipped | cancelled
        duration: Duration,      // serialized as `duration_ms: u64`
        cached: bool,
    },
    #[non_exhaustive]
    RunFinished { run: RunId, timestamp: Timestamp, status: Status },
}

pub trait LineageSink: Send + Sync {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>>;
}
```

- The runtime is the only producer: it alone sees the whole graph. Blocks stay unaware of lineage.
- Document format (`JsonSink`): writes `runs/<run-id>/lineage.json` through `ArtifactStore::put_meta` (on `LocalStore`: `meta/runs/<run-id>/lineage.json`) as `{"v":1,"run":"<run-id>","events":[...]}`. Events use an internally tagged `snake_case` `"event"` field (`run_started`, `block_started`, `artifact_produced`, `block_finished`, `run_finished`); `timestamp` is RFC 3339 UTC with millisecond precision (`YYYY-MM-DDTHH:MM:SS.mmmZ`, computed from `UNIX_EPOCH` without an external date crate); `BlockStarted.block` serializes as a string; `BlockFinished.duration` serializes as `duration_ms` (`u64`); `Status` serializes in `snake_case`. `JsonSink` buffers events per run and rewrites the file on every event so it remains valid JSON after a process crash (not fsynced, see §6.1), freeing the run's buffer on `RunFinished`.
- Configuration (`RuntimeConfig`): `lineage` defaults to `[JsonSink::new(store)]` (empty `Vec` disables lineage, corresponding to `lineage: off`; `mallops-cli` maps `off` → `vec![]` and `sink: json` → `JsonSink::new(store)`, `sink: sqlite` → `SqliteSink::open(path)`, `sink: openlineage` → `OpenLineageSink::new(…)`, `sink: mlflow` → `MlflowSink::new(…)`, rejecting unknown sinks in `validate`, `run`, and `store verify`), `clock` defaults to `SystemTime::now` (injectable for deterministic tests), `host` defaults to `HostInfo::current()` (reads `HOSTNAME`, falling back to `COMPUTERNAME` or `"unknown"` — env-only, no unsafe/libc), and `git_commit` defaults to `None` in the core library (`mallops run` populates it via best-effort `git rev-parse HEAD` in the directory of `mallops.yaml` with stderr suppressed; never spawned by `validate`, `graph`, or `store verify`).
- `pipeline_hash`: `blake3::derive_key("mallops pipeline v1", ...)` over the canonical JSON array of validated nodes in topological order (`id`, `use`, `BlockSpec.version`, `config_hash`, `in`, `seed`).
- Event order and statuses:
  - Started node: `BlockStarted` → one `ArtifactProduced` per output in `NodeSummary.outputs` → `BlockFinished`. Cache hits still emit `BlockStarted`, `ArtifactProduced` for every cached output, and `BlockFinished` with `cached: true`.
  - Node that never starts (stopped by `gate`, cancelled before starting, or unscheduled): only `BlockFinished` with `duration_ms: 0` and `cached: false`.
  - Panicking node task: `BlockStarted` (already emitted) followed by `BlockFinished` (`status: "failed"`, `duration_ms: 0`, `cached: false`).
  - `RunFinished.status`: `Cancelled` if `RuntimeConfig::cancel` fired, else `Succeeded` if `RunSummary::is_success()`, else `Failed`.
- Dispatch and fault isolation: every event is sent to each sink in `RuntimeConfig::lineage` in order; if a sink returns `Err`, the runtime logs `tracing::warn!` and continues to the remaining sinks — a failing sink never fails the run.
- Conformance suite (behind the `conformance` feature of `mallops-core`, enabled in `dev-dependencies` of the crate that tests a sink): `mallops_core::lineage::conformance::check_sink` verifies a full event sequence covering all four `Status` variants and interleaved concurrent runs (supporting both read-back and write-only sinks), reused by `SqliteSink`, `OpenLineageSink`, `MlflowSink` and by future sink backends.
- `SqliteSink` (`mallops-std`, feature `lineage-sqlite`, [reference](reference/lineage.md)): `open(path)` sets `busy_timeout` 5 s, enables WAL and creates schema v1 under `BEGIN IMMEDIATE` (`PRAGMA user_version`; any version other than 1 is an `Error::Config`); `events(id, run, event, body)` stores each event as its `serde_json` body, with views `runs` and `artifacts`; `record` serializes first, then runs one autocommit `INSERT` in `spawn_blocking` on an `Arc<Mutex<Connection>>`. Two sinks (or processes) on one file are safe; WAL excludes network filesystems. `mallops-cli` maps `sink: sqlite` → `SqliteSink::open`, and an open failure is a startup error. For read-only inspection (`mallops runs`), the module also exposes `read_events(path: &Path) -> Result<Vec<String>, Error>` (`SELECT body FROM events ORDER BY id`, `SQLITE_OPEN_READ_ONLY`, missing file → `Error::Config("lineage db not found: …")`, `user_version != 1` → error).
- `OpenLineageSink` (`mallops-std`, feature `lineage-openlineage`, [reference](reference/lineage.md#openlineage)): stateless 1:1 mapping of each event to an OpenLineage 2-0-2 `RunEvent` (`runId` = UUIDv8 from BLAKE3 `derive_key("mallops openlineage run v1", run[+"\0"+node])`; datasets named by hex `ArtifactId`). `record` must not block on the network: it `try_send`s the serialized body into a bounded channel (1024) read by a worker task spawned lazily on the caller's `tokio` runtime at the first event (one sink must not be reused across runtimes; one `POST` per event, no retry); on `RunFinished` it flushes with a `2 × timeout_secs` deadline. `record` returns `Ok` for a full queue or an unreachable endpoint: a full queue drops the event and counts it (the first failure of the run, a drop or a delivery error, is logged; the rest are only counted) in the final warning. It returns `Err` only if the event cannot be serialized. The Bearer token secret is resolved in `mallops-cli` (`build_lineage`, `EnvSecretProvider`) and only allowed over `https` or loopback `http`. Best effort by design (Ctrl-C and outages lose events). `mallops-cli` maps `sink: openlineage` and an error is a startup error `lineage sink openlineage: <cause>`.
- `MlflowSink` (`mallops-std`, feature `lineage-mlflow`, [reference](reference/lineage.md#mlflow)): maps events onto the MLflow REST API 2.0: `run_started` → parent `runs/create` plus `log-batch` of run-level params configured via `MlflowSink::with_run_params` (in `mallops-cli`, the recorded block `with:` `${env:NAME}` values passed as `env.<NAME>`, excluding `MALLOPS_SECRET_*` and never `${secret:…}`; the sink itself is unaware of "env" and applies the same key validation, 500-char truncation, dropped-param counting, and 100-per-batch chunking as node params), `block_started` → nested run (`mlflow.parentRunId`) plus `log-batch` of the node's `with:` as params (taken by `mallops-cli` from the config **as written in the YAML**, so `${env:…}` and `${secret:…}` stay literal on nested runs; the `mallops.config_hash` tag reflects the interpolated `with:`), `artifact_produced` → the worker reads `kind: metrics` artifacts from the `ArtifactStore` (`metrics.json`; larger than 1 MiB is ignored, but the whole artifact is fetched first), `block_finished` → tag `mallops.outputs` and the node metrics (`log-batch`) + `runs/update` (`skipped` is `FINISHED`, `cancelled` is `KILLED`), `run_finished` → metrics copied on the parent as `<node>.<metric>` + `runs/update` of the parent. Param and metric keys (nested and parent) go through the key mapping of [reference/lineage.md](reference/lineage.md#mlflow) (rejected characters become `_`, then validation and dedup). It is stateful (experiment id, run ids per run, cleared at `run_finished`) but follows the same delivery model as `OpenLineageSink`: bounded queue (1024), lazy sequential worker, no retry, drain with a `2 × timeout_secs` deadline that leaves the parent `RUNNING` if it expires, `record` always `Ok` (full-queue drops are counted like failed deliveries). Bearer token from `token_secret` resolved in `mallops-cli` (`https` or loopback `http`). `mallops-cli` maps `sink: mlflow`; an error is a startup error `lineage sink mlflow: <cause>`.
- Caching does **not** depend on lineage: it uses artifact hashes and `cache/<key>.json` in the store.

## 7. Serving

Serving runs outside the batch DAG via `mallops serve [PACKAGE_ID | model:<name>@<version|stage>]` (using the package artifact produced by `mallops run` via the top-level `serve:` section of `mallops.yaml`, an explicit artifact id, or a model registry reference). Transports: HTTP (v0.1), gRPC (v0.2) and MQTT 5 (v0.3, `serve.transport: mqtt`: request topic in, prediction topic out, see [ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md) and [ADR-0018](adr/0018-mqtt-serving-transport.md)).

```mermaid
flowchart LR
    C[Client] -->|HTTP/gRPC/MQTT| S[mallops serve]
    S --> T[Preprocess transform<br/>from package]
    T --> P{Predictor by flavor}
    P --> SC[smartcore]
    P --> O[ort]
    P --> TR[tract]
    P --> CA[candle]
    P --> EXT[external Python worker]
    S --> M[metrics / logs]
```

In v0.1, the minimal `Predictor` contract lives in `mallops-std` (shared by `evaluate`, `explain.*`, `predict.batch`, `predict.forecast`, and `serve`) before promotion to `mallops-core` ahead of 1.0 ([ADR-0007](adr/0007-core-contracts-revision.md)):

```rust
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PredictInput {
    Json(serde_json::Value),
    Bytes { content_type: String, data: Vec<u8> },
}

pub trait Predictor: Send + Sync {
    fn flavors(&self) -> &[&str];
    fn executes_code(&self) -> bool;
    fn load<'a>(
        &'a self,
        artifact: &'a Artifact,
        payload_dir: &'a Path,
    ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>>;
}

pub trait LoadedPredictor: Send + Sync {
    fn predict(&self, input: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>>;
    fn predict_batch(
        &self,
        inputs: Vec<PredictInput>,
    ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>>;
}
```

Consumers resolve a predictor through `PredictorRegistry`, which registers predictors by flavor atomically and enforces trust policy: flavors where `executes_code()` is `true` (such as `sklearn-pickle`) are rejected by `PredictorRegistry::get` with `Error::Config` unless `trust_unsafe_flavors` is explicitly passed (CLI: `--trust-unsafe-flavors`). The long-lived worker process shared by `ExternalPythonPredictor` and inference script nodes lives in `crates/mallops-std/src/rows_worker.rs` (`RowsWorker`: NDJSON v1 over stdin/stdout, one request at a time, own process group on Unix, 4 KiB stderr tail with `Redactor` masking secret values, `reject`/`error` keeping the worker alive while invalid replies/crashes/timeouts kill it for restart on the next request, and `CancelToken` cancellation while queued or restarting without writing to the child). See the full [Predictor contract reference](reference/predictor.md).

Behind the `serve-http` (HTTP/1.1 over `axum`), `serve-grpc` (v0.2, `#129`; implies `serve-http`, gRPC over `tonic` / `tonic-health` / `tonic-prost`), and `serve-mqtt` (v0.3, `#37`; implies `serve-http` and `_mqtt`, MQTT 5 over `rumqttc-v5-next`) features, `mallops-std` provides `mallops_std::serve` (`ServeOptions`, `Server`, `ServeHandle`):

- **HTTP request flow (`Server::run`):** `GET /health` (liveness; `200 OK` even during initial load with `package`/`flavor: null`) and `GET /ready` (readiness; `503 {"status":"loading"}` before initial load, `200 OK` once loaded and throughout hot-swaps) both bypass auth, timeout, and concurrency limits so probes stay responsive under load. `POST /predict` passes through metadata-only logging → timeout (`504`) → optional constant-time BLAKE3 bearer auth (`401`, before body read) → semaphore concurrency permit (`503`) → body size limit (`413`) → JSON decode → optional `FittedTransform::apply_json` → `LoadedPredictor` (or through the dynamic batcher when `max_batch_size > 1`); before the initial package finishes loading, `/predict` returns `503 {"error":"package not loaded"}`. JSON decode and transform run on a blocking thread and the predictor call in a task of its own (CPU-bound predictors move their work to blocking threads), each owning the concurrency permit: a `504` drops the request, not the computation, which keeps the permit until it ends, and `Server::run` / `Server::run_grpc` return once every permit is back, waiting at most 30 s (then a warning with the number of computations still running).
- **gRPC request flow (`Server::run_grpc`, v0.2):** serves one transport per process using the same `Server` state, `Guard` (constant-time BLAKE3 bearer auth on `authorization: Bearer <token>` metadata, concurrency semaphore, server timeout), trust gate, dynamic batcher, and JSON inference path. The protobuf contract lives in `proto/mallops/v1/predictor.proto` (`mallops.v1.Predictor/Predict` with `PredictRequest`/`PredictResponse { bytes json = 1 }`, same JSON object/array payloads as `POST /predict`), with generated Rust code committed under `crates/mallops-std/src/serve/pb/` (no `build.rs` or `protoc` required; a drift test checks generated output with `protox` + `tonic-prost-build`). Standard `grpc.health.v1.Health` initializes both `""` and `"mallops.v1.Predictor"` to `NOT_SERVING` before accepting connections and flips both to `SERVING` on the first successful `swap` via a `tokio::sync::watch` signal (staying `SERVING` across hot-swaps, unauthenticated and exempt from limits). Errors map to `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `OUT_OF_RANGE` (`tonic` `max_decoding_message_size` set to `max_body_bytes`), `UNAVAILABLE`, `DEADLINE_EXCEEDED` (server timeout or client `grpc-timeout`), and `INTERNAL` (generic message); each `Predict` call that reaches the handler emits a metadata-only `tracing::info!` log (`/mallops.v1.Predictor/Predict`, `code`, latency, bytes); requests rejected by `tonic` before the handler (`OUT_OF_RANGE`, client `grpc-timeout`) are not logged, and the size limit applies before auth. Plaintext HTTP/2 without TLS (terminated at a reverse proxy) and no server reflection.
- **MQTT request flow (`Server::run_mqtt`, v0.3, [ADR-0018](adr/0018-mqtt-serving-transport.md)):** validates `MqttConfig` (filter, `qos` 0/1, `{topic.N}` bounds, no loop with `request_topic`, `error_topic` required without `response_topic`, no placeholders in `drift_topic`) and connects using `ConnectionExt` + `SecretProvider`. A dedicated task owns `EventLoop` and only calls `poll()` in a loop (never in `select!`, since `poll()` is not cancel-safe while writing), forwarding events to a non-blocking dispatcher (`try_*` against a client channel of capacity ≥ `2 × max_queued` + margin, where `max_queued = max(max_concurrency, 128)`; at the limit only incoming QoS 0 requests are dropped, while QoS 1 stays bounded by `receive_maximum`). Subscribes at QoS 1 with `RetainForwardRule::OnNewSubscribe` only once `Shared.loaded` signals, logs an `INFO` line on `SUBACK`, and re-subscribes after every reconnect (rejected `SUBACK` is fatal). Each request task awaits `acquire_owned` outside the guard timeout (never `503`), runs `answer()` with the same JSON/transform/predictor/batching path as `/predict`, checks the broker's `CONNACK` `max_packet_size` before publishing (oversized responses send a `500` to `error_topic`; a broker rejection of a configured topic is fatal only without `{topic.N}` placeholders; undeliverable errors whose rendered `error_topic` is invalid or rejected, or that still exceed `max_packet_size` without properties warn without the topic, count in metrics, and ack), copies `correlation_data` (or attaches `request_topic` and `request_packet_id` user properties), and emits one `INFO` log line without topic or body. `PUBACK`s are sent from a FIFO queue strictly in arrival order (`MQTT-4.6.0-2`) only after the response/error is published/acked, with a generation counter dropping stale acks across reconnects. Reconnects use backoff up to 30 s (5 consecutive drops with in-flight work and no progress — neither a broker `PUBACK` nor a completed request — is fatal); shutdown stops accepting new requests, drains in-flight ones up to 30 s, publishes, acks, and sends `DISCONNECT`. Online drift transitions publish best-effort JSON events to `drift_topic`. An optional `metrics` `TcpListener` serves `/metrics` and `/monitor` over HTTP with the same bearer token and shutdown.
- **Inference graph (v0.3, `#286`):** a loaded state holds either a package of 0.2 or the `Graph` of a `mallops-graph` package; both are reached through the same transports, limits and swap. There is one model-call queue for the server, and only model calls go in it, so with batching the graph must have exactly one model node. A queued call owns its `Arc<Model>`, which keeps the predictor and the directory of the package: a swap or a caller that timed out does not remove files still in use.
  - **Permissions (ADR-0024 D14):** `inference/trust.rs` (`Summary::parse`, `Summary::check`) is shared by `ServeOptions::allow` and `std/deploy.*` to compare `metadata.inference` with `trust_unsafe_flavors`, `trust_package_io` and (for `serve`) the required signature, returning the refused items so each caller appends its own hint. It runs twice: on the manifest before the download, and again on the summary that `InferencePackage::load` recomputes from the contents, because the first manifest is not verified. An unknown or missing field of the summary is an error.
  - **Swap:** the loaded graph keeps its source and sinks (`{id: {use, with}}`, variables not resolved) and its summary. A new package is refused, and the old one stays, if it changes the kind of package, those ends, asks for more `env`, secrets, connections or TLS files, or breaks batching.
  - **Script nodes (`inference/script.rs`, `#289`, behind feature `external`):** `PreparedScript::prepare` validates config, resolves `${env:…}` in `command` (single-pass, re-checking `./` arguments against `files`), resolves declared `env` and `secrets` via `ServeOptions::secrets` (failing before any workdir or process is created), and collects required columns per connected input port. `PreparedScript::start` materializes a `0700` workdir under `<tempdir>/work/NNN` (outside the verified package copy) with executable `files/`, read-only `state/` (created empty if missing, restored writable on drop) and `config.json` (`phase: "inference"`, `run_id: null`, `input_columns`), then starts a `RowsWorker`. `Graph::process` handles `null` ("not ready") rows in one place by compacting ready indices before each node and remapping refusal indices and outputs back to request positions, returning per-node `not_ready` counts without side effects; `serve` increments `mallops_serve_not_ready_total{node}` only on accepted responses. `FailureKind::ScriptError` returns `500` with `<node>: <text>` to the client without logging; `FailureKind::Failed` returns generic `500` and logs the redacted stderr tail. `mallops-edge` does not enable `external` and refuses `std/external` nodes at load.
  - **Start order (`serve` command in `mallops-edge`):** package id → `ServeOptions::check` (signature, manifest, permissions), which returns the `use` of the source → transport and options from that source (`--transport` refused, `serve:` ignored) → auth and drift tokens → listeners → `Server` load. A package that is not in the store fails after the errors of the options and before any port or connection is opened.
- **Dynamic batching (v0.2):** transport-agnostic batcher inside `mallops_std::serve` (shared by HTTP, gRPC, and MQTT serving), spawned by `Server::run()` / `Server::run_grpc()` / `Server::run_mqtt()` over a bounded `mpsc` channel (`max_concurrency`) with sequential `predict_batch` dispatch (one call in flight). Coalesces rows from concurrent requests for the same model (`Arc::ptr_eq` on `Arc<Model>`) until `max_batch_size` rows or `max_batch_delay` (default `5` ms, must be `< timeout`) from the first queued request; oversized requests run alone without splitting, `[]` never queues, callers that gave up (`oneshot` closed or request cancelled) are discarded before dispatch, and a failed multi-request batch retries each request individually.
- **Metrics (v0.3):** `serve/metrics.rs` holds hand-written Prometheus metrics (text exposition format 0.0.4; atomic counters and fixed-bucket histograms, no dependency; feature `metrics`, required by `serve-http`). One `Arc<Metrics>` is shared by `Shared` (swaps, package info, `not_ready` counts for graph script nodes), `Guard` (requests, duration, in-flight: recorded by the `/predict` middleware, the gRPC `Predict` handler, and the MQTT request task under `route="mqtt"`) and the batcher (rows per predictor call). `GET /metrics` is its own route outside the `/predict` layer: same BLAKE3 token check (`Guard::authorize`), no timeout, no concurrency permit, not counted as a request. Over gRPC or MQTT, `Server::run_grpc_with_metrics` / `Server::run_mqtt(..., Some(metrics), ...)` adds a second HTTP listener with only that route and `/monitor`, stopped by the same shutdown (`mallops serve --metrics-port`). Labels come only from closed sets.
- **Input drift (v0.3, `#86`, `#290`):** `serve/drift.rs` holds the window logic (no `axum`). A `std/package` bundle owns an optional `Drift` built from its `profile.json` (exposed under node `"profile"`); an `inference` graph owns one `Drift` per `std/monitor.profile` node inside `inference/exec.rs`, keeping only the profile columns that reach that node (`columns::watched`). An invalid profile fails the load (so a swap keeps the old package) and a new package starts from empty windows. Rows are compared with the bounds without locking and, only when the request is accepted (`confirm` in a graph), counted under a mutex that guards two counters and a streak per column; events are logged after it is released (with `node` in a graph, never values). `GET /monitor` shares the router and token check of `/metrics` (so it is also on the gRPC/MQTT metrics listener) and always returns `{"package": ID, "nodes": {"<id>": …}}` (`"nodes": {}` without monitors, `503` while loading).
- **Run metrics (v0.3):** `mallops run --metrics-file PATH` formats the `RunSummary` in `mallops-cli` (no dependency, nothing in core) and writes it with a temporary file in the same directory + rename, right after the runtime returns and before `runs/latest.json` and `register:`; a write error is a warning. A second Ctrl-C (`exit 130`) or an error before the run leaves the previous file in place.
- **Initial load and zero-downtime hot-swap:** `Server::new(opts)` starts with `RwLock<Option<Arc<LoadedState>>>` set to `None` (`Server::load` is `Server::new` + initial `swap`). `Server::handle()` yields a `Clone` `ServeHandle` with `async fn swap(store, id, predictors) -> Result<bool, Error>`. Swaps (including the initial load) are serialized with an async mutex; the replacement state (`ServeOptions::check`: signature when `ServeOptions.require_signature` is set ([ADR-0020](adr/0020-package-signing.md)) and permissions of a graph, before anything is downloaded or deserialized; then `Package::load` in a fresh tempdir, trust-gate check, transform, and `Predictor::load`) is built completely before atomically replacing the `Option<Arc<LoadedState>>` behind the `RwLock` (never held across `.await`) and signalling the `watch` channel for gRPC health. In-flight requests finish on the previous `Arc<LoadedState>`, dropping the old predictor and tempdir only after the last request completes; any load or trust error logs a `tracing` `warn` and keeps the active package untouched. `mallops-std` stays signal-agnostic and transport-selection is explicit (`ServeOptions` has no transport field): the `serve` command in `mallops-edge`, shared by `mallops` and `mallops-edge` ([ADR-0019](adr/0019-shared-serve-command-in-mallops-edge.md)), resolves `Transport` (`ServeConfig.transport` / `--transport`, default `http`; for a graph, its source), binds the listener (HTTP/gRPC, or only `--metrics-port` for MQTT), and spawns `Server::run`, `Server::run_grpc`, or `Server::run_mqtt` before calling `handle.swap` for the initial load (printing `serving <id> on http://<addr>`, `serving <id> on grpc://<addr>`, or `loaded <id>, connecting to MQTT (<topic>)` only after the load succeeds; `SIGTERM` during initial load waits for load completion before exiting), and on Unix installs a `SIGHUP` handler before initial load to re-read `runs/latest.json` or re-resolve `model:<name>@<version|stage>` from the model registry and call `ServeHandle::swap` (ignoring `SIGHUP` with a `warning: ...` line on stderr when an explicit `PACKAGE_ID` was given; neither program depends on `tracing`). See the [`mallops serve`](reference/serve.md) and [`mallops-edge`](reference/edge.md) references.

### 7.1 Deploy blocks

`std/deploy.local` and `std/deploy.docker` (v0.2, `#117`, features `deploy-local` / `deploy-docker` of `mallops-std`; user reference: [`std/deploy`](reference/deploy.md)) are `Stage::Deploy` blocks with input `package` and output `deployment` (a JSON blob), never cached. Design notes:

- **Registration outside `register_std` (deviation from [ADR-0007](adr/0007-core-contracts-revision.md) D8).** The blocks need to start the `mallops` binary, which a library cannot locate. The host passes a plain-data `Launcher` (`#[non_exhaustive]`: `program`, `args`, `state_dir`, `store_dir`, `transport`) to `mallops_std::deploy::register_deploy(&mut registry, launcher)`. `register_std` stays argument-free; no ADR, since the rest of D8 (explicit registry, no `inventory`) holds. The CLI builds the launcher after parsing the pipeline (`state_dir` = `.mallops-deploy/` next to the file, `store_dir` only for `kind: local`, paths made absolute with `std::path::absolute`, never `canonicalize`); commands without a pipeline (`blocks list`) register a launcher that fails only when a deploy block runs. `transport` is `http` unless the CLI sets it from `serve.transport` (`mqtt` becomes `http`); the block's `with.transport` (`http` or `grpc` only) overrides it.
- **State per machine, outside the store.** `<state_dir>/<name>.json` (the record, identical to the `deployment` payload) and `<name>.log`. Neither the store nor the lineage knows about processes: an artifact must stay valid on any machine.
- **Bounded wait, coherent with ADR-0007 D5.** `serve` is not a DAG node and a run must not last as long as a server. The block polls until the server is ready (HTTP: `GET /ready` returns `200`; gRPC: health is `SERVING`), the child exits (`try_wait`) or `ready_timeout_secs` passes; on failure it kills the group/container, writes no record and reports the log tail.
- **Process group, not `setsid`.** `local` uses `Command::process_group(0)`: `setsid` would need an `unsafe` `pre_exec` and `unsafe_code` is forbidden. A terminal `SIGHUP` can still reach the child through its session; the server ignores it unless a reload is meant.
- **Identity checks before any kill.** `local` signals the recorded process group only if the server proves it is the recorded one, so a recycled pid is never killed (`deploy list` uses the same check for its `running` status). Over HTTP, `GET /health` must return the recorded `pid` (additive field of FR-SRV-1) with the same package (or `null` while loading). Over gRPC, the server registers the health service `mallops.pid.<pid>`: the block first checks `mallops.pid.0`, which must give `NOT_FOUND` (this discards servers that answer `SERVING` to any name), then `mallops.pid.<pid>`. `docker` removes a container only after `docker inspect` shows the `mallops.deploy` label of this state directory; over gRPC it probes `mallops.v1.Predictor`.
- **Idempotent redeploy.** A record whose server still passes the identity check with the same package and settings is returned as is; anything else is stopped and restarted.
- **Transport in the record.** The record has no transport field: it is the scheme of `endpoint` (`http://` or `grpc://`), so 0.2.0 can still read the records and a transport change redeploys. `deploy list --json` and `GET /v1/deployments` derive their `transport` field from it.
- **Graph packages (v0.3, `#289`, [ADR-0024](adr/0024-build-and-inference-pipelines.md) D14/D16).** Before touching any running server, `deploy::prepare` validates a `mallops-graph` package in order: manifest summary → source (`std/source.http` or `std/source.grpc`; `with.transport` is refused and `launcher.transport` is ignored) → permissions (`trust_unsafe_flavors`, `trust_package_io`, checked via `inference/trust.rs` against `register_std_predictors`) → `InferencePackage::load` into `ctx.workdir()/package` and re-check of its recomputed summary → every `env` variable and `secret` present → no `tls_files` with Docker. `serve` is started without `--transport`, with `--trust-package-io` when set (`trust_package_io` is stored in `Record` and checked in `same_config`, defaulting to `false` when absent in older records). `env` and `secrets` are forwarded by name only (local keeps matching `MALLOPS_SECRET_*` variables; Docker adds `-e NAME` without values).
- **Probes.** HTTP probes are plain HTTP/1.0 `GET /ready` and `GET /health` (no chunked responses) over `tokio::net::TcpStream`, with no HTTP client dependency. gRPC probes call `grpc.health.v1.Health/Check` through `tonic`. Both have a 2 s total timeout, and a gRPC probe distinguishes no answer, another server, and our server. For 0.2 packages the blocks always pass `--transport` explicitly to `mallops serve`; `mallops-graph` packages start without `--transport`.
- **Shutdown.** On shutdown the gRPC server removes its health services, which ends open `Health/Watch` streams; otherwise a watching client would keep the process alive after `SIGTERM`.
- **Docker** bind-mounts the local store read-only (hence "local store only"), a generated store-only pipeline file (`<name>.pipeline.yaml`) and optionally a host `mallops` binary; the record also keeps `container` and `image`, and a changed `image` redeploys; secrets are forwarded by name (`-e MALLOPS_SECRET_<NAME>`), never by value.
- **GC.** `mallops gc` (`#130`) reads `.mallops-deploy/*.json` next to `-f` and treats each record's `package` as a root; deployments on other machines or from other pipelines sharing the same store are not visible to `gc`.

### 7.2 HTTP control API

`mallops api` ([ADR-0014](adr/0014-http-control-api.md), [reference](reference/api.md)) exposes the control plane (pipeline, blocks, runs, models, deployments, the status of secrets by name) as JSON. It is a separate process from `mallops serve` and never shares its port, so the exposed data plane gains no control-plane powers. With `--allow-write` it also edits the pipeline file (atomic replace guarded by `If-Match` on the file hash), registers and promotes model versions and stops deployments, reusing the code of the CLI commands.

`GET /v1/deployments/{name}/metrics` is the one endpoint that talks to another server ([ADR-0021](adr/0021-deployment-metrics-in-the-api.md)). `mallops_std::deploy::metrics` takes the address from the deployment record, checks that the server there is the recorded one (local: live pid and `/health`; Docker: owned running container and `/health`), then reads `/metrics` and `/monitor` with the deployment's own token, if any, and parses them into typed structures (`drift` is the per-node map `BTreeMap<String, NodeDrift>`, `{}` without monitors, `null` on `503` or `404`). gRPC deployments have no such port.

With `--files` it also lists and reads the project files ([ADR-0022](adr/0022-project-files-in-the-api.md)). One function (`api/files.rs`) turns a client path into a real one for every file endpoint: `RelPath`, fixed exclusions, no links in any component, and the canonical path must be the expected one (Windows junctions and short names). The store and the SQLite file are read from the pipeline file at each request and excluded by real path; if they cannot be known, nothing is served. With `--allow-write` too, the same function guards creating, replacing (`If-Match`, atomic) and deleting; writes share one lock with `PUT /v1/pipeline`, which stays the only writer of the pipeline file. A new file may be of any type and size ([ADR-0023](adr/0023-large-project-files.md)): the body is streamed to a hidden temporary file and hashed outside the lock, which is taken only to check again and rename the file into place. It is the one request without the 1 MiB body limit.

Runs started through it are child processes of the same binary, never in-process (D4), one at a time:

- The API generates the run id and starts `mallops run --run-id <id> --cancel-on-stdin-close` (hidden flags) with piped stdio.
- **Cancel is closing the child's stdin**: `run` treats EOF like Ctrl-C. It needs no signals, so it works the same on Windows, and it also happens if the API process dies, so no run is left behind. After 10 s the child is killed. The child has its own process group, so a terminal Ctrl-C reaches it only through the API.
- A task per run turns the child's output lines and, every 500 ms, the new lineage events of the run (`runs/<id>/lineage.json` or the SQLite database) into numbered events in a capped in-memory buffer; each `GET /v1/runs/{id}/events` reads that buffer from the start.
- On shutdown the API refuses new runs, cancels the active one and waits for its end before exiting.

```mermaid
flowchart LR
    G[Tool / script] -->|HTTP + token| A[mallops api]
    A --> F[mallops.yaml]
    A --> L[(store, lineage, registry)]
    A -->|stdin EOF = cancel| R[mallops run]
    R -->|stdout, stderr| A
    R --> L
    A -->|metrics, drift| S[mallops serve]
```

### 7.3 Retrain triggers

A trigger waits indefinitely, so like `serve` it is not a DAG node ([ADR-0015](adr/0015-retrain-triggers.md)). The core only carries the `triggers` section of `mallops.yaml` (`schedule` strings, `alerts` flag, `new_data` flag); the CLI validates them in `check_backends` and parses the `schedule` strings (`crates/mallops-cli/src/cron.rs`); `alerts` and `new_data` are plain flags.

- **Scheduler.** With `mallops api --triggers` one task (`crates/mallops-cli/src/api/triggers.rs`) starts runs through the same run manager as `POST /v1/runs`, so there is one active run per process, whoever asked for it. The task sleeps at most 60 s at a time, then re-reads the file and the wall clock.
- **Status.** `GET /v1/triggers` (read-only, same module) reports whether the task runs, the `triggers` of the file, validated as the scheduler does and read at each request, and the next fire, computed with the scheduler's cron code.
- **Coalescing.** The task is sequential: wait for a fire, wait for the end of the active run if there is one, start a run, compute the next fire from the current time. Fires that arrive during a run become one run after it, with no pending state. Fires missed while the process is down are lost.
- **Alerts** ([ADR-0016](adr/0016-drift-trigger-by-push.md)). `POST /v1/triggers/alert` is a token-only route, outside the write endpoints, that signals the same task through a `tokio::sync::watch` channel: it waits for a fire or a signal, then for the active run, then forgets the signals received so far and starts. `mallops serve --on-drift` sends the request from a task of its own when a column starts drifting.
- **New data (`triggers.new_data`).** Every 60 s the scheduler spawns the hidden child command `mallops __probe-sources` (`crates/mallops-cli/src/probe.rs`), which enters the pipeline directory, opens the store, creates a temporary workdir per source node (nodes with empty `in` and `cache != false`), and calls `Block::cache_policy` to collect each node's `extra_hash` (local `std/ingest.csv` / `std/ingest.parquet` file content, `std/external` with `files` or `watch_files`, remote ingest only with `cache_by: etag`). Running in a child process isolates `chdir`, temp workdirs, and block execution from the API process. Unobservable source nodes (`cache: false`, `std/external` without `files` or `watch_files`, remote ingest with `cache_by: content`) log a warning once. Rules: startup state is the baseline (no initial run); a change must be identical in two consecutive probes (avoids half-written files, ~1 min extra delay); editing a node in `mallops.yaml` (keyed by `use`, `cache`, and `with`) resets its baseline without starting a run; a source error logs a warning and retains the last good fingerprint; an absent file appearing triggers a run; before starting a triggered run (schedule, alert, or new data) the baseline is refreshed so a cron run after a change does not start a second run (manual runs via `mallops run` or `POST /v1/runs` do not update it). Signals go through the same coalescing, `trigger:` logs, and pipeline lock as `schedule` and `alerts`.
- **Lock per pipeline.** On a `local` store `mallops run` holds `<store.path>/run-<hash>.lock` (hash of the pipeline name, `std::fs::File::try_lock`) from the opening of the store until after `register:`. A second run of that pipeline fails; a scheduled one is started with the hidden flag `--wait-lock` and waits. The scheduler holds a separate lock, so two schedulers cannot serve the same pipeline. `memory` and `object` stores have no lock, and `mallops gc` does not take it ([§6.1](#61-artifact-store)).
- **Promotion.** `register:` creates a version without a stage; promoting it stays manual.

```mermaid
flowchart LR
    C[triggers.schedule] -->|fire| M[Run manager<br/>one active run]
    N[triggers.new_data<br/>__probe-sources every 60 s] -->|change| M
    S[mallops serve --on-drift<br/>alert manager] -->|POST /v1/triggers/alert| M
    H[POST /v1/runs] -->|409 if a run is active| M
    M -->|triggered runs wait for the lock| R[mallops run]
    T[mallops run<br/>in a terminal] --> K
    R --> K[Lock per pipeline] --> D[Batch DAG] --> V[register:<br/>version without stage]
```

## 8. Edge and federated learning (v0.3–v0.4)

```mermaid
flowchart TB
    subgraph Cloud
        AGG[FL aggregator]
        REGI[Model registry]
        COL[Metrics collector]
    end
    subgraph Edge["Edge node (mallops-edge)"]
        SV[Local serving HTTP/MQTT]
        OL[Online learning DAG]
        LT[FL local training]
        BUF[Metrics buffer]
    end
    REGI -- signed model pull --> SV
    AGG -- global weights --> LT
    LT -- weight deltas only --> AGG
    SEN[Sensor] -- MQTT readings --> SV -- MQTT predictions --> CON[Consumer]
    SEN -- labelled samples --> OL -- new package if gate passes --> SV
    SV --> BUF -- push when online --> COL
    COL -- drift alert --> RT[Retrain trigger]
```

- Transport: gRPC (`tonic`) with mTLS for the fleet control plane and FL; nodes initiate connections (NAT-friendly). MQTT for device data: serving reads requests from a topic and publishes predictions ([ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md)).
- v0.3 ships only local serving (HTTP/MQTT) of the diagram above; the rest is v0.4.
- Build: `mallops-edge` is inference-only by default (`profile-edge`); the v0.4 features `online` and `fl` will add only the training backends they need ([ADR-0008](adr/0008-edge-build-profiles-and-on-device-training.md)).
- Online learning: a finite DAG on the device produces a new immutable package from the current model (`base` input of incremental train blocks); serving hot-swaps only after the evaluate gate passes, keeps the previous accepted and base packages for rollback, and never mutates a served model.
- Aggregation strategies are blocks (FedAvg default); privacy techniques plug in at the aggregator.
- Retrain trigger: a drift alert starts a run through `POST /v1/triggers/alert`, next to the scheduled and manual triggers ([§7.3](#73-retrain-triggers)).
- Model weights exchanged in whatever format the flavor defines; the aggregator delegates averaging to a flavor-aware plugin.

## 9. Cross-cutting concerns

| Concern | Choice |
|---|---|
| Errors | `thiserror` in libraries (`mallops_core::Error`), `anyhow` only in the CLI and in `mallops-edge` ([ADR-0019](adr/0019-shared-serve-command-in-mallops-edge.md)) |
| Logging/tracing | `tracing` (`tracing-subscriber` fmt on stderr in `mallops-cli`: `WARN` default, `DEBUG` with `-v`/`--verbose`; in `mallops-edge`: `INFO` default, `DEBUG` with `-v`); OpenTelemetry exporter behind a feature |
| Config | `serde` + `serde_json` + `yaml_serde` (`yaml` feature, enabled by default) + optional `schemars` (`schema` feature); `${env:NAME}` interpolated at load time in `with`/`store.path` only, `${secret:NAME}` stays symbolic |
| Async | `tokio` (`rt-multi-thread` and `signal` in `mallops-cli` and `mallops-edge`) |
| CLI | `clap` derive (exit codes: `0` success, `1` error, `2` usage error) |
| Testing | unit tests per crate, integration tests running example pipelines, `insta` snapshots for CLI output |
