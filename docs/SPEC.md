# mallops — Technical Specification

> Status: **Draft** · Target: v0.1 · Last update: 2026-11-27

## 1. Vision

mallops is a modular MLOps framework written in Rust. It covers the whole machine-learning lifecycle — from data ingestion to serving, monitoring and retraining, down to edge devices with federated learning — through **composable blocks**.

It can be used in three ways, all backed by the same core:

| Mode | Who | How |
|---|---|---|
| **Library** | Rust developers | depend on `mallops-core`, implement `Block`, compose pipelines in code |
| **Plugins** | anyone, any language | ship a block as a WASM component or as an external process speaking the mallops gRPC protocol |
| **Standalone** | ML engineers, ops | describe a pipeline in `mallops.yaml`, run it with the `mallops` CLI, add/remove blocks without writing code |

### 1.1 Design principles

1. **Format and library agnostic.** mallops never imposes a model format, a data format or an ML library. An artifact is *opaque files + a manifest*. ONNX, safetensors, TorchScript, pickle, GGUF, XGBoost JSON, a custom binary — all first-class.
2. **Everything is a block.** Every lifecycle step, including data storage, deploy and retrain triggers, is a replaceable block with declared inputs and outputs (artifact store and lineage are core contracts acting on every edge; see [ADR-0006](adr/0006-store-and-lineage-contracts.md)).
3. **Small core, optional everything else.** The core has no ML dependency. Standard blocks live behind Cargo feature flags.
4. **Reproducible by default.** Content-addressed artifacts, recorded configs, seeds and environment.
5. **Local first, scale out later.** A full pipeline runs on a laptop with zero infrastructure; the same pipeline targets object storage, remote runners and edge fleets by swapping blocks.

### 1.2 Non-goals

- Not a container orchestrator (it can *call* Kubernetes, Nomad, Docker as deploy blocks).
- Not a deep-learning framework (it *wraps* burn, candle, PyTorch, scikit-learn, …).
- Not a data warehouse or feature store (it *integrates* with them via blocks).
- No GUI in v1 (a dashboard may come as a separate project).

## 2. Glossary

| Term | Definition |
|---|---|
| **Block** | Unit of work with typed inputs, outputs and config. Implements the `Block` trait (or the plugin protocol). |
| **Stage** | Lifecycle category a block belongs to (ingest, preprocess, train, …). Used for docs, validation hints and CLI listing — not enforced ordering. |
| **Artifact** | Immutable output of a block: a set of files plus a manifest, identified by its content hash. |
| **Pipeline** | DAG of block instances wired by artifact references, defined in YAML or code. |
| **Run** | One execution of a pipeline; has an id, a lineage record and logs. |
| **Flavor** | Tag in a model manifest telling which loader/predictor can use it (e.g. `onnx`, `torchscript`, `sklearn-pickle`, `gguf`, `custom:acme`). |
| **Artifact store** | Internal storage through which blocks exchange artifacts. Contract in the core, backends pluggable. Not to be confused with *data storage* blocks. |
| **Lineage sink** | Pluggable destination of the lineage events emitted by the runtime (JSON file, SQLite, OpenLineage, MLflow…). |
| **Plugin** | Block distributed outside the mallops binary (Rust crate, WASM component, or external process). |
| **Edge node** | Device running `mallops-edge`: local serving, local metrics, optional federated training. |

## 3. Functional requirements

Each stage below lists what the **standard library of blocks** (`mallops-std`) must offer and what the **core** must make possible. Anything not covered can be added as a plugin.

### 3.1 Data ingestion
- FR-ING-1: read from local files — `mallops-std` provides `std/ingest.csv` (feature `ingest-csv`) and `std/ingest.parquet` (feature `ingest-parquet`; meta-feature `ingest`, enabled by default), both `Stage::Ingest` version `0.2.0`; JSON/NDJSON and arbitrary-file ingest blocks are deferred follow-ups:
  - Both blocks reject unknown `with:` keys (`deny_unknown_fields`), run file I/O, conversion, and source hashing on `tokio::task::spawn_blocking` (checking `ctx.cancel()` between batches), resolve relative local `path` values against the current working directory (`mallops run` changes into the directory of `mallops.yaml`, matching `store.path`), emit one `dataset` output (`kind: dataset`, `format: parquet`) backed by a single uncompressed `data.parquet` file with fixed footer `created_by: "mallops-std"` (deterministic bytes per `mallops-std` version) committed by the runtime (never calling `store.put` directly), and return `CachePolicy::Deterministic { extra_hash: Some(blake3(source_file)) }` (streamed BLAKE3 digest; missing source file errors) so editing the local file invalidates cached runs. Known limitation for **local paths only**: `extra_hash` is computed in `cache_policy` and the file is read again in `run` (TOCTOU); modifying a local source file concurrently during a run can associate the old cache key with the new content (remote URLs do not have this limitation; see `FR-ING-2`).
  - `std/ingest.csv` `with:` config: `path` (required), `delimiter` (ASCII `char` other than `\n`, `\r`, or `"`, default `','`; invalid values fail with `Error::Config`), `has_header` (`bool`, default `true`), `schema` (optional list of `{ name, type }`), `timestamp_format` (optional strftime pattern (jiff `strtime`) for every `timestamp` column of `schema`; without a `timestamp` column in `schema` it fails with `Error::Config`). Empty CSV files (0 columns) fail with `empty CSV: no columns`; header-only files (0 data rows) are valid. Without `schema`, column types are inferred across the entire file (`arrow-csv` may also infer `Null` for all-empty columns, which lies outside the `schema:` subset, or `Timestamp` for ISO-8601 datetime strings, which is normalized to `Timestamp(ms, UTC)` like a declared `timestamp` column). With `schema`, `has_header: true` requires the CSV header to match the declared column names in exact order (`schema mismatch` otherwise), while `has_header: false` checks that the first row has the exact declared column count (`schema mismatch: expected N columns, found M`) and assigns the declared names. Empty cells parse as `null`; non-empty unconvertible values fail the node with an error naming the source file.
  - `std/ingest.parquet` `with:` config: `path` (required), `schema` (optional list of `{ name, type }`). Reads external Parquet files compressed with Snappy, LZ4, Gzip, or Zstd (as well as uncompressed), checks exact column names and types in order when `schema` is set (`schema mismatch` otherwise), strips source schema and field key-value metadata (e.g. `pandas`), and rewrites an uncompressed `data.parquet` so identical data with different source metadata produces identical bytes.
- FR-ING-2: read from HTTP(S) and object stores (S3, GCS, Azure) — in v0.2, `std/ingest.csv` and `std/ingest.parquet` (both staying at `BlockSpec.version` `0.2.0`) accept remote URLs in `with.path` behind `mallops-std`'s optional `ingest-remote` feature (not in `default`; HTTPS via rustls + `ring`; `s3://`, `gs://`, `az://` also require `store-s3`, `store-gcs`, or `store-azure`; `mallops-cli` enables its `ingest-remote` feature by default with all three cloud backends):
  - Accepted URL schemes: `https://`, `http://` (plain HTTP enabled explicitly), `s3://`, `gs://`, `az://`, each with a non-empty object key. `memory://` is rejected. URLs containing `@` (user info), a query string, or a fragment are rejected with `Error::Config` without echoing the URL (presigned URLs and SAS tokens are not supported); validated URLs may appear in runtime errors. Passing a URL when the required feature is disabled fails with a clear `Error::Config` naming the missing feature.
  - Additional `with:` fields on both blocks, allowed **only** with a URL (`Error::Config` on a local path): `auth_secret` (secret name resolved via `ctx.secret`, sent as the full `Authorization` header value, allowed only with `https://`, never stored in config, cache keys, lineage, or errors), `max_bytes` (default `1073741824`, 1 GiB; enforced on reported object size and while streaming), and `timeout_secs` (default `300`; total download timeout covering the full transfer, with `ctx.cancel()` checked during the download).
  - Cloud credentials (`s3://`, `gs://`, `az://`) come only from the environment and `object_store` provider chain (matching `FR-STO-3`), with no extra config fields. HTTP(S) downloads require a `Content-Length` header (chunked responses without it fail).
  - Caching: `cache_policy` streams the remote object into `ctx.workdir()/source` while computing its BLAKE3 `extra_hash` (`CachePolicy::Deterministic`); `run` reuses that file directly (downloading only when caching is bypassed via `cache: false` or `--no-cache`), then runs the existing local ingestion path — one download per run and no TOCTOU window. Cache hits still perform one download to compute `extra_hash` (ETag shortcut deferred to v0.3). Changing `timeout_secs` or `max_bytes` changes `config_hash` and invalidates the cache. See [`std/ingest.csv` and `std/ingest.parquet`](reference/ingest.md).
- FR-ING-3: read from databases (PostgreSQL, SQLite) and streams (Kafka, MQTT) — v0.3+. MQTT: `std/ingest.mqtt`, a bounded read (`max_messages`, `max_duration` or `idle_timeout`) into a `dataset`, uncacheable, at-least-once up to the block return ([ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md)).
- FR-ING-4: optional schema validation accepts the column type subset `bool | int64 | float64 | string | date32 | timestamp` (Arrow `Boolean`, `Int64`, `Float64`, `Utf8`, `Date32`, `Timestamp(Millisecond, "UTC")`; nullability ignored), checked as header names (or column count when `has_header: false`) plus typed parsing for `std/ingest.csv` and exact column names and types in order for `std/ingest.parquet`. `timestamp` is always stored as `Timestamp(ms, UTC)`: `std/ingest.csv` parses RFC 3339 / ISO-8601 (offsets converted, naive values read as UTC; optional `timestamp_format` for other layouts) and `std/ingest.parquet` converts any `Timestamp` unit and time zone (also when no `schema` is given); sub-millisecond precision is truncated (toward zero for Parquet and for an inferred CSV schema; with a CSV `schema`, rounded down, so pre-1970 values move toward −∞); incremental ingestion is deferred to sources that support it.

### 3.2 Data storage
Two distinct concerns, deliberately kept apart ([ADR-0006](adr/0006-store-and-lineage-contracts.md)):

**a) Data storage blocks** — persisting *user data* to external systems is an ordinary, optional stage.
- FR-STO-1: blocks that write datasets/features to object stores, data lakes (Delta, Iceberg), databases and feature stores — v0.3; `std/storage.mqtt` publishes artifacts to MQTT topics — v0.3 ([ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md)).

**b) Artifact store** — the internal mechanism through which blocks hand artifacts to each other. Not a block: it sits on every edge of the DAG.
- FR-STO-2: the core defines the immutable `ArtifactStore` contract (plus an auxiliary metadata API for cache entries, run lineage records, and future registry entries) and ships two minimal implementations: `local` (filesystem, default) and `memory` (ephemeral, for tests and throwaway runs) — v0.1 ([ADR-0007](adr/0007-core-contracts-revision.md)).
- FR-STO-3: remote backends (S3, GCS, Azure, …) are optional (`mallops-std` features or plugins) — v0.2. `ObjectArtifactStore` in `mallops-std` (features `store-s3`, `store-gcs`, `store-azure`; `mallops-cli` feature `store-remote`, on by default) implements it on `object_store`: `store: { kind: object, path: "s3://bucket/prefix" }` (also `gs://`, `az://`). Credentials come only from the environment / provider chain; URLs with user info are rejected. See [Artifact stores](reference/store.md).
- FR-STO-4: content addressing (canonical BLAKE3 over manifest and payload, excluding run provenance) — identical content is stored once; enables caching and resume.
- FR-STO-5: garbage collection of artifacts unreachable from retained runs — v0.2.

### 3.3 Preprocessing (data → features)
- FR-PRE-1: tabular transforms on Arrow data — in v0.1, `mallops-std` provides `std/preprocess.tabular` (feature `preprocess-tabular`, enabled by default, `Stage::Preprocess`, version `0.2.0` since v0.2, which adds `lag`, `window`, `diff`, `calendar` and `split.by`):
  - Ports: input `data` (`kind: dataset`, `format: parquet`); outputs `train` and `test` (`kind: features`, `format: parquet`), `transform` (`kind: transform`, `format: json`), plus optional `validation` (`kind: features`, `format: parquet`), resolved via `Block::resolve_ports` if and only if `split.validation` is configured (wiring `features.validation` without `split.validation` fails `mallops validate` at `blocks.<id>.in.<port>`).
  - Execution & caching: runs in `tokio::task::spawn_blocking` with `ctx.cancel()` checks, uses `CachePolicy::Deterministic { extra_hash: None }`, writes uncompressed `data.parquet` partitions (`created_by: "mallops-std"`) with `metadata["target"]` and `io_schema = { "features": [{ "name", "type" }], "target": { "name", "type" } }`, and writes the fitted transform to `transform.json`. Known v0.1 limitation: the entire input Parquet dataset is loaded into memory for splitting and transforming.
  - `with:` config (`deny_unknown_fields`): `target` (non-empty column name; must exist in the input dataset, is never transformed, is always preserved by `select`, and is recorded in `metadata["target"]`) and `steps` (ordered list of `- <step>: { … }`).
  - Step ordering (leakage prevention): `split` must appear **exactly once**. Stateless steps (`select`, `filter`) may appear before or after `split`; stateful/fitted steps (`impute`, `scale`, `encode`) are only allowed **after** `split` so parameters are fitted on the `train` partition alone and then applied to `train`, `validation` (if configured), and `test`. Time-series steps (`lag`, `window`, `diff`) are only allowed **before** `split`, and then `split` must use `by` (a shuffled split would put `test` targets among `train` features); both rules fail with `Error::Config`. `calendar` is stateless and row-independent: allowed before or after `split`, without `by`.
  - Supported column types: immediately before the first time-series or `calendar` step (or at `split` when there is none), and in the final output, every remaining column must be in the subset `bool | int64 | float64 | string | date32 | timestamp`; unsupported Arrow types fail with `Error::Runtime` (suggesting a `select` step before `split` for non-target columns; dedicated error without suggesting `select` for `target`).
  - Step semantics:
    - `select: { columns: [...] }` (non-empty, unique — validated by `validate_config` / `mallops validate`): keeps the listed columns in order plus `target` appended if not already listed (target is optional when replaying at serving time).
    - `filter: { column, op, value? }`: keeps rows matching `op` (`eq | ne | lt | le | gt | ge` with `value`: number on `int64`/`float64`, string on `utf8`, bool on `boolean`, RFC 3339 string on `timestamp`; `is_null | not_null` with `value` forbidden). Null values never satisfy a comparison; incompatible types fail with `Error::Runtime`. When `filter` appears after `split`, non-emptiness of `train`, `test`, and any configured `validation` is re-checked (an empty partition fails with `Error::Runtime`). `filter` only shapes batch partitions and is **not** replayed at serving time.
    - `split: { test, validation?, seed | by }`: `test` and optional `validation` in `(0, 1)` with `test + validation < 1`. Deterministic internal SplitMix64 PRNG + Fisher-Yates shuffle (no external RNG crate): partition sizes are computed deterministically via `floor(n * ratio)` in IEEE-754 `f64`; the first `floor(n * test)` indices go to `test`, the next `floor(n * validation)` (if configured) to `validation`, and the remainder to `train`; placing `test` first keeps `test` identical when `validation` is toggled with the same `seed`. Each partition preserves original relative row order (sorted indices). An empty dataset or any empty requested partition fails with `Error::Runtime`. With `by: <column>` (mutually exclusive with `seed`, one of the two is required) rows are instead ordered by that column with no shuffle: the oldest values form `train`, then `validation`, then `test`; rows tied on a boundary all go to the later partition (an empty partition caused by ties fails with `Error::Runtime` mentioning `ties`). `by` must be non-empty, `int64 | float64 | date32 | timestamp`, without nulls or non-finite values.
    - `calendar: { column, parts: [hour | weekday | day | month | day_of_year], cyclic?: false, drop_source?: false }`: derives from a `timestamp` (`Timestamp(ms, UTC)`) or `date32` column, in UTC and per row, one `int64` column `<column>_<part>` per part (`hour` 0–23 and not on `date32`, `weekday` 0–6 with Monday = 0, `day` 1–31, `month` 1–12, `day_of_year` 1–366), plus `<column>_<part>_sin`/`_cos` (`float64`, `2π·(v − base)/period`, base 0 for hour/weekday and 1 otherwise, period 24, 7, days in the month, 12, days in the year) with `cyclic`; null in, null out; `drop_source` removes `column` for all following steps. Config checks (`Error::Config`): non-empty duplicate-free `parts`, non-empty `column` that is not the target. Runtime errors (`Error::Runtime`): unsupported source type, `hour` on `date32`, output column already present. `encode` with explicit `columns` also accepts `int64` (e.g. a generated `weekday`); its categories sort as strings (`"0"`, `"1"`, `"10"`, `"2"`, …), so use `one_hot` for hours and days. Runtime errors also include a missing `column` (`calendar: missing column '<c>'`).
    - `lag: { column, lags: [k…], order_by, group_by? }`, `window: { column, size, aggs: [mean | min | max | sum | std], order_by, group_by? }`, `diff: { column, periods: [p…], order: 1 | 2 (default 1), order_by, group_by? }`: per series (`group_by` key, ordered by `order_by`) and on **past rows only**: `<column>_lag<k>` = `x[t-k]` (source type kept, any supported type); `<column>_<agg><size>` over `x[t-size..t-1]` (the current row is never used; `std` is the sample standard deviation `N-1`, `size >= 2` with `std`); `<column>_diff<p>` = `x[t-1] - x[t-1-p]` (order 1) or `<column>_diff<p>_o2` = `x[t-1] - 2·x[t-1-p] + x[t-1-2p]` (order 2, only the requested order is emitted). `window` and `diff` read `int64`/`float64` and output `float64`. Rows without enough history, and windows or differences touching a null, get null. Row order never changes (stable `(group_by, order_by)` ordering, results written back at each row's position). Config checks (`Error::Config`): non-empty unique `lags`/`periods` `>= 1`, `size >= 1`, non-empty unique `aggs`, `order ∈ {1, 2}`, non-empty `column`/`order_by`, `column != order_by`, `group_by` (if given) non-empty, duplicate-free and without `column` or `order_by`. Runtime errors (`Error::Runtime`): null in `order_by`/`group_by`, non-finite (`NaN`, `±inf`) values in the `window`/`diff` source, duplicate `order_by` within a series ("missing `group_by`?"), output column already present.
    - `impute: { strategy: mean | median | constant, value?, columns? }`: `value` (number or string) is required for `constant` and forbidden for `mean`/`median`. Default columns are numeric (`int64`, `float64`) non-target for `mean`/`median` and numeric `constant`, and `utf8` non-target for string `constant`. `mean` and `median` compute over non-null values (all-null column fails) and always output `float64` even on `int64` inputs (keeping the output schema independent of the data); integer `constant` on `int64` stays `int64` (float `constant` casts to `float64`), and `utf8` columns take a string `constant`. Non-finite float values (`NaN`, `±inf`) fail with `Error::Runtime` at both `fit` and `apply`.
    - `scale: { method: standard | minmax, columns? }`: default columns are numeric (`int64`, `float64`) non-target; `standard` fits `offset = mean` and `scale = population stddev`, `minmax` fits `offset = min` and `scale = max - min` (all-null column fails). Outputs `float64` via `(x - offset) / scale`; `scale == 0` maps valid values to `0.0`; nulls remain null. Non-finite float values (`NaN`, `±inf`) fail with `Error::Runtime` at both `fit` and `apply`.
    - `encode: { method: ordinal | one_hot, columns? }`: default columns are `utf8` non-target; collects sorted unique non-null categories (`BTreeSet`) from `train`. `ordinal` outputs `int64` category indices (`-1` for unseen or null); `one_hot` replaces `<col>` in place with `float64` columns `<col>=<cat>` in category order (all `0.0` for unseen or null) and fails with `Error::Runtime` if a generated `<col>=<cat>` name collides with an existing or another generated column.
    - Explicit `columns` referencing `target`, a missing column, or an unsupported type fail with `Error::Runtime` naming the column.
- FR-PRE-2: user-defined transforms (Rust closure, WASM, external process — in v0.1 via [`std/external`](reference/external.md)).
- FR-PRE-3: fitted transforms are themselves artifacts (`kind: transform`, `format: json`, `payload/transform.json` = `{"v":1,"target":…,"input":[…],"steps":[…]}` serialized deterministically, `io_schema = { "input": […], "output": […] }` where `output` records the training output schema including `target`), capturing fitted steps (`select`, `impute`, `scale`, `ordinal`, `one_hot`) and, as configured, the time-series and calendar steps (`lag`, `window`, `diff`, `calendar`; additive variants, so the format stays `v: 1` and v0.1 files still load); never `filter` or `split`. `input` is the schema right before the first time-series step or the first `calendar` step before `split` (or before `split` when there is none). Time-series steps need the history rows of each series in the replayed input; a step whose source is the target fails with an explicit `Error::Runtime` when the target is absent (keeping history inside `mallops serve` is #85). `mallops_std::FittedTransform` reloads the artifact (`from_dir`, rejecting versions other than `1`) and replays it so serving applies the exact same preprocessing:
  - `apply_batch`: projects the incoming `RecordBatch` onto `input` columns in `input` order (`target` optional, extra columns ignored) with strict Arrow type checks (`Error::Runtime` naming the column, expected, and found types) before applying the fitted steps.
  - `apply_json`: accepts a JSON array of row objects keyed by `input` columns (`target` optional, unknown keys ignored, explicit `null` allowed; a missing key for a non-target column fails with `Error::Runtime("…row {i}: missing column '{col}'")`; `int64` columns accept whole-number floats; type mismatches report row index and column name), builds the `RecordBatch`, and applies the exact same steps as `apply_batch`.
- FR-PRE-4: **data validation**: check a tabular dataset against declared expectations before preprocessing or training — in v0.1, `mallops-std` provides `std/validate.tabular` (feature `validate`, not in `default`, enabled in `mallops-cli`; `Stage::Preprocess`, version `0.1.0`; see [`std/validate.tabular`](reference/validate.md)):
  - Ports: required input `data` (`kind: dataset`, `format: parquet`); outputs `data` (`kind: dataset`, `format: parquet`, same payload and manifest as the input, with a new `ArtifactId` because the runtime sets `parents` to the input per [ADR-0007 D3](adr/0007-core-contracts-revision.md)) and `report` (`kind: metrics`, `format: json`, `report.json`).
  - `with:` config (`deny_unknown_fields`, `${secret:` rejected): optional `schema` (list of `{ name, type }` in `bool | int64 | float64 | string | date32 | timestamp`), `allow_extra_columns` (default `true`), optional `min_rows`, optional per-column `checks` (`max_null_fraction`, `min`, `max`, `allowed`, `unique`; `min`/`max` take numbers for numeric columns or RFC 3339 strings for `timestamp` columns), and `on_fail: fail | skip` (default `fail`, unlike FR-EVL-2's `skip`). Incoherent configs (`min > max`, mixed numeric/timestamp `min`/`max`, `max_null_fraction` outside `[0, 1]`, non-finite numeric or unparseable timestamp bounds, a column without an active check, empty or non-`string`/`int64`/`bool` `allowed`, `allow_extra_columns: false` without `schema`) fail with `Error::Config`.
  - Evaluation & report: all checks are evaluated and every data problem (missing column, wrong type, `min`/`max` on non-numeric or non-timestamp column, `allowed` on `float64`) is recorded as a failed check rather than a runtime error. Nulls count only toward `max_null_fraction` (`0` rows ⇒ null fraction `0`; all-null columns pass `min`/`max`); `NaN` always fails `min`/`max`; `allowed` applies only to `string`/`int64`/`bool`; `unique` applies to `string`/`int64`/`float64`/`bool`/`date32`/`timestamp`. `report.json` is `{"v":1,"passed":…,"checks":[{"check", "column"?, "passed", "observed", "expected"}]}` in fixed deterministic order (`schema`, `min_rows`, columns alphabetically), serializing `NaN`/`±inf` as strings `"NaN"`/`"inf"`/`"-inf"`, `timestamp` extrema and `unique` examples as RFC 3339 UTC strings, and reporting `allowed`/`unique` violations as count + up to 5 sorted distinct examples (`unique` count = occurrences beyond the first). The `report` manifest carries `metadata.passed`.
  - Gate & caching: `CachePolicy::Deterministic { extra_hash: None }`. On failure, `on_fail: fail` returns `Error::Validation` with one item per failed check, per offending column for `schema`, never carrying data values (report paths `schema.<col>`, `min_rows`, `checks.<col>.<check>`, not YAML paths); `on_fail: skip` returns `BlockOutcome::Skipped` (reason `validation failed: <paths>`; downstream nodes with required inputs are skipped, `report` reaches only optional inputs, `mallops run` leaves `runs/latest.json` unchanged and exits `0`). Statistical drift detection is deferred to v0.3 (`FR-MON-3`), and streaming/out-of-core validation to v0.3 (`NFR-8`).
- FR-PRE-5: **dataset join**: combine two tabular datasets on key columns, so multi-source pipelines (readings + weather per site and timestamp + device metadata per device id) need no `std/external` script — in v0.2, `mallops-std` provides `std/join` (feature `join`, not in `default`, no new dependency, enabled in `mallops-cli`; `Stage::Preprocess`, version `0.1.0`; see [`std/join`](reference/join.md)):
  - Ports: required inputs `left` and `right` (`kind: dataset`, `format: parquet`); output `data` (`kind: dataset`, `format: parquet`).
  - `with:` config (`deny_unknown_fields`, `${secret:` rejected): required non-empty `on` (column names present in both inputs, or `{ left, right }` pairs, mixable; duplicates rejected), `how: inner | left` (default `inner`), `suffix` for non-key `right` columns clashing with `left` (default `_right`; `null`/`""` means none and a clash is then `Error::Config`), optional `validate: one_to_one | many_to_one`. A malformed or missing `on` and unknown keys fail with `Error::Config` in `mallops validate`.
  - Semantics: in-memory hash join; key types `int64`, `string`, `bool`, `date32`, `timestamp`, equal on both sides (a missing key column, differing or unsupported types such as `float64` fail with `Error::Runtime` naming the column); null keys never match (SQL semantics); output columns are all `left` columns then the non-key `right` columns (nullable), row order is `left` order then `right` order for many-to-many matches. `validate: many_to_one` fails with `Error::Runtime` on a duplicate `right` key (catching silent row explosion), `one_to_one` also on a duplicate `left` key.
  - Caching: `CachePolicy::Deterministic { extra_hash: None }`, stable output `ArtifactId`. Out of scope: `right`/`outer` and as-of joins, out-of-core joins (`NFR-8`). Example: `examples/join/`.

### 3.4 Training
- FR-TRN-1: native Rust training (`smartcore` for classic ML) — v0.1. The block is `std/train.smartcore` (version `0.2.0`, feature `train-smartcore`, not in `default`): binary and multiclass logistic regression, linear/ridge/lasso/elastic net, decision trees, random forests, extra trees, xgboost, kNN, Gaussian and Bernoulli Naive Bayes, k-means clustering, and `with.search` grid search with k-fold cross-validation; see [`std/train.smartcore`](reference/train-smartcore.md) and [ADR-0010](adr/0010-smartcore-model-format.md) (SVC/SVR, Multinomial/Categorical NB, DBSCAN, agglomerative, and LDA are out of scope; PCA/SVD is deferred to `#65`).
- FR-TRN-2: deep learning via burn/candle — v0.3.
- FR-TRN-3: **external trainer**: run any command/container (Python, R, Julia…) that reads input artifacts and writes outputs into a mallops-managed workspace directory — v0.1. This is how PyTorch, TensorFlow, scikit-learn, XGBoost are supported without Rust bindings. In v0.1 this is provided by the generic [`std/external`](reference/external.md) block (CLI contract v1). In v0.2 a thin Python SDK (`mallops` package implementing contract v1, see the [guide](guides/python-sdk.md), #121) lets a block be a decorated function; PyPI publication is tracked in #141.
- FR-TRN-4: hyperparameters, seed and environment recorded in the run lineage.

### 3.5 Model engineering
- FR-ENG-1: hyperparameter search (grid, random; Bayesian as plugin) as a block that fans out training sub-runs — v0.3 (v0.1: in-block grid search with k-fold CV in `std/train.smartcore` via `with.search`, #54; the generic fan-out block stays v0.3).
- FR-ENG-2: post-training transforms as blocks: quantization, pruning, format conversion (e.g. torch → onnx) — delegated to the relevant tool.

### 3.6 Model evaluation
- FR-EVL-1: standard metrics (accuracy, precision/recall/F1, ROC-AUC, RMSE, MAE, R², homogeneity/completeness/V-measure) — v0.1. In `mallops-std`, provided by `std/evaluate.classification`, `std/evaluate.regression`, and `std/evaluate.clustering` (feature `evaluate`, not in `default`; see [`std/evaluate`](reference/evaluate.md)).
- FR-EVL-2: **quality gates**: a pipeline can skip downstream consumers or fail when a metric falls outside configured thresholds (`min`/`max`, v0.1); comparing against the current production model is deferred to v0.2 (with the model registry).
- FR-EVL-3: custom metrics via plugins (in v0.1, external processes via [`std/external`](reference/external.md)).
- FR-EVL-4: **explainability**: model-agnostic permutation feature importance over `Predictor` + evaluate metrics — in v0.2, `mallops-std` provides `std/explain.permutation` (feature `explain = ["evaluate"]`, not in `default`, no new dependency, enabled in `mallops-cli`; `Stage::Evaluate`, version `0.1.0`; see [`std/explain.permutation`](reference/explain.md)):
  - Ports: required inputs `model` (`kind: model`) and `test` (`kind: features`, `format: parquet`), wired like `std/evaluate.*`; output `explanation` (`kind: metrics`, `format: json`).
  - `with:` config (`deny_unknown_fields`, `${secret:` rejected): required `metric` (one of the classification or regression metrics of `std/evaluate.*`, which deduces the task; clustering excluded), optional `target` and `positive` (same rules as `std/evaluate.*`), `n_repeats` (default `5`, `1..=100`), `seed` (default `0`), optional non-empty duplicate-free `features` subset of the model's features.
  - Semantics: computes one baseline `predict_batch` (missing `metric` on baseline fails with `Error::Config` before permuting), then for each feature (lexicographic order of the row keys, i.e. the model's input columns; values do not depend on the order) × `n_repeats` shuffles that column with a per-feature `SplitMix64` stream seeded by `blake3(seed ‖ feature_name)` and Fisher-Yates, checking `ctx.cancel()` before each `predict_batch` (total cost `(1 + F · R)` calls). Importance is performance degradation (`baseline - permuted`; `permuted - baseline` for `rmse`/`mae`), aggregated as mean and population stddev (`ddof = 0`). Emits a flat `metrics.json` (`baseline`, `<feat>.importance_mean`, `<feat>.importance_std`) with manifest metadata `role: "explanation"`, `method: "permutation"`, `metric`, `n_repeats`, `seed`, `target`, `rows`, `positive` (binary classification only) and `ranking` (`importance_mean` desc, ties by name). `CachePolicy::Deterministic { extra_hash: None }`. Known limitation: operates on transformed columns (one-hot categories are scored individually); grouped features (`with.groups`) or a `package` + raw-data variant is deferred to v0.3.

### 3.7 Model packaging
- FR-PKG-1: package = self-contained `format: dir` artifact bundling a `model`, an optional fitted `transform`, optional `metrics`, and a deterministic `package.json` (`schema_version: 1`, `flavor`, composed `io_schema`, and embedded source IDs/manifests) with a `Package::load` helper — v0.1 (`std/package`, feature `package`, not in `default`; see [`std/package`](reference/package.md)). Recording environment/runtime `requirements` is deferred to a later release.
- FR-PKG-2: optional OCI image output for serving — v0.3.
- FR-PKG-3: artifact signing (Sigstore/cosign or ed25519) — v0.3.

### 3.8 Model versioning
- FR-VER-1: model registry backed by the artifact store: name → versions → stages (`staging`, `production`, `archived`), `mallops models` and `mallops_core::models` — v0.2 ([`mallops models`](reference/models.md), [ADR-0011](adr/0011-model-registry.md)).
- FR-VER-2: every version links to the run lineage that produced it (data hashes, code version, config): the version records its `package` id and `run` id (`--run`, else the latest run if it produced the package), and `mallops models show` lists the transitive `parents` of the package (datasets, transforms, models) read from the manifests.

### 3.9 Deploy
- FR-DEP-1: deploy targets as blocks: local process, Docker, Kubernetes manifest, SSH host, edge fleet — v0.2+.
- FR-DEP-2: strategies: replace, canary, shadow — v0.3.
- FR-DEP-4: remote execution of pipeline nodes (remote runners, Kubernetes jobs) — v0.3.
- FR-DEP-3: rollback to a previous registry version in one command: `mallops models promote <name> <version> production` (the current `production` version becomes `archived`) — v0.2.

### 3.10 Model serving
- FR-SRV-1: HTTP/JSON inference server (`mallops serve [PACKAGE_ID]`) running as a native process outside the batch DAG, consuming a `package` artifact produced by `mallops run` (behind the `serve-http` Cargo feature of `mallops-std`; enabled in `mallops-cli`) — v0.1 ([ADR-0007](adr/0007-core-contracts-revision.md)). Exposes `GET /health` (unauthenticated liveness probe reporting active `package` id and `flavor`, or `null` while loading), `GET /ready` (v0.2: unauthenticated readiness probe returning `503 {"status":"loading"}` before initial load and `200` once loaded, staying `200` during hot-swap), and `POST /predict` (single JSON object → object, array of objects → ordered array, `[]` → `[]`, `503 {"error":"package not loaded"}` before initial load; replays any bundled `FittedTransform` before calling `Predictor`), with optional bearer-token auth from `MALLOPS_SECRET_<NAME>`, body size limit (default 10 MiB), request timeout (default 30 s), concurrency cap (default 64), optional dynamic batching (v0.2: `--max-batch-size`, default `1` = off; `--max-batch-delay-ms`, default `5` ms), metadata-only request logs, `--trust-unsafe-flavors` enforcement, and zero-downtime `SIGHUP` hot-swap on Unix via `runs/latest.json`. See [`mallops serve`](reference/serve.md).
- FR-SRV-2: liveness probe (`GET /health`) in v0.1 (`FR-SRV-1`); dedicated readiness probe (`GET /ready`) and HTTP dynamic batching (`--max-batch-size`, `--max-batch-delay-ms`) — v0.2; gRPC endpoint — v0.2 (`#129`).
- FR-SRV-4: MQTT transport (`serve.transport: mqtt`): read requests from a topic, predict, publish to a response topic; at-least-once, acknowledged after the prediction is published — v0.3 ([ADR-0009](adr/0009-mqtt-blocks-and-serve-transport.md)).
- FR-SRV-3: **backend-agnostic**: the server dispatches to a `Predictor` chosen by the package flavor (`smartcore-*` and `sklearn-pickle` external Python process in v0.1; `onnx` via `tract` in v0.2 behind the `predict-onnx` feature of `mallops-std`, enabled in `mallops-cli` — [ADR-0008](adr/0008-edge-build-profiles-and-on-device-training.md) refers to this feature as `predict-tract`, and `profile-edge` in `#38` will use `predict-onnx`; future: ort, candle, burn, llama.cpp…) via `PredictorRegistry::get`. In v0.1 the minimal `Predictor` contract lives in `mallops-std` (shared by `evaluate`, `predict.batch`, and `serve`) and is promoted to `mallops-core` before 1.0 ([ADR-0007](adr/0007-core-contracts-revision.md)). See the [Predictor contract reference](reference/predictor.md).
- FR-SRV-5: **batch inference** inside the DAG: apply a `package` (fitted transform + `Predictor`) to a raw Parquet `dataset` and emit the predictions as a Parquet `dataset` artifact (`metadata.role: "predictions"`) — v0.1 (`std/predict.batch`, `Stage::Deploy`, feature `predict-batch`, not in `default`, enabled in `mallops-cli`; see [`std/predict.batch`](reference/predict-batch.md)).
- FR-SRV-6: **batch multi-step forecasting** inside the DAG: apply a `package` trained with time-series preprocessing steps (`lag`, `window`, `diff`) to a Parquet `history` `dataset` and emit a recursive `horizon`-step forecast as a Parquet `dataset` artifact (`metadata.role: "forecast"`, `metadata.rows`, `metadata.horizon`) — v0.2 (`std/predict.forecast`, `Stage::Deploy`, feature `predict-forecast = ["predict-batch", "preprocess-tabular"]`, not in `default`, enabled in `mallops-cli`; see [`std/predict.forecast`](reference/predict-forecast.md)). Online `/forecast` in `mallops serve` is out of scope for v0.2.

### 3.11 Monitoring and logging
- FR-MON-1: structured logs (`tracing`) for every run and every request — v0.1.
- FR-MON-2: Prometheus metrics and OpenTelemetry traces — v0.3.
- FR-MON-3: data/prediction drift detection (PSI, KS test) as blocks — v0.3.

### 3.12 Retrain
- FR-RET-1: triggers as blocks: schedule (cron), drift alert, new data, manual — v0.3.
- FR-RET-2: a trigger starts a pipeline run; evaluation gates decide promotion.

### 3.13 Edge
- FR-EDG-1: `mallops-edge` agent: single static binary, cross-compiled for aarch64/armv7/x86_64, inference-only by default (`profile-edge` of `mallops-std`, which includes HTTP and MQTT serving) — v0.4 ([ADR-0008](adr/0008-edge-build-profiles-and-on-device-training.md)).
- FR-EDG-2: local serving with any `Predictor` backend, offline-capable.
- FR-EDG-3: distributed monitoring: nodes buffer metrics/drift stats locally and push them when connected.
- FR-EDG-4: federated learning: central aggregator (FedAvg, FedProx as plugin), nodes train locally, only model updates leave the device; optional secure aggregation and differential privacy as plugins.
- FR-EDG-5: fleet deploy: pull-based model updates with signature verification.
- FR-EDG-6: on-device online learning (`online` feature): a finite DAG (ingest new labelled samples, e.g. from MQTT → train from the current model via an optional `base` input → evaluate gate → package) produces a new immutable package; serving hot-swaps to it only if the gate passes, with rollback and bounded retention ([ADR-0008](adr/0008-edge-build-profiles-and-on-device-training.md)).

### 3.14 Lineage
- FR-LIN-1: the runtime emits lineage events (`RunStarted`, `BlockStarted`, `ArtifactProduced`, `BlockFinished`, `RunFinished`) with RFC 3339 UTC millisecond timestamps (`YYYY-MM-DDTHH:MM:SS.mmmZ`, computed from `SystemTime` without an external date crate) — v0.1. `RunStarted` carries `pipeline_hash` (domain-separated BLAKE3 `"mallops pipeline v1"` over canonical JSON of the topologically ordered nodes: `id`, `use`, `BlockSpec.version`, `config_hash`, `in`, `seed`), `git_commit` (`None` in the core library; populated by `mallops-cli`), and `host` (`os`, `arch`, `hostname` from `HOSTNAME`/`COMPUTERNAME` or `"unknown"`, `mallops_version`). Each started node emits `BlockStarted` (`block` string, `block_version`, `config_hash`, `seed`, `inputs`), one `ArtifactProduced` per output (including cache hits), and `BlockFinished` (`status`, `duration_ms`, `cached: true` on cache hits). Nodes that never start (`Skipped` or `Cancelled` before execution) emit only `BlockFinished` with `duration_ms: 0`. `RunFinished` reports `Cancelled` if the run was cancelled, else `Succeeded` if `RunSummary::is_success()`, else `Failed`.
- FR-LIN-2: events go to pluggable `LineageSink`s; the core ships `JsonSink` (default in `RuntimeConfig::new`), writing `runs/<run-id>/lineage.json` = `{"v":1,"run":"<run-id>","events":[...]}` (events internally tagged with `"event"` in `snake_case`) via `ArtifactStore::put_meta`, rewritten on every event so the file stays valid JSON after a crash — v0.1. `mallops_core::lineage::conformance::check_sink` provides a shared conformance suite reusable by future sinks. The `sqlite` sink (`SqliteSink` in `mallops-std`, feature `lineage-sqlite`, one `INSERT` per event in WAL mode with a 5 s `busy_timeout`; tables/views `events`, `runs`, `artifacts`, schema v1 in `PRAGMA user_version`) ships in v0.2 ([reference](reference/lineage.md)); the `openlineage` sink (`OpenLineageSink`, feature `lineage-openlineage`: one OpenLineage 2-0-2 `RunEvent` `POST` per event to the full `url`, best effort, optional Bearer token from `api_key_secret`) ships in v0.2 ([reference](reference/lineage.md#openlineage)); the `mlflow` sink (`MlflowSink`, feature `lineage-mlflow`: a parent run per pipeline run and a nested run per node on an MLflow tracking server, `with:` as params, numeric metrics of `kind: metrics` artifacts, best effort, optional Bearer token from `token_secret`) ships in v0.2 ([reference](reference/lineage.md#mlflow)).
- FR-LIN-5: experiment tracking: list and compare runs, their configs and metrics (`mallops runs list/compare`) on top of lineage and the SQLite sink — v0.2.
- FR-LIN-3: multiple sinks can be active at once via `RuntimeConfig::lineage` (YAML `lineage:` mapping lives in `mallops-cli`); an empty sink list (`lineage: off`) disables lineage entirely while caching still works (it relies on artifact hashes and `cache/<key>.json`, not on lineage). A sink returning `Err` from `record` logs a `tracing::warn!` and never fails the run; a sink that cannot be opened or built (e.g. `SqliteSink::open`, `OpenLineageSink::new`, `MlflowSink::new`) is a startup error of `mallops run` (`lineage sink sqlite: <path>: <cause>`, `lineage sink openlineage: <cause>`, `lineage sink mlflow: <cause>`, exit 1, no node runs). `OpenLineageSink` and `MlflowSink` never block the run on the network: events are queued and delivered best effort (bounded wait at `run_finished`), so some may be lost.
- FR-LIN-4: secrets are never written to any sink, log, workdir, or store (verified by `lineage_anti_leak_*`).

## 4. Non-functional requirements

| Id | Requirement |
|---|---|
| NFR-1 Performance | Core overhead per block < 5 ms (median on `MemoryStore`, checked by the ignored test `runtime_nfr1_block_overhead`); independent branches run in parallel. |
| NFR-2 Reproducibility | Same config + same input hashes + same seed ⇒ same artifact hashes for deterministic blocks; unchanged nodes are not re-executed: their outputs are served from the content-hash cache (`NodeSummary.cached`), `cache: false` or `--no-cache` (`RuntimeConfig::no_cache`) bypass it. |
| NFR-3 Portability | Linux, macOS, Windows; x86_64 and aarch64. Edge targets armv7. |
| NFR-4 Security | Secrets only via redacted `${secret:NAME}` references (never written to `config.json`, cache keys, `config_hash`, logs, workdir, store, or lineage; checked by `lineage_anti_leak_*`); `mallops.yaml`, native blocks, and external processes are trusted code — sandboxing applies only to WASM plugins; unsafe code-executing model flavors require explicit opt-in at serve time; signed artifacts from v0.3. |
| NFR-5 Observability | Every run emits structured `tracing` logs (per-node `node` span, warnings on cache or lineage sink errors) and, unless `lineage: off` (`RuntimeConfig::lineage` empty), a lineage record (`runs/<run-id>/lineage.json` by default, rewritten incrementally per event; or rows in a SQLite database with the `sqlite` sink). |
| NFR-6 Stability | Semantic versioning; public API of `mallops-core` frozen at 1.0 (`#[non_exhaustive]` on extensible public types). MSRV documented and tested in CI. |
| NFR-7 Footprint | `mallops-core` compiles without any ML, cloud-SDK, `object_store`, database, or HTTP/gRPC dependency; dependencies are restricted to the explicit allowlist (`tokio`, `serde`, `serde_json`, `blake3`, `tracing`, `thiserror`, `ulid`, `tempfile`) plus feature-gated `yaml` (`yaml_serde`, default) and `schema` (`schemars`, optional) ([ADR-0007](adr/0007-core-contracts-revision.md)). |
| NFR-8 Data scale | In v0.1 the tabular std blocks load a whole dataset in memory (Arrow); streaming / out-of-core processing in chunked Arrow batches comes in v0.3, and larger-than-memory data can always go through `std/external` (Polars, DuckDB, Spark). |

### 4.1 Trust model

mallops enforces explicit trust boundaries ([ADR-0007](adr/0007-core-contracts-revision.md)):

- **Pipeline definitions (`mallops.yaml`) are trusted code.** Running `mallops run` is equivalent to executing a build script: native blocks run in-process, external blocks run arbitrary configured commands (`command:`), and `mallops run` spawns `git rev-parse HEAD` (best-effort, in the directory of `mallops.yaml`, stderr discarded; failure yields `None`) to record `RunStarted.git_commit`. By contrast, `mallops validate` and `mallops graph` **never** execute user code, spawn external processes (not even `git`), or create the artifact store directory. `mallops store verify` likewise never runs blocks or spawns external processes.
- **Plugin isolation boundaries.** Only WASM component plugins (post-v0.1) execute inside a capability-restricted sandbox. Native Rust blocks have no isolation; external CLI and gRPC blocks run as host processes. In v0.1, external CLI blocks execute via `argv` (never through a shell), with an explicit allowlisted environment and an isolated workdir, but this is process hygiene rather than a security sandbox.
- **Model flavor deserialization.** Formats such as `pickle`, `joblib`, `sklearn-pickle`, and `torchscript` execute arbitrary code when loaded. `Predictor` implementations declare `executes_code(&self) -> bool`, and `PredictorRegistry::get` (used by `mallops serve`) refuses to load code-executing flavors (`Error::Config`) unless `--trust-unsafe-flavors` is explicitly passed. Native `smartcore-*` flavors deserialize pure data (`executes_code = false`) and apply structural validation plus `catch_unwind` to protect serving availability ([ADR-0010](adr/0010-smartcore-model-format.md)). Prefer non-executing formats (`onnx`, `safetensors`, `smartcore-*`, `skops`) and, from v0.3, cryptographically signed packages. See the [Predictor contract reference](reference/predictor.md).
- **Secrets.** `${secret:NAME}` references are resolved on demand through a `SecretProvider` (`MALLOPS_SECRET_<NAME>` environment variable in v0.1) into an opaque `Secret` newtype whose `Debug`/`Display` output is redacted (`"***"`) and which does not implement `Serialize`. Secrets never enter `Context.config`, `config.json`, cache keys, `config_hash`, logs, or lineage sinks.
- **Store integrity.** `ArtifactId` (strict 64 lowercase hex chars) and `RelPath` (relative POSIX UTF-8 path with no `..` or root prefixes) are strictly validated. `ArtifactStore` rejects symlinks and special files, stores payloads read-only on `LocalStore`, and materializes copies on `fetch` so blocks can never mutate stored artifacts in place.

## 5. Pipeline definition (`mallops.yaml`)

```yaml
version: 1
name: churn-classifier

store:                   # artifact store (optional, this is the default)
  kind: local            # local | memory | object (path: s3://… gs://… az://…) | plugin:<name>
  path: ./.mallops

lineage:                 # optional; default is [{ sink: json }]
  - sink: json
  - sink: openlineage
    with: { url: "${env:OPENLINEAGE_URL}" }   # full endpoint, e.g. http://localhost:5000/api/v1/lineage
  # lineage: off         # disable completely

blocks:
  raw:
    use: std/ingest.csv
    with:
      path: data/customers.csv

  features:
    use: std/preprocess.tabular
    in: { data: raw.dataset }
    with:
      target: churned
      steps:
        - split: { test: 0.2, seed: 42 }     # optional `validation: 0.1` adds `features.validation`
        - impute: { strategy: median }
        - scale: { method: standard }

  model:
    use: std/external                  # any language, any library
    in: { train: features.train }
    with:
      command: ["python", "./train.py"]
      inputs: { train: features }
      outputs: { model: model }
      flavor: sklearn-pickle
      params: { n_estimators: 200 }

  eval:
    use: std/evaluate.classification
    in: { model: model.model, test: features.test }
    with:
      gate: { metric: f1, min: 0.80 }

  package:
    use: std/package
    in: { model: model.model, preprocess: features.transform, metrics: eval.metrics }

serve:                   # optional serving config read by `mallops serve` (not a DAG node)
  package: package.package
  host: 127.0.0.1
  port: 8080
```

Rules:
- `blocks:` defines the finite batch DAG executed by `mallops run`. Long-running serving lives in the optional top-level `serve:` section (read by `mallops serve`, never started by `mallops run`).
- `use` references a block by `namespace/name`, where `name` is `stage[.variant]` (e.g. `std/ingest.csv`, `std/package`). Each segment starts with `[a-z0-9]` and contains only `[a-z0-9_-]`; anything else fails as a malformed block reference (`std/…` built-in in v0.1; `plugin/…`, `wasm:path.wasm`, and `grpc:host:port` are reserved for post-v0.1 plugin runtimes and fail with a clear error in v0.1).
- `in` wires named inputs to `<block>.<output>` (split at the first `.`); this defines the DAG. Cycles and self-loops are rejected.
- `with` is block-specific config, validated by `Block::validate_config` (using `serde` in v0.1; optional JSON Schema validation behind the `schema-validate` feature). Each block also supports `cache: false` to bypass caching for that node and an optional `seed:` (u64) for deterministic blocks; the seed is part of the cache key, so changing it re-executes the node. The run-level `--no-cache` (`RuntimeConfig::no_cache`) bypasses the cache for every node.
- Validation (`PipelineConfig::validate`, behind `mallops validate`) runs in one pass, never calls `Block::run`, and reports every problem at once as `Error::Validation(Vec<ValidationError>)`, each with a dotted `path`: `blocks.<id>.use` (unknown block, or a `Stage::Serve` block, which is not a DAG node), `blocks.<id>.in.<port>` (malformed reference, unknown upstream node or output port, undeclared input port, `kind`/`format`/`flavor` mismatch, required input not connected), `blocks.<id>.with[.<sub>]` (errors of `Block::validate_config` and `Block::resolve_ports`, prefixed with `blocks.<id>.with`), `blocks.<id>` (one error per cycle, on its first node by id, listing the nodes) and `serve.package` (not `<node>.<output>`, unknown node or output, or kind other than `package`). A node whose block is unknown, is a `Stage::Serve` block, or whose `with:` fails `validate_config` or `resolve_ports` is unresolved: checks that need its ports (declared input ports, required inputs, output ports, `kind`/`format`/`flavor` compatibility of the edges touching it, `serve.package` pointing at it) are skipped, so one root cause yields one error. When `validate_config` fails, `resolve_ports` is not called. Nodes of the validated pipeline are in topological order, ties broken by node id.
- Execution (`Runtime::run`, behind `mallops run`) runs nodes of the validated pipeline as soon as all their upstream nodes have finished, at most `--jobs` (`RuntimeConfig::max_jobs`, `0` counts as `1`) blocks at a time, and returns a `RunSummary` with one `NodeSummary` per node: `status` (`Succeeded`, `Failed`, `Skipped`, `Cancelled`), `duration`, committed output ids, `cached` (outputs served from the cache), and a skip/cancel `reason` or the `error`. Node outcomes never make `run` return `Err`; only runtime failures do (for example, the run workdir cannot be created). Rules:
  - A node whose block or output commit fails is `Failed`; all its descendants are `Cancelled` without running, with a reason naming the failed node. Independent branches finish.
  - `BlockOutcome::Skipped` marks the node `Skipped` (outputs it still returns are committed). A consumer is `Skipped` without running when any **required** input comes from a `Skipped` node or was not committed, even if its other inputs succeeded (fan-in). An optional input without a committed artifact is simply absent. If a node has both a failed/cancelled and a skipped parent, it is `Cancelled`. For `std/evaluate.*` quality gates (`gate: { metric, min?, max?, on_fail: skip | fail }`, default `skip`), a failed `skip` gate commits `metrics`, blocks consumers that wire `eval.metrics` as a **required** input, and also causes [`std/package`](reference/package.md) to return `Skipped` whenever `metrics` is wired (even though its `metrics` port is optional), leaving `runs/latest.json` unchanged; `on_fail: fail` returns `Error::Block` without committing `metrics` and cancels descendants (see [`std/evaluate`](reference/evaluate.md)).
  - Cancellation is cooperative: once the run's `CancelToken` fires, no new node starts (`Cancelled`, reason `run cancelled`); a running block that returns `Error::Cancelled` is `Cancelled` (not `Failed`). Nothing is aborted forcibly.
  - Output drafts are validated before any `store.put` (errors at `out.<port>`): every draft names a declared output port and satisfies its `kind`/`format`/`flavor`; a `Produced` outcome provides every required output; `File`/`Dir` payloads canonicalize inside the node workdir to a regular file / a directory, and the canonical path is what the store receives. The runtime sets `parents` to the node's input ids (sorted, deduplicated). Payload content (nested symlinks, special files inside a `Dir`) is checked by the store during `put`; if that fails the node is `Failed`, and outputs of the same node committed before stay in the store as unreferenced artifacts (immutable, harmless, removed by a later GC).
  - Cache (NFR-2): after the node gets its job slot, the cache is bypassed when `cache: false` is set or `no_cache` is on (`Block::cache_policy` is then not called); otherwise `Block::cache_policy` is consulted (an error fails the node; `extra_hash` must not depend on secrets) and `Uncacheable` bypasses it too. Otherwise a hit (all recorded output artifacts still in the store) marks the node `Succeeded` with `cached: true`, its outputs taken from the entry, and the block is not run; a miss runs it. Only `Succeeded` nodes are cached (`Skipped`, `Failed`, `Cancelled` always re-run). Failing to write the entry, or a store error while reading it (treated as a miss), is a warning, the node stays `Succeeded`. A rerun re-executes every node that did not succeed, plus the descendants whose inputs changed.
  - Each run gets a temporary workdir under `RuntimeConfig::workdir_root` (which may be relative) with one subdirectory per node; `ctx.workdir()` is always absolute and canonical. The run workdir is removed when the run ends.
- Values may reference environment variables `${env:NAME}` (resolved into `config` and included in `config_hash`; `NAME` is `[A-Za-z0-9_]+`; interpolated only in string values of each block's `with`, of lineage sink `with`, and in `store.path`, never in keys, `in`, `seed` or elsewhere; replaced text is not re-scanned; no escape syntax; a missing variable is an error naming the file and the block, sink or `store.path`) and secrets `${secret:NAME}` (same `NAME` charset, validated at load; kept literally in the config, never resolved at load time; resolved on demand via `MALLOPS_SECRET_<NAME>` in v0.1 into a redacted `Secret`, never written to `config.json`, cache keys, logs, or lineage).
- Unknown keys are rejected (`deny_unknown_fields`); `lineage` accepts only `off` or a list of sinks; `version` must be `1`; duplicate block ids (or `in` ports) are rejected. Syntax and schema errors are reported as `<file>:<line>:<column>: <message>`.
- Store and lineage backend mapping in the v0.1 CLI (`check_backends`, enforced by `validate`, `run`, and `store verify`):
  - `store.kind` accepts `local` (`LocalStore` at `<yaml-dir>/<store.path>`, where `<yaml-dir>` is the parent directory of the `mallops.yaml` path, defaulting to `.` when empty), `memory` (`MemoryStore`) and `object` (`ObjectArtifactStore` on the URL in `store.path`, needs the `store-remote` feature, on by default; see FR-STO-3). Any other `store.kind` fails with an error.
  - `lineage: off` disables lineage (`RuntimeConfig::lineage = vec![]`); otherwise every configured sink must be `sink: json` (`JsonSink` on the configured store) or, since v0.2, `sink: openlineage` (`OpenLineageSink`; `with.url` required, `namespace`, `api_key_secret`, `timeout_secs` optional; unknown keys rejected) or `sink: mlflow` (`MlflowSink`; `with.tracking_uri` required, `experiment`, `token_secret`, `timeout_secs` optional; unknown keys rejected) or `sink: sqlite` (`SqliteSink`, `with.path` relative to the directory of `mallops.yaml`, default `<store.path>/lineage.db` with a `local` store and mandatory with `memory`/`object`; unknown `with` keys and `${secret:…}` paths are rejected). Any other sink name fails with ``unsupported lineage sink `X` (supported: `json`, `sqlite`, `openlineage`, `mlflow`)``.
- Built-in blocks in `mallops-cli`: `core/noop` (version `1.0.0`, `Stage::Custom`, optional input `in: blob`, output `out: blob` with `format: noop` and empty payload; test affordances `fail: "<message>"` and `skip: "<reason>"` in `with:`) plus all feature-enabled standard blocks registered via `mallops_std::register_std(&mut registry)` (so far: `std/evaluate.classification`, `std/evaluate.clustering`, `std/evaluate.regression`, `std/explain.permutation`, `std/external`, `std/ingest.csv`, `std/ingest.parquet`, `std/join`, `std/package`, `std/predict.batch`, `std/predict.forecast`, `std/preprocess.tabular`, `std/train.smartcore`, `std/validate.tabular`).
- Latest run pointer (`runs/latest.json`): after `mallops run`, if and only if every node is `Succeeded`, the CLI writes `runs/latest.json` via `ArtifactStore::put_meta` (`meta/runs/latest.json` on `LocalStore`) as `{"v":1,"pipeline":"<name>","run":"<run-id>","outputs":{"<node>":{"<port>":"<artifact-id>"}}}` (deterministic key order via `BTreeMap`), so `mallops serve` can resolve `serve.package` without an explicit id. If any node is `Skipped` (with no failed/cancelled nodes), `mallops run` leaves any previous `runs/latest.json` unchanged, prints `latest.json not updated: <S> skipped`, and exits `0`. A failed run leaves any previous `runs/latest.json` unchanged and exits `1` (`error: run failed`).
- A JSON Schema for `mallops.yaml` can be generated via the optional `schema` feature (`schemars`) for editor completion.

### 5.1 CLI (`mallops`)

Global flags: `--version` (`-V`), `-v` / `--verbose` (stderr `tracing` logs at `DEBUG` instead of `WARN`), and `-f` / `--file <PATH>` (default `mallops.yaml`).

Exit codes: `0` on success, `1` on configuration, validation, runtime, or store verification error, `2` on CLI argument/usage error (`clap`).

| Command | Behavior |
|---|---|
| `mallops init [DIR]` | Writes a minimal runnable `mallops.yaml` (two `core/noop` nodes, `hello` → `world`) into `DIR` (default `.`, creating missing parent directories); fails if `mallops.yaml` already exists. |
| `mallops validate` | Parses and validates `mallops.yaml` (including `serve:` if present) and checks supported store/lineage backends without executing blocks or spawning processes. Prints `ok: <name> (<N> blocks)` on stdout, or every validation error (`error: <path>: <message>`) on stderr. |
| `mallops run [--jobs N] [--no-cache]` | Validates and executes the batch DAG (`blocks:` only; ignores `serve:`). Changes the working directory to the directory of `mallops.yaml` so relative paths in block configs (such as `std/ingest.*` `path`) resolve against the pipeline directory, matching `store.path`. `--jobs N` overrides `RuntimeConfig::max_jobs` (default: available parallelism; `0` counts as `1`); `--no-cache` bypasses the cache. Populates `git_commit` via best-effort `git rev-parse HEAD` in the `mallops.yaml` directory. Prints one line per node in topological order (`<node> <status>[ (cached)] <ms>ms[: <reason/error>]`) followed by `run <run-id>: <E> executed, <C> cached, <F> failed, <S> skipped, <X> cancelled` (`executed` = non-cached `Succeeded`). Writes `runs/latest.json` only when every node is `Succeeded` (if any node is `Skipped`, prints `latest.json not updated: <S> skipped` and exits `0`); exits `1` on failure. Ctrl-C (SIGINT) cancels the run cooperatively through the run's `CancelToken`: running nodes end `Cancelled` (`std/external` kills its child's process group), the summary is printed and the exit code is `1`. |
| `mallops graph [--format mermaid\|dot]` | Prints the validated DAG in topological order as Mermaid (`flowchart TD`, default) or Graphviz DOT (`digraph`), with edges labeled by input port name, without executing blocks or spawning processes. |
| `mallops blocks list` | Prints registered blocks (`ID`, `VERSION`, `STAGE`, `INPUTS`, `OUTPUTS`; optional inputs suffixed with `?`, empty port list shown as `-`), sorted by block id. |
| `mallops store verify <ID>` | Parses `<ID>` as an `ArtifactId`, checks backends, opens the configured store (for `kind: local`, fails with `store not found: <path>` without creating it if absent), and calls `ArtifactStore::verify`. Prints `ok: <id>` on stdout on success; exits `1` on invalid id, missing store/artifact, or corruption/tampering. |
| `mallops models register <NAME> [--package ID] [--run RUN]` / `list` / `show <NAME>` / `promote <NAME> <VERSION> <STAGE>` | Model registry on the artifact store (v0.2; requires a persistent store, `memory` is rejected). See [`mallops models`](reference/models.md). |
| `mallops serve [PACKAGE_ID] [--host HOST] [--port PORT] [--trust-unsafe-flavors] [--max-body-bytes N] [--timeout SECS] [--max-concurrency N] [--max-batch-size N] [--max-batch-delay-ms MS] [--auth-token-secret NAME]` | Serves a `package` artifact over HTTP/1.1 (`GET /health`, `GET /ready`, `POST /predict`) as a native process outside the batch DAG (requires a persistent store; logs at `INFO` by default). Precedence: CLI flags > `serve:` in `mallops.yaml` > defaults (`127.0.0.1:8080`, 10 MiB, 30 s, 64, batch size `1`, batch delay `5` ms). Without `PACKAGE_ID`, resolves `serve.package` from `runs/latest.json` (matching `pipeline`; otherwise `error: no successful run: run \`mallops run\` first`). Binds and serves probes before loading the initial package, prints `serving <id> on http://<addr>` once loaded, shuts down gracefully on `Ctrl-C` / `SIGTERM`, and hot-swaps via `runs/latest.json` on Unix `SIGHUP` (ignored with a warning when `PACKAGE_ID` is explicit). See [`mallops serve`](reference/serve.md). |

## 6. Artifact contract

```
<store>/artifacts/<blake3-hash>/
├── manifest.json
└── payload/…          # any files, opaque to the core
```

```json
{
  "schema_version": 1,
  "kind": "model",
  "format": "pickle",
  "flavor": "sklearn-pickle",
  "io_schema": { "input": [{"name": "age", "type": "f64"}], "output": [{"name": "churned", "type": "f64"}] },
  "metadata": { "framework": "scikit-learn", "framework_version": "1.6.0" },
  "parents": ["<hash>", "<hash>"]
}
```

Per-run provenance (`run`, `node`) is **not** part of `manifest.json`; it is recorded in `LineageEvent::ArtifactProduced` so identical deterministic runs produce identical `ArtifactId`s ([ADR-0007](adr/0007-core-contracts-revision.md)). Cryptographic signatures (`FR-PKG-3`, v0.3) are stored alongside artifacts rather than inside `manifest.json`.

**Canonical `ArtifactId` encoding (`v1`):**
1. Initialize a BLAKE3 keyed hasher with `blake3::derive_key("mallops artifact v1")`.
2. Serialize `Manifest` as canonical compact JSON (object keys sorted by UTF-8 byte order, numbers in `serde_json` format — not RFC 8785 — `io_schema: null` omitted as absent, and `parents` sorted lexicographically and deduplicated) and hash `u64::to_le_bytes(len) || manifest_json_bytes`.
3. Collect all payload files via validated `RelPath` (relative UTF-8 POSIX paths with `/` separators, no `..`, no symlinks) sorted bytewise; hash `u64::to_le_bytes(file_count)` followed by `len(path) || path || len(content) || blake3(content)` for each file (all lengths as `u64` little-endian).
4. Encode the 32-byte digest as 64 lowercase hexadecimal characters.

| `kind` | Typical `format` values | Notes |
|---|---|---|
| `dataset` | `parquet`, `arrow-ipc`, `csv`, `json`, `images`, `tfrecord`, any | Arrow/Parquet is the interchange default for std blocks only ([ADR-0002](adr/0002-arrow-default-interchange.md)): `std/ingest.*` emit `format: parquet` with a single uncompressed `payload/data.parquet` file (`created_by: "mallops-std"`, deterministic per `mallops-std` version, source schema metadata stripped); `std/predict.batch` emits `format: parquet` (`payload/data.parquet`) with `metadata.role: "predictions"`, `metadata.rows`, and columns `[keep…, prediction, probability?]` ([`std/predict.batch`](reference/predict-batch.md)); `std/predict.forecast` emits `format: parquet` (`payload/data.parquet`) with `metadata.role: "forecast"`, `metadata.rows`, `metadata.horizon`, and columns `[group_by…, order_by, step, prediction]` ([`std/predict.forecast`](reference/predict-forecast.md)) |
| `features` | as dataset | preprocessed feature splits: `std/preprocess.tabular` emits `format: parquet` (`payload/data.parquet`, uncompressed) with `metadata["target"]` and `io_schema: {"features": [{"name", "type"}], "target": {"name", "type"}}` |
| `transform` | `json`, `bin`, `pickle`, any | fitted preprocessor (scaler, imputer, encoder…) reused by `package` and `serve`: `std/preprocess.tabular` emits `format: json` (`payload/transform.json` = `{"v":1,"target":…,"input":[…],"steps":[…]}`) with `io_schema: {"input": [{"name", "type"}], "output": [{"name", "type"}]}` |
| `model` | `json`, `onnx`, `safetensors`, `torchscript`, `pickle`, `joblib`, `gguf`, `xgboost-json`, `savedmodel`, any | `flavor` selects the predictor: `std/train.smartcore` emits `format: json` (`payload/model.json`), `flavor: smartcore-logistic`, `smartcore-linear`, or a native `smartcore-<algorithm>` flavor ([ADR-0010](adr/0010-smartcore-model-format.md)), and `io_schema: {"input": [{"name", "type"}], "output": [{"name", "type"}]}` (same shape as `transform`; see [`std/train.smartcore`](reference/train-smartcore.md)) |
| `metrics` | `json` | key → number map + optional plots |
| `package` | `dir`, `oci` | self-contained `format: dir` bundle (`payload/package.json`, `model/`, optional `transform/` and `metrics/`) carrying `flavor` and composed `io_schema` ([`std/package`](reference/package.md)); `oci` in v0.3 |
| `blob` | any | escape hatch |

**Predictions convention (`std/predict.*`):** every `std/predict.*` block emits `kind: dataset` (`format: parquet`) with `metadata.role` (`"predictions"` for `std/predict.batch`, `"forecast"` for `std/predict.forecast`). There is no separate `predictions` `ArtifactKind`; consumers that require predictions or forecasts verify `metadata.role` at runtime (failing with `Error::Config` otherwise). A dedicated `ArtifactKind` will be evaluated via an ADR when needed (for example, drift monitoring in v0.3).

**Model flavor code-execution safety:**

| Flavor / format | Executes code on load? | Serving default |
|---|---|---|
| `onnx`, `safetensors`, `smartcore-*` (canonical & native, [ADR-0010](adr/0010-smartcore-model-format.md)), `xgboost-json`, `gguf`, `skops` | No | Allowed |
| `pickle`, `joblib`, `sklearn-pickle`, `torchscript` | **Yes** | Refused unless `--trust-unsafe-flavors` |

Inputs and outputs of blocks declare the accepted `kind` and optionally accepted `format`s / `flavor`s; `mallops validate` checks compatibility before running (using `Block::resolve_ports` when ports depend on `with:` config); an output is wired into an input only if its `kind` is equal and every `format`/`flavor` it may produce is accepted (an empty accepted list means any; an unconstrained output, i.e. an empty list, does not satisfy a constrained input). Error paths are listed in [§5](#5-pipeline-definition-mallopsyaml).

## 7. Roadmap

| Version | Scope |
|---|---|
| **v0.1** | `mallops-core` (Block trait, canonical artifacts, immutable `ArtifactStore` + local/memory + auxiliary metadata, explicit `BlockRegistry`, lineage events + JSON sink, DAG runtime, YAML), CLI (`init`, `validate`, `run`, `graph`, `blocks list`, `store verify`, `serve`), `mallops-std` (`Predictor` contract, ingest csv/parquet, preprocess tabular, train smartcore, generic external block, data validation, evaluate classification/regression/clustering, package, batch inference, HTTP serving) |
| v0.2 | remote store backends, SQLite/OpenLineage/MLflow lineage sinks, model registry & versioning, deploy local/docker, gRPC serving, experiment tracking, explainability |
| v0.3 | monitoring (Prometheus/OTel), drift detection, retrain triggers, DL training (burn/candle), signing, canary/shadow deploy, MQTT ingest/publish blocks and MQTT serving transport, remote execution of nodes, data storage blocks, hyperparameter search block (fan-out; v0.1 has in-block grid search in train smartcore), OCI packaging, WASM and gRPC plugin runtimes, plugin distribution ([ADR-0012](adr/0012-plugin-distribution.md)), streaming / out-of-core std blocks |
| v0.4 | `mallops-edge` (edge build profiles), on-device online learning, federated learning, fleet deploy, distributed monitoring |
| v1.0 | stable public API, plugin protocol v1 frozen |

## 8. Open questions

- Which lineage sink becomes the recommended default for querying (SQLite vs. OpenLineage backend) once registries need search.
