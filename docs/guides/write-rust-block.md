# Writing a native Rust block

Native Rust blocks implement [`mallops_core::Block`](../ARCHITECTURE.md#3-core-abstractions) and
run in-process on `tokio` without serialization overhead. They stay model- and format-agnostic
([ADR-0004](../adr/0004-agnostic-artifacts-and-flavors.md)), register explicitly in a local
`BlockRegistry` ([ADR-0007 D8](../adr/0007-core-contracts-revision.md#d8-explicit-blockregistry-in-v01-no-inventory)),
and compose with standard blocks in library mode via `PipelineBuilder` and `Runtime`.

## Dependencies

Requires Rust 1.88+ (edition 2024). `PipelineBuilder` and `Runtime` work even with
`default-features = false` on `mallops-core` (no YAML parser needed):

```toml
[dependencies]
mallops-core = { version = "0.1", default-features = false }
mallops-std = "0.1" # optional: standard blocks via register_std
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## The `Block` contract and `BlockSpec`

`Block` is a dyn-compatible trait (`Send + Sync`, stored as `Arc<dyn Block>`). Async methods return
`BoxFuture<'a, Result<..., Error>>` (`Pin<Box<dyn Future<Output = T> + Send + 'a>>`) rather than
using `async-trait` ([ADR-0007 D2](../adr/0007-core-contracts-revision.md#d2-explicit-mallops-core-dependency-allowlist-yaml-parser-and-schema-isolation)):

| Method | Default | Role |
|---|---|---|
| `spec(&self) -> &BlockSpec` | required | Static block metadata: `id`, `version`, `stage`, declared `inputs`/`outputs`, optional `config_schema`. |
| `validate_config(&self, config: &serde_json::Value) -> Result<(), Error>` | `Ok(())` | Validates `with:` during pipeline validation without running the block. |
| `resolve_ports(&self, config: &serde_json::Value) -> Result<ResolvedPorts, Error>` | `ResolvedPorts::from(self.spec())` | Derives config-dependent input/output ports during pipeline validation. |
| `cache_policy(&self, ctx: &Context) -> BoxFuture<'a, Result<CachePolicy, Error>>` | `Deterministic { extra_hash: None }` | Declares cacheability and any `extra_hash` of external state. |
| `run(&self, ctx: &Context, inputs: Inputs) -> BoxFuture<'a, Result<BlockOutcome, Error>>` | required | Executes the step and returns output drafts (`Produced` or `Skipped`). |

### `BlockSpec` and `Port` rules

- **`id`** (`Cow<'static, str>`): validated on registration as a `BlockRef` matching
  `<namespace>/<stage>[.<variant>]`, where each segment starts with `[a-z0-9]` and continues with
  `[a-z0-9_-]` (for example `acme/ingest.lines` or `std/package`). The `wasm:`, `grpc:`, and
  `plugin/` prefixes are reserved and rejected in v0.1 (`Error::Config`).
- **`version`** (`Cow<'static, str>`): included in the node cache key. Bump it whenever output
  semantics or serialization change.
- **`stage`** (`Stage`): one of `Ingest`, `DataStorage`, `Preprocess`, `Train`,
  `ModelEngineering`, `Evaluate`, `Package`, `Version`, `Deploy`, `Serve`, `Monitor`, `Retrain`, or
  `Custom`. `Stage::Serve` is rejected inside `blocks:` because serving is configured via the
  top-level `serve:` section ([ADR-0007 D5](../adr/0007-core-contracts-revision.md#d5-serve-outside-the-batch-dag)).
- **`inputs` / `outputs`** (`Vec<Port>`): `Port::new(name, kind)` creates a required port accepting
  any `format` and `flavor`. Narrow it with `.with_format(...)`, `.with_flavor(...)`, or mark it
  optional with `.optional()`.
  - On an input port, empty `formats`/`flavors` mean "any"; multiple values mean "any of these".
  - An output port with unconstrained `formats`/`flavors` does **not** satisfy a constrained input
    port; when an output lists multiple formats or flavors, every one must be accepted by the
    downstream input.
- **`config_schema`** (`Option<serde_json::Value>`): optional JSON Schema attached with
  `BlockSpec::with_config_schema`.

## Implementing a block

The example below implements a block that reads a text file (`DraftPayload::File` written inside
`ctx.workdir()`), optionally emits a summary port based on `with:` configuration via
`resolve_ports`, validates `with:` strictly via `validate_config`, and hashes an external local
file into `cache_policy` (the same pattern used by `std/ingest.csv` and `std/preprocess.tabular`):

```rust
use std::path::PathBuf;
use std::sync::Arc;

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, CancelSource, Context,
    Digest, DraftPayload, Error, Inputs, Manifest, MemorySecretProvider, MemoryStore, OutputDraft,
    OutputDrafts, Port, ResolvedPorts, RunId, Stage,
};
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterConfig {
    path: PathBuf,
    min_len: usize,
    #[serde(default)]
    emit_stats: bool,
}

impl FilterConfig {
    fn parse(value: &serde_json::Value) -> Result<Self, Error> {
        Self::deserialize(value)
            .map_err(|e| Error::Config(e.to_string()))?
            .check()
    }

    fn check(self) -> Result<Self, Error> {
        if self.min_len == 0 {
            return Err(Error::validation("min_len", "must be >= 1"));
        }
        Ok(self)
    }
}

struct FilterLines(BlockSpec);

impl FilterLines {
    fn new() -> Self {
        let spec = BlockSpec::new("acme/ingest.lines", "0.1.0", Stage::Ingest)
            .with_output(Port::new("lines", ArtifactKind::Dataset).with_format("text"));
        Self(spec)
    }
}

impl Block for FilterLines {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> {
        FilterConfig::parse(config).map(|_| ())
    }

    fn resolve_ports(&self, config: &serde_json::Value) -> Result<ResolvedPorts, Error> {
        let cfg = FilterConfig::parse(config)?;
        let mut ports = ResolvedPorts::from(self.spec());
        if cfg.emit_stats {
            ports
                .outputs
                .push(Port::new("stats", ArtifactKind::Metrics).with_format("json"));
        }
        Ok(ports)
    }

    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async move {
            let cfg = ctx.config_as::<FilterConfig>()?.check()?;
            let path = cfg.path;
            let bytes = tokio::task::spawn_blocking(move || std::fs::read(&path))
                .await
                .map_err(|e| Error::Runtime(format!("blocking task failed: {e}")))?
                .map_err(|e| Error::Runtime(format!("cannot read source file: {e}")))?;
            Ok(CachePolicy::Deterministic {
                extra_hash: Some(Digest::hash(&bytes)),
            })
        })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let cfg = ctx.config_as::<FilterConfig>()?.check()?;
            let src = cfg.path;
            let min_len = cfg.min_len;
            let out_path = ctx.workdir().join("filtered.txt");
            let out_for_task = out_path.clone();

            let kept = tokio::task::spawn_blocking(move || -> Result<usize, Error> {
                let raw = std::fs::read_to_string(&src)
                    .map_err(|e| Error::Runtime(format!("cannot read {}: {e}", src.display())))?;
                let kept: Vec<&str> = raw.lines().filter(|l| l.len() >= min_len).collect();
                std::fs::write(&out_for_task, kept.join("\n"))
                    .map_err(|e| Error::Runtime(format!("cannot write output: {e}")))?;
                Ok(kept.len())
            })
            .await
            .map_err(|e| Error::Runtime(format!("blocking task failed: {e}")))??;

            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }

            let mut drafts = OutputDrafts::new().with(
                "lines",
                OutputDraft::new(
                    Manifest::new(ArtifactKind::Dataset, "text"),
                    DraftPayload::File(out_path),
                ),
            );
            if cfg.emit_stats {
                let stats = serde_json::to_vec(&json!({ "kept": kept }))
                    .map_err(|e| Error::Runtime(e.to_string()))?;
                drafts = drafts.with(
                    "stats",
                    OutputDraft::new(
                        Manifest::new(ArtifactKind::Metrics, "json"),
                        DraftPayload::Bytes(stats),
                    ),
                );
            }
            Ok(BlockOutcome::Produced(drafts))
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let dir = tempfile::tempdir().expect("tempdir");
    let src = dir.path().join("input.txt");
    std::fs::write(&src, "a\nhello\nworld\n").expect("write input");

    let block = FilterLines::new();
    let cfg = json!({ "path": src, "min_len": 3, "emit_stats": true });

    // Validation and port resolution never execute `run`.
    block.validate_config(&cfg)?;
    assert!(block.validate_config(&json!({ "path": "x", "min_len": 0 })).is_err());
    let ports = block.resolve_ports(&cfg)?;
    assert_eq!(ports.outputs.len(), 2);

    let workdir = tempfile::tempdir().expect("workdir");
    let ctx = Context::new(
        RunId::new(),
        workdir.path().to_path_buf(),
        Arc::new(MemoryStore::new()),
        cfg,
        CancelSource::new().token(),
        Arc::new(MemorySecretProvider::default()),
    );

    // Cache policy hashes the source file content.
    assert!(matches!(
        block.cache_policy(&ctx).await?,
        CachePolicy::Deterministic { extra_hash: Some(_) }
    ));

    let BlockOutcome::Produced(drafts) = block.run(&ctx, Inputs::new()).await? else {
        panic!("expected Produced");
    };
    assert!(drafts.get("lines").is_some());
    assert!(drafts.get("stats").is_some());
    Ok(())
}
```

### Validation and cancellation notes

- **Non-execution guarantee:** `PipelineConfig::validate` and `PipelineBuilder::build` call
  `validate_config` and `resolve_ports` (in that order) and never call `cache_policy` or `run`.
- **Error paths:** `Error::Validation` entries returned by `validate_config` or `resolve_ports`
  are prefixed under `blocks.<node_id>.with` (for example `Error::validation("min_len", ...)`
  becomes `blocks.<node_id>.with.min_len`). Any other `Error` variant (such as `Error::Config`) is
  recorded at `blocks.<node_id>.with`.
- **Blocking work & cancellation:** offload CPU or blocking file I/O with
  `tokio::task::spawn_blocking`. Check `ctx.cancel().is_cancelled()` (or select on
  `ctx.cancel().cancelled()`) and return `Err(Error::Cancelled)` when signalled.
- **Reading inputs:** use `inputs.get("port")?` for required ports (returns `Error::Validation` if
  absent) and `inputs.try_get("port")` for `.optional()` ports. Materialize an input payload into a
  fresh subdirectory of `ctx.workdir()` with `ctx.store().fetch(&artifact.id(), &dest).await?`
  (`fetch` always copies into `dest` and never exposes a writable path inside the store).

## Runtime-owned commits (`BlockOutcome::Produced(OutputDrafts)`)

Blocks **never** call `ctx.store().put(...)` for their outputs, **never** emit lineage events, and
**never** populate `Manifest.parents` ([ADR-0007 D4](../adr/0007-core-contracts-revision.md#d4-core-signatures-blockspec-block-context-error-non_exhaustive-transform-io_schema)).
Instead, `run` returns `BlockOutcome::Produced(OutputDrafts)` (or `BlockOutcome::Skipped`), and the
runtime performs the commit in one validated step:

1. **Port validation:** every draft must name a declared output port in `ResolvedPorts` and satisfy
   `Port::accepts_manifest`. For `BlockOutcome::Produced`, every required output port must have a
   draft. If any check fails, the runtime returns `Error::Validation` (paths `out.<port>`) and
   performs zero `store.put` calls.
2. **Workdir confinement:** `DraftPayload::File` and `DraftPayload::Dir` paths (relative paths are
   resolved against `ctx.workdir()`) are canonicalized and must remain inside `ctx.workdir()` as a
   regular file or directory; escaping paths or symlinks fail with `Error::Validation`. Nested
   symlinks or special files inside a `Dir` are rejected by the store with
   `StoreError::InvalidPayload`.
3. **Lineage & `parents`:** the runtime overwrites `manifest.parents` with the node's actual input
   `ArtifactId`s (sorted and deduplicated), commits each draft with `store.put`, and emits
   `LineageEvent::ArtifactProduced`.

`DraftPayload` supports four variants:

- `DraftPayload::Bytes(Vec<u8>)` — single in-memory buffer stored under `"data"`
  (`PayloadSource::DEFAULT_BYTES_PATH`).
- `DraftPayload::Files(BTreeMap<RelPath, Vec<u8>>)` — multiple in-memory files keyed by validated
  relative paths.
- `DraftPayload::File(PathBuf)` — regular file inside `ctx.workdir()`, stored under its file name.
- `DraftPayload::Dir(PathBuf)` — directory inside `ctx.workdir()`, walked recursively.

Keep manifests and payloads deterministic: do not put timestamps, random IDs, or `ctx.run_id()` in
`Manifest.metadata` so identical deterministic runs hash to the same `ArtifactId`.

### Skipping downstream work (`BlockOutcome::Skipped`)

A block can return `BlockOutcome::Skipped { reason, outputs }` (for example, when a quality gate
fails as in [`std/package`](../reference/package.md#execution-and-directory-layout)):

- Provided `outputs` (if any) are still validated and committed, but missing required outputs are
  allowed.
- Any downstream node with a **required** input wired to the skipped node is automatically marked
  `Status::Skipped` without running.
- A downstream node with an **optional** input wired to the skipped node still runs (with
  `inputs.try_get("port") == None` if no output was committed).
- Skipped runs are never cached.

## Caching (`cache_policy`)

The runtime computes a BLAKE3 cache key from:

1. `spec.id` and `spec.version`
2. Canonical JSON hash of `with:` (`${secret:NAME}` stays literal — secret values never enter it)
3. Node `seed` (`Option<u64>`)
4. Sorted `(input_port, ArtifactId)` pairs
5. `extra_hash` from `CachePolicy::Deterministic { extra_hash }`

Node IDs are **not** part of the cache key, so renaming a node preserves cache hits.

- Return `CachePolicy::Deterministic { extra_hash: None }` (the default) when outputs depend only
  on inputs, `with:`, `seed`, and `spec.version`.
- Return `CachePolicy::Deterministic { extra_hash: Some(digest) }` when the block reads external
  local files or scripts (hash their content so edits invalidate the cache).
- Return `CachePolicy::Uncacheable` for non-deterministic or side-effecting blocks (never read from
  or written to cache).
- `cache_policy` is not called when a node sets `cache: false` or `RuntimeConfig::no_cache` is
  `true`.
- **Never** mix secret values into `extra_hash` ([SPEC NFR-4](../SPEC.md#4-non-functional-requirements)).

## Secrets (`ctx.secret()`)

Resolve secrets on demand via `ctx.secret(name)`, which delegates to the run's `SecretProvider`:

- Default provider (`EnvSecretProvider`): `ctx.secret("API_TOKEN")` reads the
  `MALLOPS_SECRET_API_TOKEN` environment variable.
- Test provider (`MemorySecretProvider`): in-memory map with redacted `Debug`.
- Missing or empty names return `Error::Secret` (never containing the secret value).
- `Secret` always formats as `"***"` for both `Debug` and `Display`, intentionally does **not**
  implement `serde::Serialize`, and requires an explicit `.expose()` call to read `&str`.
- In `mallops.yaml`, `${env:NAME}` is interpolated into `with:`, whereas `${secret:NAME}` is kept
  literal so secret values never enter `ctx.config()`, `config_hash`, cache keys, or lineage. Never
  write `secret.expose()` into manifests, outputs, `extra_hash`, logs, or error messages.

```rust
use std::sync::Arc;

use mallops_core::{
    CancelSource, Context, Error, MemorySecretProvider, MemoryStore, RunId,
};

fn main() -> Result<(), Error> {
    let secrets = MemorySecretProvider::default().with_secret("API_TOKEN", "top-secret-value");
    let ctx = Context::new(
        RunId::new(),
        std::env::temp_dir(),
        Arc::new(MemoryStore::new()),
        serde_json::json!({ "endpoint": "https://api.example.test", "secret_name": "API_TOKEN" }),
        CancelSource::new().token(),
        Arc::new(secrets),
    );

    let secret = ctx.secret("API_TOKEN")?;
    assert_eq!(format!("{secret}"), "***");
    assert_eq!(format!("{secret:?}"), "***");
    assert_eq!(secret.expose(), "top-secret-value");

    // Context Debug output never leaks secret values.
    assert!(!format!("{ctx:?}").contains("top-secret-value"));

    // Missing secrets fail with Error::Secret.
    assert!(matches!(ctx.secret("MISSING"), Err(Error::Secret(_))));
    Ok(())
}
```

## Registration (`BlockRegistry::register`) and library mode (`PipelineBuilder`)

`BlockRegistry` is an explicit, instance-local map keyed by `BlockRef` — there is no global state
and no `inventory` linker auto-registration ([ADR-0007 D8](../adr/0007-core-contracts-revision.md#d8-explicit-blockregistry-in-v01-no-inventory)).
Combine your blocks with feature-enabled standard blocks via `mallops_std::register_std`:

- `registry.register(Arc::new(block))` validates `block.spec().id` as a `BlockRef` (`Error::Config`
  if malformed or reserved) and rejects duplicate IDs (`Error::Validation`, keeping the existing
  registration).
- Build and validate a DAG programmatically with `PipelineBuilder::new(name)`, `builder.block(...)`
  (`.input(...)`, `.with(...)`, `.cache(...)`, `.seed(...)`), optional `builder.serve(...)`, and
  `builder.build(&registry)?`.
- Execute the `ValidatedPipeline` with `Runtime::new(RuntimeConfig::new(store)).run(&pipeline).await?`.

```rust
use std::sync::Arc;

use mallops_core::{
    ArtifactKind, ArtifactStore, Block, BlockOutcome, BlockRegistry, BlockSpec, BoxFuture, Context,
    DraftPayload, Error, Inputs, Manifest, MemorySecretProvider, MemoryStore, OutputDraft,
    OutputDrafts, PayloadSource, PipelineBuilder, Port, Runtime, RuntimeConfig, Stage, Status,
};
use serde_json::json;

struct Emit(BlockSpec);

impl Block for Emit {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let text = ctx.config()["text"].as_str().unwrap_or("hello");
            let draft = OutputDraft::new(
                Manifest::new(ArtifactKind::Blob, "text"),
                DraftPayload::Bytes(text.as_bytes().to_vec()),
            );
            Ok(BlockOutcome::Produced(OutputDrafts::new().with("raw", draft)))
        })
    }
}

struct Uppercase(BlockSpec);

impl Block for Uppercase {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let raw = inputs.get("in")?;
            let dir = ctx.workdir().join("in");
            ctx.store().fetch(&raw.id(), &dir).await?;
            let bytes = std::fs::read(dir.join(PayloadSource::DEFAULT_BYTES_PATH))
                .map_err(|e| Error::Runtime(e.to_string()))?;
            let upper = String::from_utf8_lossy(&bytes).to_uppercase();
            let draft = OutputDraft::new(
                Manifest::new(ArtifactKind::Blob, "text"),
                DraftPayload::Bytes(upper.into_bytes()),
            );
            Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", draft)))
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let mut registry = BlockRegistry::new();
    mallops_std::register_std(&mut registry)?;
    registry.register(Arc::new(Emit(
        BlockSpec::new("acme/emit", "0.1.0", Stage::Ingest)
            .with_output(Port::new("raw", ArtifactKind::Blob).with_format("text")),
    )))?;
    registry.register(Arc::new(Uppercase(
        BlockSpec::new("acme/uppercase", "0.1.0", Stage::Preprocess)
            .with_input(Port::new("in", ArtifactKind::Blob).with_format("text"))
            .with_output(Port::new("out", ArtifactKind::Blob).with_format("text")),
    )))?;

    let mut builder = PipelineBuilder::new("text-demo");
    builder
        .block("src", "acme/emit".parse()?)
        .with(json!({ "text": "mallops" }));
    builder
        .block("upper", "acme/uppercase".parse()?)
        .input("in", "src.raw");

    let pipeline = builder.build(&registry)?;

    let store = Arc::new(MemoryStore::new());
    let mut rt_cfg = RuntimeConfig::new(Arc::clone(&store) as Arc<dyn ArtifactStore>);
    rt_cfg.secret_provider = Arc::new(MemorySecretProvider::default());
    let runtime = Runtime::new(rt_cfg);

    // First run executes both blocks and commits outputs with runtime-injected parents.
    let first = runtime.run(&pipeline).await?;
    assert!(first.is_success());
    assert_eq!(first.nodes["upper"].status, Status::Succeeded);
    assert!(!first.nodes["upper"].cached);

    let src_id = first.nodes["src"].outputs["raw"];
    let out_id = first.nodes["upper"].outputs["out"];
    let out_artifact = store.get(&out_id).await?.expect("committed artifact");
    assert_eq!(out_artifact.manifest().parents, vec![src_id]);

    // Second run with identical inputs and config hits the cache.
    let second = runtime.run(&pipeline).await?;
    assert!(second.nodes["src"].cached);
    assert!(second.nodes["upper"].cached);
    assert_eq!(second.nodes["upper"].outputs["out"], out_id);
    Ok(())
}
```

## Common errors

| Situation | Error |
|---|---|
| Invalid `BlockSpec.id` or reserved prefix (`wasm:`, `grpc:`, `plugin/`) on `BlockRegistry::register` | `Error::Config` |
| Duplicate block ID on `BlockRegistry::register` | `Error::Validation` (existing block is kept) |
| Block with `Stage::Serve` used in a DAG node | `Error::Validation` at `blocks.<id>.use` |
| `validate_config` or `resolve_ports` failure during pipeline validation | `Error::Validation` under `blocks.<id>.with` |
| Unknown output port, manifest/port mismatch, missing required output on `Produced`, or `File`/`Dir` path escaping `ctx.workdir()` | `Error::Validation` at `out.<port>` (no `store.put` performed) |
| Nested symlink or special file inside a `DraftPayload::Dir` | `Error::Store(StoreError::InvalidPayload(_))` |
| Missing or empty secret name in `ctx.secret()` | `Error::Secret` |
| Cooperative cancellation via `ctx.cancel()` | `Error::Cancelled` (node marked `Status::Cancelled`) |
