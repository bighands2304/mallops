# Writing a native Rust block

Native Rust blocks implement [`mallops_core::Block`](../ARCHITECTURE.md#3-core-abstractions) and
run in-process on `tokio` without serialization overhead. They stay format-agnostic
([ADR-0004](../adr/0004-agnostic-artifacts-and-flavors.md)), register explicitly in a local
`BlockRegistry` ([ADR-0007 D8](../adr/0007-core-contracts-revision.md#d8-explicit-blockregistry-in-v01-no-inventory)),
and compose with standard blocks in library mode via `PipelineBuilder` and `Runtime`.

Think of it as making your own marshmallow 🍡: once it fits the `Block` contract, it slides onto any pipeline skewer.

## Dependencies

Requires Rust 1.91+ (edition 2024) <!-- md:changed 0.2.0 -->. `PipelineBuilder` and `Runtime` work with
`default-features = false` on `mallops-core` (no YAML parser needed):

```toml
[dependencies]
mallops-core = { version = "{{ mallops.version }}", default-features = false }
mallops-std = "{{ mallops.version }}" # optional: standard blocks via register_std
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tempfile = "3" # only needed for the tempdir demo below
```

## The `Block` contract and `BlockSpec`

`Block` is a dyn-compatible trait (`Send + Sync`, stored as `Arc<dyn Block>`). Async methods return
`BoxFuture<'a, Result<..., Error>>` rather than using `async-trait`
([ADR-0007 D2](../adr/0007-core-contracts-revision.md#d2-explicit-mallops-core-dependency-allowlist-yaml-parser-and-schema-isolation)):

| Method | Default | Role |
|---|---|---|
| `spec(&self) -> &BlockSpec` | required | Static metadata: `id`, `version`, `stage`, `inputs`/`outputs`, optional `config_schema`. |
| `validate_config(&self, config: &Value) -> Result<(), Error>` | `Ok(())` | Validates `with:` during pipeline validation without executing the block. |
| `resolve_ports(&self, config: &Value) -> Result<ResolvedPorts, Error>` | `ResolvedPorts::from(self.spec())` | Derives config-dependent ports during validation. |
| `cache_policy(&self, ctx: &Context) -> BoxFuture<...>` | `Deterministic { extra_hash: None }` | Declares cacheability and any `extra_hash` of external state. |
| `run(&self, ctx: &Context, inputs: Inputs) -> BoxFuture<...>` | required | Runs the step and returns `Produced(OutputDrafts)` or `Skipped`. |

Key `BlockSpec` / `Port` rules:

- **`id`** (`<namespace>/<stage>[.<variant>]`): validated as a `BlockRef` on registration; `wasm:`, `grpc:`, and `plugin/` prefixes are reserved in v0.1 (`Error::Config`).
- **`version`**: part of the cache key — bump whenever output semantics or serialization change.
- **`stage`**: `Stage::Serve` is rejected inside `blocks:` ([ADR-0007 D5](../adr/0007-core-contracts-revision.md#d5-serve-outside-the-batch-dag)).
- **`inputs` / `outputs`**: `Port::new(name, kind)` accepts any format/flavor; narrow with `.with_format(...)`, `.with_flavor(...)`, or `.optional()`. An unconstrained output does not satisfy a constrained input.

## Implementing a block

This minimal block validates `with:` strictly (`validate_config`), adds an optional `stats` output
port (`resolve_ports`), hashes an external source file into `cache_policy`, and returns
`BlockOutcome::Produced(OutputDrafts)`:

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadConfig {
    path: PathBuf,
    #[serde(default)]
    emit_stats: bool,
}

impl ReadConfig {
    fn parse(v: &serde_json::Value) -> Result<Self, Error> {
        Self::deserialize(v).map_err(|e| Error::Config(e.to_string()))
    }
}

struct ReadLines(BlockSpec);

impl ReadLines {
    fn new() -> Self {
        Self(
            BlockSpec::new("acme/ingest.lines", "0.1.0", Stage::Ingest)
                .with_output(Port::new("lines", ArtifactKind::Dataset).with_format("text")),
        )
    }
}

impl Block for ReadLines {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> {
        ReadConfig::parse(config).map(|_| ())
    }

    fn resolve_ports(&self, config: &serde_json::Value) -> Result<ResolvedPorts, Error> {
        let cfg = ReadConfig::parse(config)?;
        let mut ports = ResolvedPorts::from(self.spec());
        if cfg.emit_stats {
            ports.outputs.push(Port::new("stats", ArtifactKind::Metrics).with_format("json"));
        }
        Ok(ports)
    }

    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async move {
            let path = ctx.config_as::<ReadConfig>()?.path;
            let bytes = tokio::task::spawn_blocking(move || std::fs::read(&path))
                .await
                .map_err(|e| Error::Runtime(e.to_string()))?
                .map_err(|e| Error::Runtime(e.to_string()))?;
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
            let cfg = ctx.config_as::<ReadConfig>()?;
            let out_path = ctx.workdir().join("lines.txt");
            let data = std::fs::read(&cfg.path).map_err(|e| Error::Runtime(e.to_string()))?;
            std::fs::write(&out_path, &data).map_err(|e| Error::Runtime(e.to_string()))?;

            let mut drafts = OutputDrafts::new().with(
                "lines",
                OutputDraft::new(
                    Manifest::new(ArtifactKind::Dataset, "text"),
                    DraftPayload::File(out_path),
                ),
            );
            if cfg.emit_stats {
                let stats = serde_json::to_vec(&json!({ "bytes": data.len() }))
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
    std::fs::write(&src, "hello\nworld\n").expect("write");

    let block = ReadLines::new();
    let cfg = json!({ "path": src, "emit_stats": true });
    block.validate_config(&cfg)?;
    assert_eq!(block.resolve_ports(&cfg)?.outputs.len(), 2);

    let ctx = Context::new(
        RunId::new(),
        dir.path().to_path_buf(),
        Arc::new(MemoryStore::new()),
        cfg,
        CancelSource::new().token(),
        Arc::new(MemorySecretProvider::default()),
    );
    assert!(matches!(
        block.cache_policy(&ctx).await?,
        CachePolicy::Deterministic { extra_hash: Some(_) }
    ));

    let BlockOutcome::Produced(drafts) = block.run(&ctx, Inputs::new()).await? else {
        panic!("expected Produced");
    };
    assert!(drafts.get("lines").is_some() && drafts.get("stats").is_some());
    Ok(())
}
```

- **Non-execution & cancellation:** `PipelineConfig::validate` / `PipelineBuilder::build` only call
  `validate_config` and `resolve_ports`, never `cache_policy` or `run`. Offload heavy CPU or I/O
  with `tokio::task::spawn_blocking`, check `ctx.cancel().is_cancelled()`, and return
  `Err(Error::Cancelled)` when signalled.
- **Reading inputs:** use `inputs.get("port")?` (required) or `inputs.try_get("port")` (optional),
  and materialize payloads into `ctx.workdir()` with `ctx.store().fetch(&artifact.id(), &dest).await?`.

## Runtime-owned commits and skipping

Blocks **never** call `ctx.store().put(...)`, emit lineage events, or set `Manifest.parents`
([ARCHITECTURE §3](../ARCHITECTURE.md#3-core-abstractions),
[ADR-0007 D4](../adr/0007-core-contracts-revision.md#d4-core-signatures-blockspec-block-context-error-non_exhaustive-transform-io_schema)).
Returning `BlockOutcome::Produced(OutputDrafts)` lets the runtime validate every draft against
`ResolvedPorts`, enforce `ctx.workdir()` confinement for `DraftPayload::File`/`Dir` (in-memory
alternatives are `DraftPayload::Bytes` and `DraftPayload::Files`), inject sorted input `parents`,
commit atomically, and emit `LineageEvent::ArtifactProduced`. Keep manifests and payloads
deterministic (no timestamps or `ctx.run_id()`).

Returning `BlockOutcome::Skipped { reason, outputs }` (as in
[`std/package`](../reference/package.md#execution-and-directory-layout)) skips downstream nodes with
required inputs from this node, while nodes with optional inputs still run; skipped runs are never
cached.

## Caching (`cache_policy`)

The BLAKE3 cache key combines `spec.id`, `spec.version`, canonical `with:` JSON (with
`${secret:NAME}` kept literal), node `seed`, sorted `(input_port, ArtifactId)` pairs, and
`extra_hash`. Node IDs are excluded, so renaming a node preserves cache hits.

- `CachePolicy::Deterministic { extra_hash: None }` (default): pure function of inputs, `with:`, `seed`, and `version`.
- `CachePolicy::Deterministic { extra_hash: Some(digest) }`: hash external files or scripts so edits invalidate the cache.
- `CachePolicy::Uncacheable`: non-deterministic or side-effecting blocks.
- **Never** mix secret values into `extra_hash` ([SPEC NFR-4](../SPEC.md#4-non-functional-requirements)).

## Secrets (`ctx.secret()`)

Resolve secrets on demand via `ctx.secret(name)` (the CLI reads `MALLOPS_SECRET_<NAME>` via
`EnvSecretProvider`; tests use `MemorySecretProvider`). `Secret` formats as `"***"` for both
`Debug` and `Display`, does not implement `serde::Serialize`, and requires `.expose()` to read
`&str`. Never write exposed secrets into manifests, outputs, `extra_hash`, logs, or errors.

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
        serde_json::json!({ "secret_name": "API_TOKEN" }),
        CancelSource::new().token(),
        Arc::new(secrets),
    );

    let secret = ctx.secret("API_TOKEN")?;
    assert_eq!(format!("{secret}"), "***");
    assert_eq!(format!("{secret:?}"), "***");
    assert_eq!(secret.expose(), "top-secret-value");
    assert!(!format!("{ctx:?}").contains("top-secret-value"));
    assert!(matches!(ctx.secret("MISSING"), Err(Error::Secret(_))));
    Ok(())
}
```

## Registration (`BlockRegistry`) and library mode (`PipelineBuilder`)

`BlockRegistry` is explicit and instance-local (no global registry or `inventory`). Register your
blocks alongside standard blocks (`mallops_std::register_std`), build a `ValidatedPipeline` with
`PipelineBuilder`, and execute it with `Runtime`:

```rust
use std::sync::Arc;

use mallops_core::{
    ArtifactKind, ArtifactStore, Block, BlockOutcome, BlockRegistry, BlockSpec, BoxFuture, Context,
    DraftPayload, Error, Inputs, Manifest, MemorySecretProvider, MemoryStore, OutputDraft,
    OutputDrafts, PipelineBuilder, Port, Runtime, RuntimeConfig, Stage, Status,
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

#[tokio::main]
async fn main() -> Result<(), Error> {
    let mut registry = BlockRegistry::new();
    mallops_std::register_std(&mut registry)?;
    registry.register(Arc::new(Emit(
        BlockSpec::new("acme/emit", "0.1.0", Stage::Ingest)
            .with_output(Port::new("raw", ArtifactKind::Blob).with_format("text")),
    )))?;

    let mut builder = PipelineBuilder::new("emit-demo");
    builder
        .block("src", "acme/emit".parse()?)
        .with(json!({ "text": "mallops" }));
    let pipeline = builder.build(&registry)?;

    let store = Arc::new(MemoryStore::new());
    let mut rt_cfg = RuntimeConfig::new(Arc::clone(&store) as Arc<dyn ArtifactStore>);
    rt_cfg.secret_provider = Arc::new(MemorySecretProvider::default());
    let runtime = Runtime::new(rt_cfg);

    let first = runtime.run(&pipeline).await?;
    assert!(first.is_success());
    assert_eq!(first.nodes["src"].status, Status::Succeeded);
    assert!(!first.nodes["src"].cached);

    let second = runtime.run(&pipeline).await?;
    assert!(second.nodes["src"].cached);
    assert_eq!(second.nodes["src"].outputs["raw"], first.nodes["src"].outputs["raw"]);
    Ok(())
}
```
