# Writing a native Rust block

A native block is a Rust type that implements [`mallops_core::Block`](https://docs.rs/mallops-core).
It runs in-process, can be mixed with the standard blocks, and can be used from Rust code (library mode)
or registered in your own `mallops` build.

## Dependencies

Rust 1.91+ <!-- md:changed 0.2.0 -->. Library mode does not need the YAML parser, so `default-features = false` is enough:

```toml
[dependencies]
mallops-core = { version = "{{ mallops.version }}", default-features = false }
mallops-std = "{{ mallops.version }}" # optional: standard blocks via register_std
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tempfile = "3" # only needed for the tempdir demo below
```

## The `Block` trait

| Method | Required | What it does |
|---|:---:|---|
| `spec()` | yes | id, version, stage, input and output ports |
| `run(ctx, inputs)` | yes | does the work and returns output drafts, or `Skipped` |
| `validate_config(with)` | | rejects a bad `with:` during `mallops validate` |
| `resolve_ports(with)` | | adds ports that depend on `with:` |
| `cache_policy(ctx)` | | cacheable (default), cacheable plus a hash of external files, or never cached |

Rules for `BlockSpec`:

- **`id`** is `<namespace>/<stage>[.<variant>]`, e.g. `acme/ingest.lines`.
- **`version`** is part of the cache key: **bump it whenever the output can change** for the same inputs and `with:`.
- **Ports**: `Port::new(name, kind)` accepts any format; narrow it with `.with_format(..)`, `.with_flavor(..)`, or make it `.optional()`.

## Implementing a block

A block that copies a text file. It rejects unknown `with:` keys, adds a `stats` output when
`emit_stats: true`, and re-runs when the source file changes:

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

- **Validation never runs your code**: only `validate_config` and `resolve_ports` are called.
- **Heavy work** goes in `tokio::task::spawn_blocking`; check `ctx.cancel()` and return `Error::Cancelled` when set.
- **Inputs**: `inputs.get("port")?` (required) or `inputs.try_get("port")` (optional); copy the payload into
  `ctx.workdir()` with `ctx.store().fetch(&artifact.id(), &dest).await?`.

## Outputs, skipping and caching

- **Return drafts, do not store them.** A block never calls `ctx.store().put(..)` and never writes lineage: it returns
  `BlockOutcome::Produced(drafts)` and mallops checks, stores and records them. Files must be inside `ctx.workdir()`.
- **Keep outputs deterministic**: no timestamps or run ids in payloads or manifests, or the cache never hits.
- **Skip** with `BlockOutcome::Skipped { reason, outputs }`: nodes that need your outputs are skipped too; skipped runs are not cached.
- **Cache key** = block id + `version` + `with:` + node `seed` + input artifacts + optional `extra_hash`.
  Use `extra_hash` for files outside the store, `CachePolicy::Uncacheable` for side effects. Never hash a secret.
- **`cache_policy` may be called without `run`** <!-- md:since 0.3.0 -->: `triggers.new_data` polls source blocks every
  60 s by calling `cache_policy` with a temporary `ctx.workdir()` that is deleted right after. Keep `cache_policy` free
  of side effects outside `ctx.workdir()` and cheap enough to run periodically.

## Secrets (`ctx.secret()`)

`ctx.secret(name)` returns a `Secret` (the CLI reads it from `MALLOPS_SECRET_<NAME>`). It prints as `***`, cannot be
serialized, and gives its value only through `.expose()`. Never put that value in outputs, manifests, logs or errors.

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

Register your blocks next to the standard ones, build a pipeline in code and run it:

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
