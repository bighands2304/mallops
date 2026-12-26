<p align="center">
  <img src="assets/mallops-logo-light.svg#only-light" alt="mallops logo" width="140">
  <img src="assets/mallops-logo-dark.svg#only-dark" alt="mallops logo" width="140">
</p>

# mallops

**Modular MLOps in Rust: from data ingestion to serving, one block at a time.**

Every lifecycle step is a **block**: ingest, validate, preprocess, train, evaluate, package, deploy.
Wire blocks together in a `mallops.yaml` and run them with the `mallops` CLI, or use them as a Rust library.

!!! tip "Why mallops?"
    MLOps + marshmallow 🍡. Every block is a marshmallow; skewer them together and you have a pipeline.

!!! warning "Pre-1.0"
    mallops is usable but young: the YAML format and the Rust API can still change between minor releases.

## What you get

- **Composable blocks.** Add, remove or replace any step. Write your own in Rust, or in any language as an external process.
- **Any model format.** Native Rust models (smartcore), ONNX, scikit-learn, or your own `flavor`.
- **Reproducible runs.** Every output is a content-addressed artifact; unchanged steps come from the cache; every run records its lineage.
- **From run to endpoint.** `mallops serve` exposes the packaged model over HTTP, gRPC, or MQTT; deploy blocks start it as a local process or a Docker container.

```mermaid
flowchart LR
    I[Ingest] --> V[Validate] --> P[Preprocess] --> T[Train] --> E[Evaluate]
    E -->|gate| K[Package] --> D[Deploy] --> SV[Serve]
```

## Where to start

1. [Install](guides/installation.md) the `mallops` CLI.
2. Follow [Getting started](guides/getting-started.md): validate, run and serve an example pipeline.
3. Learn the [pipeline YAML](guides/pipeline-yaml.md) format, then browse the blocks in the Reference.

Building on mallops? See [Write a Rust block](guides/write-rust-block.md), [Write an external block](guides/write-external-block.md)
and the [API reference](https://docs.rs/mallops-core).
Design documents: [specification](SPEC.md), [architecture](ARCHITECTURE.md), [decisions](adr/README.md).
