# Architecture Decision Records

Format: [MADR](https://adr.github.io/madr/) light. One decision per file, numbered, never edited after acceptance — supersede with a new ADR instead.

| # | Title | Status |
|---|---|---|
| [0001](0001-modular-workspace.md) | Modular Cargo workspace | Accepted |
| [0002](0002-arrow-default-interchange.md) | Arrow/Parquet as default (not mandatory) data interchange | Accepted |
| [0003](0003-plugins-wasm-and-grpc.md) | Plugins via WASM components and external processes | Accepted |
| [0004](0004-agnostic-artifacts-and-flavors.md) | Format-agnostic artifacts with flavors | Accepted |
| [0005](0005-gitflow-and-release.md) | GitFlow branching and automated releases | Accepted |
| [0006](0006-store-and-lineage-contracts.md) | Artifact store and lineage: contracts in the core, implementations pluggable | Accepted |
| [0007](0007-core-contracts-revision.md) | Core contracts revision before v0.1 implementation | Accepted |
| [0008](0008-edge-build-profiles-and-on-device-training.md) | Edge build profiles and on-device online learning | Accepted |
| [0009](0009-mqtt-blocks-and-serve-transport.md) | MQTT blocks and MQTT serving transport | Accepted |
| [0010](0010-smartcore-model-format.md) | Smartcore model format | Accepted |
| [0011](0011-model-registry.md) | Model registry on the artifact store | Accepted |
| [0012](0012-plugin-distribution.md) | Plugin distribution via OCI registries | Accepted |
| [0013](0013-store-delete-list-and-cas.md) | Artifact delete, list and create-only metadata writes | Accepted |
| [0014](0014-http-control-api.md) | HTTP control API | Accepted |
| [0015](0015-retrain-triggers.md) | Retrain triggers | Accepted, D1 and D6 superseded by 0025 |
| [0016](0016-drift-trigger-by-push.md) | Drift trigger by push | Superseded by 0025 |
| [0017](0017-mqtt-blocks-refinements.md) | MQTT blocks refinements | Accepted |
| [0018](0018-mqtt-serving-transport.md) | MQTT serving transport | Accepted |
| [0019](0019-shared-serve-command-in-mallops-edge.md) | Shared `serve` command in `mallops-edge` | Accepted |
| [0020](0020-package-signing.md) | Package signing | Accepted |
| [0021](0021-deployment-metrics-in-the-api.md) | Deployment metrics in the control API | Accepted |
| [0022](0022-project-files-in-the-api.md) | Project files in the control API | Accepted |
| [0023](0023-large-project-files.md) | Project files of any type and size | Accepted |
| [0024](0024-build-and-inference-pipelines.md) | Build and inference pipelines | Accepted |
| [0025](0025-triggers-and-actions-as-blocks.md) | Triggers, actions and release steps as blocks | Accepted |
