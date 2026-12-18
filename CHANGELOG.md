# Changelog

All notable changes to this project are documented here.
## [0.2.0] - 2026-12-18

### Features
- **std:** Timestamp column type in ingest, preprocess and validate (#79) (#89)
- **std:** Add time-series steps to preprocess.tabular (#62) (#92)
- **std:** Add predict.forecast recursive forecast block (#63) (#94)
- **std:** Add calendar step to preprocess.tabular (#80) (#95)
- **std:** Add std/join block (#81) (#97)
- **std:** ONNX predictor via tract (#78) (#99)
- **std:** Remote artifact stores via object_store (#108) (#131)
- **std:** Ingest from HTTP(S) and object stores (#114) (#133)
- **std:** SQLite lineage sink (#109) (#134)
- **std:** Add OpenLineage lineage sink (#110) (#135)
- **std:** Add MlflowSink lineage sink (#111) (#136)
- **core:** Add model registry with mallops models commands (#115) (#137)
- **std:** Add std/explain.permutation block (#125) (#139)
- **serve:** Add GET /ready and dynamic batching (#118) (#140)
- **python:** Add the mallops Python SDK for std/external (#121) (#143)
- **cli:** Add mallops runs list/compare (#124) (#144)
- **cli:** Record ${env:…} values in runs config.json (#145) (#146)
- **cli:** Serve registry models, register packages after a run and gate against production (#128) (#147)
- **core:** Add list, delete and create-only metadata writes to ArtifactStore (#120) (#148)
- **std:** Deploy blocks for local process and Docker (#117) (#149)
- **cli:** Add mallops gc (#130) (#150)
- **serve:** gRPC transport with standard health service (#129) (#151)

### Bug fixes
- **std:** Map invalid MLflow key characters to underscores (#152) (#154)
- **std:** Count full-queue drops in HTTP lineage sinks (#157) (#170)
- **core:** [**breaking**] Fsync create-only store metadata, single canonical JSON encoder (#160) (#171)
- **cli:** Cancel mallops run on SIGTERM and SIGHUP, remove node workdirs early (#156) (#172)
- **std:** ONNX probability detection, strict io_schema input, inference off the runtime (#158) (#173)
- **std:** Read parquet in one batch, reject secret refs in ingest config (#163) (#174)
- **std:** Bound one_hot size, reject non-finite window/diff results (#166) (#175)
- **serve:** Run predictions off the tokio workers and keep the concurrency permit past a timeout (#159) (#176)
- **std:** Bound the hyperparameter grid, check cancellation per CV fit, dedupe training paths (#164) (#177)
- **std:** Atomic deploy record, streaming watch_files hash, optional deploy state dir (#168) (#178)
- **core:** [**breaking**] Validate node ids and render Mermaid with synthetic ids (#162) (#179)
- **python:** Accept absolute Output.path, dedupe CLI test helpers (#169) (#181)
- **std:** Bound forecast horizon, share predictor lookup, trim explain copies (#165) (#182)
- **std:** Exact int64 bounds in validate, allocation-free join probe, shared resolve_target (#167) (#183)
- **std:** Bump std/validate.tabular to 0.2.0 (#186)

### Refactor
- **core:** [**breaking**] Gate conformance suites behind a feature, rename models::Stage, share RFC 3339 formatting (#161) (#180)

### Documentation
- List required status checks (#88) (#104)
- Add documentation banners (#90) (#105)
- Decide plugin distribution via OCI registry (#127) (#138)
- Render the mallops version from Cargo.toml in install and dependency snippets (#185)

### Maintenance
- Bump serde_json to 1.0.157 (RUSTSEC-2026-0649, RUSTSEC-2026-0650) (#93)
- Raise MSRV to 1.91 (#78) (#98)
- Bump serde to 1.0.230 (1.0.229 yanked) (#102)
- Draft-then-publish releases for immutable releases (#74) (#101)
- Publish crates with Trusted Publishing (#73) (#103)
- **docs:** Publish beta docs under /beta/ (#91) (#106)
- Bump actions to Node 24 releases (#107)
- Repin dtolnay/rust-toolchain to the current v1 commit (#132)
- Bump internal crate versions and take release notes from CHANGELOG (#184)

## [0.1.0] - 2026-12-03

### Features
- **core:** Artifact model and canonical ArtifactId v1 (#1) (#29)
- **core:** Immutable ArtifactStore with LocalStore, MemoryStore and metadata API (#2) (#30)
- **core:** Block trait, BlockSpec, BlockOutcome, Context, Secret and Error (#3) (#31)
- **core:** Explicit BlockRegistry and BlockRef (#4) (#32)
- **core:** Mallops.yaml parsing, env/secret references and JSON Schema (#5) (#33)
- **core:** Pipeline validation and PipelineBuilder (#6) (#35)
- **core:** Async DAG runtime with parallel execution, cancellation and skip (#7) (#41)
- **core:** Content-hash caching and cache-based resume (#8) (#42)
- **core:** Lineage events and JsonSink (#9) (#43)
- **cli:** Mallops binary and runs/latest.json (#10) (#44)
- **std:** Ingest.csv and ingest.parquet blocks (#11) (#45)
- **std:** Preprocess.tabular block with fitted transforms (#12) (#47)
- **std:** Train.external block with versioned CLI contract (#13) (#48)
- **std:** Train.smartcore block for native classic ML (#14) (#50)
- **std:** Predictor contract, smartcore and external Python predictors (#28) (#51)
- **std:** Generic std/external block replacing std/train.external (#52) (#53)
- **std:** Evaluate.classification and evaluate.regression with quality gates (#15) (#55)
- **std:** Package block and Package::load (#16) (#59)
- **serve:** Mallops serve HTTP with SIGHUP hot-swap (#17) (#60)
- **std:** Validate.tabular data validation block with quality gate (#56) (#61)
- **std:** Predict.batch batch inference block (#57) (#64)
- **std:** Fuller smartcore integration (#54) (#66)
- **examples:** Churn end-to-end example (#18) (#67)

### Documentation
- **adr:** Revise core contracts before v0.1 (ADR-0007) (#26)
- ADR-0008 edge profiles and online learning, ADR-0009 MQTT (#40)
- Align roadmap with the 2026-11 scope review (#58)
- Getting started, block authoring and trust model guides (#19) (#69)
- Reorganize site (block and CLI reference, pipeline YAML guide, readable security page) (#70) (#71)

### Maintenance
- Initial project scaffold and specification
- Harden workflows and release supply chain (#27)
- Add coverage, CodeQL, dependency review and zizmor gates (#34)
- Fail ci-ok when a cancelled run skips its check step (#46)
- Raise MSRV to 1.88 and update arrow/parquet to 60 (#49)
- **examples:** Drop the churn data generator, keep the CSVs as fixtures (#68)
- Bump pin-project-lite off the yanked 0.2.18 (#20) (#72)
- Compute the release version from Conventional Commits (#75) (#76)
