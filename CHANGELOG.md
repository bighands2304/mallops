# Changelog

All notable changes to this project are documented here.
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
