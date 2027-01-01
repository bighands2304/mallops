//! `std/inference`, the node that the core adds for the section `inference`, and the declarations
//! of the blocks that exist only there.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use mallops_core::{
    Artifact, ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context,
    DraftPayload, Error, Hasher, Inputs, Manifest, OutputDraft, OutputDrafts, Port, RelPath, Stage,
    ValidationError,
};
use serde::Deserialize;
use serde_json::Value;

use super::columns::io_schema;
use super::package::{Descriptor, PackedNode, SCHEMA_VERSION, SUMMARY, metrics_dir, node_dir};
use super::{
    Carried, DATA, EXTERNAL, FILES, Node, Nodes, SINK_REPLY, SOURCE_GRPC, SOURCE_HTTP, Steps,
    check_graph, check_nodes, file_errors, regular_file, summary,
};
use crate::GRAPH_FLAVOR;
use crate::external::config::{ExternalConfig, script_path};
use crate::package::{DESCRIPTOR, Entry, check_config, gate_failed, without_config};

const PACKAGE: &str = "package";

/// `with` of `std/inference`, written by the core (ADR-0024 D1).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    nodes: Nodes,
}

/// The nodes of `with`, checked; the paths of the errors start from `with`.
pub(super) fn parse(with: &Value) -> Result<Nodes, Vec<ValidationError>> {
    let nodes = Config::deserialize(with)
        .map_err(|e| vec![ValidationError::new("", e.to_string())])?
        .nodes;
    let errs = check_nodes(&nodes);
    if errs.is_empty() {
        Ok(nodes)
    } else {
        Err(errs)
    }
}

/// The nodes of a run, whose errors have the paths of the pipeline file.
fn nodes_of(ctx: &Context) -> Result<Nodes, Error> {
    parse(ctx.config()).map_err(|errs| Error::Validation(file_errors(errs)))
}

/// The scripts of the inference-only node `id`, read from `root`.
// ponytail: sync reads in memory, a handful of scripts.
fn scripts(root: &Path, id: &str, node: &Node) -> Result<BTreeMap<RelPath, Vec<u8>>, Error> {
    let mut files = BTreeMap::new();
    let (EXTERNAL, Some(with)) = (node.r#use.as_str(), &node.with) else {
        return Ok(files);
    };
    let cfg = ExternalConfig::parse_inference(with).map_err(Error::Validation)?;
    let mut errs = Vec::new();
    for (i, f) in cfg.files.iter().enumerate() {
        let rel = script_path(f)?;
        let read = regular_file(root, &rel)
            .and_then(|path| std::fs::read(path).map_err(|e| format!("{rel}: {e}")));
        match read {
            Ok(bytes) => _ = files.insert(rel, bytes),
            Err(e) => errs.push(ValidationError::new(
                format!("blocks.{id}.with.files[{i}]"),
                e,
            )),
        }
    }
    if errs.is_empty() {
        Ok(files)
    } else {
        Err(Error::Validation(errs))
    }
}

fn io_err(path: &Path) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| Error::Runtime(format!("{}: {e}", path.display()))
}

fn write(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(io_err(parent))?;
    }
    std::fs::write(path, bytes).map_err(io_err(path))
}

/// Copies `artifact` into the package, at `path`.
async fn copy(ctx: &Context, artifact: &Artifact, root: &Path, path: &str) -> Result<(), Error> {
    if ctx.cancel().is_cancelled() {
        return Err(Error::Cancelled);
    }
    ctx.store().fetch(&artifact.id(), &root.join(path)).await?;
    Ok(())
}

/// The `std/inference` block.
pub(crate) struct Inference {
    spec: BlockSpec,
    /// Where `files` start from; empty = the working directory, which holds `mallops.yaml`.
    root: PathBuf,
}

impl Inference {
    /// Creates `std/inference`. Its inputs are known only to the core, which adds the node.
    pub(crate) fn new() -> Self {
        Self {
            spec: BlockSpec::new("std/inference", "0.1.0", Stage::Package)
                .with_output(Port::new(PACKAGE, ArtifactKind::Package).with_format("dir")),
            root: PathBuf::new(),
        }
    }

    async fn pack(&self, ctx: &Context, inputs: &Inputs) -> Result<OutputDraft, Error> {
        let nodes = nodes_of(ctx)?;
        let root = ctx.workdir().join(PACKAGE);
        let mut packed = BTreeMap::new();
        let (mut steps, mut errs) = (Steps::new(), Vec::new());
        let mut n = 0;
        for (id, node) in &nodes {
            let path = node_dir(n);
            let mut out = PackedNode {
                artifact: None,
                r#in: node.r#in.clone(),
                path: None,
                r#use: node.r#use.clone(),
                with: node.with.clone(),
            };
            if node.with.is_none() {
                let artifact = inputs.get(&format!("step.{id}"))?;
                copy(ctx, artifact, &root, &path).await?;
                match Carried::load(artifact.manifest(), &root.join(&path)) {
                    Ok(step) => _ = steps.insert(id.clone(), step),
                    Err(e) => errs.push(ValidationError::new(format!("inference.{id}"), e)),
                }
                out.artifact = Some(Entry::new(artifact, &path));
                n += 1;
            } else {
                let files = scripts(&self.root, id, node)?;
                if !files.is_empty() {
                    for (rel, bytes) in &files {
                        write(&root.join(&path).join(FILES).join(rel.as_path()), bytes)?;
                    }
                    out.path = Some(path);
                    n += 1;
                }
            }
            packed.insert(id.clone(), out);
        }
        if !errs.is_empty() {
            return Err(Error::Validation(errs));
        }
        let order = check_graph(&nodes, &steps).map_err(Error::Validation)?;
        let io_schema = io_schema(&nodes, &order, &steps).map_err(Error::Validation)?;

        let mut metrics = BTreeMap::new();
        let judged = inputs
            .iter()
            .filter_map(|(port, a)| Some((port.strip_prefix("metrics.")?, a)));
        for (n, (name, artifact)) in judged.enumerate() {
            let path = metrics_dir(n);
            copy(ctx, artifact, &root, &path).await?;
            metrics.insert(name.to_owned(), Entry::new(artifact, &path));
        }

        let json = |e: serde_json::Error| Error::Runtime(format!("{DESCRIPTOR}: {e}"));
        let manifest = Manifest::new(ArtifactKind::Package, "dir")
            .with_flavor(GRAPH_FLAVOR)
            .with_io_schema(serde_json::to_value(&io_schema).map_err(json)?)
            .with_metadata_entry(SUMMARY, summary(&nodes, &steps));
        let descriptor = Descriptor {
            flavor: GRAPH_FLAVOR.to_owned(),
            io_schema,
            metrics,
            nodes: packed,
            schema_version: SCHEMA_VERSION,
        };
        // Through a `Value`, whose keys are sorted also in the manifests.
        let descriptor = serde_json::to_value(&descriptor).map_err(json)?;
        write(&root.join(DESCRIPTOR), descriptor.to_string().as_bytes())?;
        Ok(OutputDraft::new(manifest, DraftPayload::Dir(root)))
    }
}

impl Block for Inference {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        parse(config).map(|_| ()).map_err(Error::Validation)
    }

    /// The scripts are not in `with` nor among the inputs: a changed one is a new package.
    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async move {
            let mut files = BTreeMap::new();
            for (id, node) in &nodes_of(ctx)? {
                files.extend(scripts(&self.root, id, node)?);
            }
            if files.is_empty() {
                return Ok(CachePolicy::default());
            }
            let mut hasher = Hasher::new();
            hasher.update(b"mallops/inference/files/v1");
            for (rel, bytes) in &files {
                for part in [rel.as_str().as_bytes(), bytes] {
                    hasher.update(&(part.len() as u64).to_le_bytes());
                    hasher.update(part);
                }
            }
            Ok(CachePolicy::Deterministic {
                extra_hash: Some(hasher.finalize()),
            })
        })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let failed: Vec<_> = inputs
                .iter()
                .filter(|(_, a)| gate_failed(a))
                .filter_map(|(port, _)| port.strip_prefix("metrics."))
                .collect();
            if !failed.is_empty() {
                return Ok(BlockOutcome::Skipped {
                    reason: format!("metrics gate failed: `{}`", failed.join("`, `")),
                    outputs: OutputDrafts::new(),
                });
            }
            let draft = self.pack(ctx, &inputs).await?;
            Ok(BlockOutcome::Produced(
                OutputDrafts::new().with(PACKAGE, draft),
            ))
        })
    }
}

/// A source or a sink. The pipeline only packs it: `mallops serve` is what runs it.
pub(crate) struct ServeBlock(BlockSpec);

impl ServeBlock {
    /// Format of the ports between the nodes of `inference`; no artifact has it (ADR-0024 D3).
    fn port(name: &'static str) -> Port {
        Port::new(name, ArtifactKind::Dataset).with_format("rows")
    }

    fn source(id: &'static str) -> Self {
        let spec = BlockSpec::new(id, "0.1.0", Stage::Serve);
        Self(without_config(spec.with_output(Self::port("rows"))))
    }

    /// Creates `std/source.http`.
    pub(crate) fn source_http() -> Self {
        Self::source(SOURCE_HTTP)
    }

    /// Creates `std/source.grpc`.
    pub(crate) fn source_grpc() -> Self {
        Self::source(SOURCE_GRPC)
    }

    /// Creates `std/sink.reply`.
    pub(crate) fn sink_reply() -> Self {
        let spec = BlockSpec::new(SINK_REPLY, "0.1.0", Stage::Serve);
        Self(without_config(spec.with_input(Self::port(DATA))))
    }
}

impl Block for ServeBlock {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        check_config(&self.0.id, config)
    }

    fn run<'a>(&'a self, _: &'a Context, _: Inputs) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            Err(Error::Runtime(format!(
                "`{}` runs only in the section `inference`",
                self.0.id
            )))
        })
    }
}

/// A graph with two models that meet in a script, and the store that holds its steps.
#[cfg(test)]
pub(super) mod fixture {
    use std::sync::Arc;

    use mallops_core::{
        ArtifactStore, CancelSource, MemorySecretProvider, MemoryStore, PayloadSource, RunId,
    };
    use serde_json::json;

    use super::*;

    pub(crate) fn col(name: &str, ty: &str) -> Value {
        json!({"name": name, "type": ty})
    }

    /// `http` → `clean` (script only here) → `model_a`, `model_b` → `media` (shared script) → `out`.
    pub(crate) fn graph() -> Value {
        json!({"nodes": {
            "http": {"use": SOURCE_HTTP, "in": {}, "with": null},
            "clean": {"use": EXTERNAL, "in": {"data": "http.rows"}, "with": {
                "command": ["${env:PYTHON}", "./clean.py"], "files": ["./clean.py"],
                "inputs": {"data": "dataset"}, "outputs": {},
                "columns": ["x"], "env": ["LANG"]}},
            "model_a": {"use": "t/model", "in": {"data": "clean.rows"}},
            "model_b": {"use": "t/model", "in": {"data": "clean.rows"}},
            "media": {"use": EXTERNAL, "in": {"a": "model_a.rows", "b": "model_b.rows"}},
            "out": {"use": SINK_REPLY, "in": {"data": "media.rows"}, "with": {}},
        }})
    }

    pub(crate) fn step_json() -> Value {
        let seen = [col("prediction", "int64"), col("probability", "float64")];
        json!({
            "v": 1,
            "config": {
                "inputs": {"a": "dataset", "b": "dataset"},
                "outputs": {"data": "dataset"},
                "command": ["python3", "./media.py"], "files": ["media.py"],
                "columns": {"a": ["prediction"], "b": ["prediction", "probability"]},
                "secrets": ["TOKEN"],
            },
            "input_columns": {"a": seen, "b": seen},
            "output_columns": [col("prediction", "float64")],
        })
    }

    pub(crate) fn model(input: Value) -> Manifest {
        Manifest::new(ArtifactKind::Model, "json")
            .with_flavor("mock")
            .with_io_schema(json!({"input": input, "output": [col("y", "int64")]}))
    }

    pub(crate) fn metrics(passed: bool) -> Manifest {
        Manifest::new(ArtifactKind::Metrics, "json")
            .with_metadata_entry("gate", json!({"metric": "f1", "passed": passed}))
    }

    pub(crate) struct Fixture {
        pub(crate) store: Arc<dyn ArtifactStore>,
        /// Holds `clean.py`, as the directory of `mallops.yaml` does.
        pub(crate) root: tempfile::TempDir,
        pub(crate) inputs: Inputs,
    }

    impl Fixture {
        pub(crate) async fn new() -> Self {
            Self::on(Arc::new(MemoryStore::new())).await
        }

        pub(crate) async fn on(store: Arc<dyn ArtifactStore>) -> Self {
            let root = tempfile::tempdir().unwrap();
            std::fs::write(root.path().join("clean.py"), "pass").unwrap();
            let mut f = Self {
                store,
                root,
                inputs: Inputs::new(),
            };
            let needs = json!([col("x", "float64"), col("z", "int64")]);
            f.put("step.model_a", model(needs.clone()), &[("a.json", b"a")])
                .await;
            f.put("step.model_b", model(needs), &[("b.json", b"b")])
                .await;
            f.put_media(&step_json()).await;
            f.put("metrics.eval.metrics", metrics(true), &[("m.json", b"{}")])
                .await;
            f
        }

        pub(crate) async fn put_media(&mut self, step: &Value) {
            let manifest =
                Manifest::new(ArtifactKind::Transform, "dir").with_flavor("mallops-rows");
            let step = step.to_string();
            let files: [(&str, &[u8]); 2] =
                [("step.json", step.as_bytes()), ("files/media.py", b"pass")];
            self.put("step.media", manifest, &files).await;
        }

        /// The step of `std/validate.tabular` with this configuration, on the int64 columns `x`
        /// and `y`.
        #[cfg(feature = "validate")]
        pub(crate) async fn put_rules(&mut self, port: &str, config: Value) {
            let columns = [col("x", "int64"), col("y", "int64")];
            let rules = json!({"v": 1, "config": config, "columns": columns}).to_string();
            let manifest =
                Manifest::new(ArtifactKind::Transform, "json").with_flavor("mallops-rules");
            let files = [("rules.json", rules.as_bytes())];
            self.put(port, manifest, &files).await;
        }

        /// Stores an artifact and connects it to `port`.
        pub(crate) async fn put(&mut self, port: &str, m: Manifest, files: &[(&str, &[u8])]) {
            let payload = files
                .iter()
                .map(|(p, b)| (RelPath::parse(p).unwrap(), *b))
                .collect();
            let id = self
                .store
                .put(m.clone(), PayloadSource::Files(payload))
                .await
                .unwrap();
            self.inputs = self.inputs.clone().with(port, Artifact::new(id, m));
        }

        pub(crate) fn block(&self) -> Inference {
            Inference {
                root: self.root.path().to_owned(),
                ..Inference::new()
            }
        }

        pub(crate) fn ctx(&self, workdir: &Path, with: Value) -> Context {
            Context::new(
                RunId::new(),
                workdir.to_path_buf(),
                Arc::clone(&self.store),
                with,
                CancelSource::new().token(),
                Arc::new(MemorySecretProvider::default()),
            )
        }

        /// Runs the block and commits its output as the runtime does.
        pub(crate) async fn package(&self, with: Value) -> Result<Artifact, Error> {
            let wd = tempfile::tempdir().unwrap();
            let ctx = self.ctx(wd.path(), with);
            let out = self.block().run(&ctx, self.inputs.clone()).await?;
            let BlockOutcome::Produced(drafts) = out else {
                panic!("skipped");
            };
            let draft = drafts.get(PACKAGE).unwrap();
            let parents = self.inputs.iter().map(|(_, a)| a.id());
            let manifest = draft.manifest.clone().with_parents(parents);
            let id = self
                .store
                .put(manifest.clone(), draft.payload.as_source())
                .await?;
            Ok(Artifact::new(id, manifest))
        }
    }

    /// `(path, message)` of the errors of a refused graph.
    pub(crate) fn errors(e: Error) -> Vec<(String, String)> {
        let Error::Validation(errs) = e else {
            panic!("{e:?}");
        };
        errs.into_iter().map(|e| (e.path, e.message)).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mallops_core::{
        ArtifactStore, BlockRegistry, CancelSource, LocalStore, MemorySecretProvider, MemoryStore,
        PipelineBuilder, RunId, RunSummary, Runtime, RuntimeConfig, Status,
    };
    use serde_json::json;

    use super::fixture::*;
    use super::*;

    #[tokio::test]
    async fn package_has_the_whole_graph() {
        let f = Fixture::new().await;
        let pkg = f.package(graph()).await.unwrap();
        let m = pkg.manifest();
        assert_eq!((m.kind, &*m.format), (ArtifactKind::Package, "dir"));
        assert_eq!(m.flavor.as_deref(), Some("mallops-graph"));
        let io = json!({
            "input": [],
            "output": [col("prediction", "float64")],
        });
        assert_eq!(m.io_schema, Some(io.clone()));
        assert_eq!(
            m.metadata["inference"],
            json!({
                "source": "std/source.http",
                "sinks": ["std/sink.reply"],
                "flavors": ["mallops-rows", "mock"],
                "code": ["clean", "media"],
                "env": ["LANG", "PYTHON"],
                "secrets": ["TOKEN"],
                "connections": [],
                "tls_files": [],
            })
        );

        let dest = tempfile::tempdir().unwrap();
        let dir = f
            .store
            .fetch(&pkg.id(), &dest.path().join("p"))
            .await
            .unwrap();
        for file in [
            "nodes/000/files/clean.py",
            "nodes/001/step.json",
            "nodes/001/files/media.py",
            "nodes/002/a.json",
            "nodes/003/b.json",
            "metrics/000/m.json",
        ] {
            assert!(dir.join(file).is_file(), "{file}");
        }
        let text = std::fs::read_to_string(dir.join("package.json")).unwrap();
        let d: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(text, d.to_string(), "keys are sorted");
        assert_eq!(d["schema_version"], 2);
        assert_eq!(d["io_schema"], io);
        assert_eq!(d["nodes"]["clean"]["path"], "nodes/000");
        assert_eq!(
            d["nodes"]["clean"]["with"],
            graph()["nodes"]["clean"]["with"]
        );
        let http = json!({"use": SOURCE_HTTP, "in": {}, "with": null});
        assert_eq!(d["nodes"]["http"], http);
        assert_eq!(d["nodes"]["model_b"]["artifact"]["path"], "nodes/003");
        assert_eq!(d["metrics"]["eval.metrics"]["path"], "metrics/000");
    }

    #[tokio::test]
    async fn same_inputs_same_id_and_one_byte_of_a_script_changes_it() {
        let dir = tempfile::tempdir().unwrap();
        let local = LocalStore::new(dir.path().join("store")).unwrap();
        let (a, b) = (Fixture::on(Arc::new(local)).await, Fixture::new().await);
        let id = a.package(graph()).await.unwrap().id();
        assert_eq!(id, b.package(graph()).await.unwrap().id());

        std::fs::write(b.root.path().join("clean.py"), "Pass").unwrap();
        assert_ne!(id, b.package(graph()).await.unwrap().id());
    }

    #[tokio::test]
    async fn failed_gate_gives_no_package() {
        let mut f = Fixture::new().await;
        f.put("metrics.other.metrics", metrics(false), &[("m.json", b"0")])
            .await;
        let wd = tempfile::tempdir().unwrap();
        let ctx = f.ctx(wd.path(), graph());
        let out = f.block().run(&ctx, f.inputs.clone()).await.unwrap();
        let BlockOutcome::Skipped { reason, outputs } = out else {
            panic!("{out:?}");
        };
        assert_eq!(reason, "metrics gate failed: `other.metrics`");
        assert_eq!(outputs.iter().count(), 0);
    }

    #[tokio::test]
    async fn a_cancelled_run_stops() {
        let f = Fixture::new().await;
        let wd = tempfile::tempdir().unwrap();
        let cancel = CancelSource::new();
        cancel.cancel();
        let ctx = Context::new(
            RunId::new(),
            wd.path().to_path_buf(),
            Arc::clone(&f.store),
            graph(),
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let err = f.block().run(&ctx, f.inputs.clone()).await.unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err:?}");
        let model = f.inputs.get("step.model_a").unwrap();
        let err = copy(&ctx, model, wd.path(), "x").await.unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err:?}");
    }

    #[tokio::test]
    async fn steps_that_cannot_run_are_refused() {
        let transform = |flavor: Option<&str>| {
            let m = Manifest::new(ArtifactKind::Transform, "json");
            flavor.map_or(m.clone(), |f| m.with_flavor(f))
        };
        let missing = if cfg!(feature = "preprocess-tabular") {
            "transform.json"
        } else {
            "`preprocess-tabular` feature"
        };
        let rules = if cfg!(feature = "validate") {
            "rules.json"
        } else {
            "`validate` feature"
        };
        for (manifest, needle) in [
            (transform(Some("acme")), "flavor `acme`"),
            (transform(None), missing),
            (transform(Some("mallops-rules")), rules),
            (transform(Some("mallops-profile")), "profile.json"),
            (transform(Some("mallops-rows")), "step.json"),
            (Manifest::new(ArtifactKind::Model, "json"), "no `flavor`"),
        ] {
            let mut f = Fixture::new().await;
            f.put("step.model_a", manifest, &[("data", b"x")]).await;
            let errs = errors(f.package(graph()).await.unwrap_err());
            assert_eq!(errs[0].0, "inference.model_a", "{errs:?}");
            assert!(errs[0].1.contains(needle), "{errs:?}");
        }
    }

    /// `validate` cannot check them: the ports are in `step.json` (ADR-0024 D18).
    #[tokio::test]
    async fn ports_of_a_shared_script_are_checked_by_the_run() {
        let f = Fixture::new().await;
        // Unknown port is refused.
        let mut g = graph();
        g["nodes"]["media"]["in"] = json!({"a": "model_a.rows", "c": "model_b.rows"});
        assert!(f.block().validate_config(&g).is_ok());
        let errs = errors(f.package(g).await.unwrap_err());
        let paths: Vec<_> = errs.iter().map(|e| &*e.0).collect();
        assert_eq!(paths, ["inference.media.c"], "{errs:?}");

        // Connecting a subset of `inputs` is allowed.
        let mut g = graph();
        g["nodes"]["media"]["in"] = json!({"a": "model_a.rows"});
        assert!(f.package(g).await.is_ok());

        // Connecting no input port is refused.
        let mut g = graph();
        g["nodes"]["media"]["in"] = json!({});
        let errs = errors(f.package(g).await.unwrap_err());
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].0, "inference.media");
        assert!(errs[0].1.contains("at least one"), "{errs:?}");

        // `columns` as a list with 2+ connected inputs is refused.
        let mut f = Fixture::new().await;
        let mut step = step_json();
        step["config"]["columns"] = json!(["prediction"]);
        f.put_media(&step).await;
        let errs = errors(f.package(graph()).await.unwrap_err());
        assert_eq!(errs[0].0, "blocks.media.with.columns", "{errs:?}");
        assert!(errs[0].1.contains("map of lists"), "{errs:?}");

        // `columns` as a list with 1 connected input is checked against `input_columns` of that
        // port when `build` had multiple inputs.
        let mut g = graph();
        g["nodes"]["media"]["in"] = json!({"a": "model_a.rows"});
        assert!(f.package(g.clone()).await.is_ok());
        step["config"]["columns"] = json!(["missing_in_build"]);
        f.put_media(&step).await;
        let errs = errors(f.package(g).await.unwrap_err());
        assert_eq!(errs[0].0, "blocks.media.with.columns", "{errs:?}");
        assert!(errs[0].1.contains("missing_in_build"), "{errs:?}");

        // A shared `std/external` whose step is a model behaves as a model node (port `data`).
        let mut f = Fixture::new().await;
        f.put(
            "step.media",
            model(json!([col("prediction", "int64")])),
            &[("m.json", b"m")],
        )
        .await;
        let mut g = graph();
        g["nodes"]["media"]["in"] = json!({"data": "model_a.rows"});
        assert!(f.package(g).await.is_ok());
    }

    #[tokio::test]
    async fn missing_column_names_the_nodes() {
        let mut f = Fixture::new().await;
        let mut step = step_json();
        step["config"]["columns"]["a"] = json!(["prediction", "age"]);
        f.put_media(&step).await;
        assert_eq!(
            errors(f.package(graph()).await.unwrap_err()),
            [(
                "inference.media.a".to_owned(),
                "column `age` is needed by `media` but `model_a` does not give it".to_owned()
            )]
        );
    }

    #[tokio::test]
    async fn scripts_are_regular_files_next_to_the_pipeline() {
        let f = Fixture::new().await;
        let wd = tempfile::tempdir().unwrap();
        let mut g = graph();
        // Literal, so that the run has the same check as `mallops validate`.
        for bad in ["../clean.py", "/clean.py", "a/../clean.py", "${env:F}"] {
            g["nodes"]["clean"]["with"]["files"] = json!([bad]);
            g["nodes"]["clean"]["with"]["command"] = json!(["python3"]);
            let errs = errors(f.block().validate_config(&g).unwrap_err());
            assert!(
                errs[0].0.starts_with("nodes.clean.with.files"),
                "{bad}: {errs:?}"
            );
            let ctx = f.ctx(wd.path(), g.clone());
            for e in [
                f.block().cache_policy(&ctx).await.unwrap_err(),
                f.package(g.clone()).await.unwrap_err(),
            ] {
                let errs = errors(e);
                assert!(
                    errs[0].0.starts_with("blocks.clean.with.files"),
                    "{bad}: {errs:?}"
                );
            }
        }

        std::fs::create_dir(f.root.path().join("dir")).unwrap();
        std::fs::write(f.root.path().join("dir/a.py"), "pass").unwrap();
        #[cfg(unix)]
        for (link, to) in [("link.py", "clean.py"), ("linked", "dir")] {
            std::os::unix::fs::symlink(to, f.root.path().join(link)).unwrap();
        }
        for bad in ["dir", "none.py", "link.py", "linked/a.py"] {
            g["nodes"]["clean"]["with"]["files"] = json!(["clean.py", bad]);
            assert!(f.block().validate_config(&g).is_ok());
            let ctx = f.ctx(wd.path(), g.clone());
            for e in [
                f.block().cache_policy(&ctx).await.unwrap_err(),
                f.package(g.clone()).await.unwrap_err(),
            ] {
                assert_eq!(errors(e)[0].0, "blocks.clean.with.files[1]", "{bad}");
            }
        }
        g["nodes"]["clean"]["with"]["files"] = json!(["dir/a.py"]);
        f.package(g).await.unwrap();
    }

    #[tokio::test]
    async fn sources_and_sinks_are_declared_but_do_not_run() {
        let f = Fixture::new().await;
        let ctx = f.ctx(f.root.path(), Value::Null);
        for block in [
            ServeBlock::source_http(),
            ServeBlock::source_grpc(),
            ServeBlock::sink_reply(),
        ] {
            assert_eq!(block.spec().stage, Stage::Serve);
            let port = block.spec().inputs.iter().chain(&block.spec().outputs);
            let port: Vec<_> = port.map(|p| (&*p.name, p.kind, &p.formats[..])).collect();
            let name = if block.0.id == SINK_REPLY {
                "data"
            } else {
                "rows"
            };
            assert_eq!(port, [(name, ArtifactKind::Dataset, &["rows".into()][..])]);
            assert!(block.validate_config(&json!({})).is_ok());
            assert!(block.validate_config(&json!({"port": 1})).is_err());
            let err = block.run(&ctx, Inputs::new()).await.unwrap_err();
            assert!(matches!(err, Error::Runtime(_)), "{err:?}");
        }
    }

    /// A block of `build` that makes what its `with` says.
    struct Fake(BlockSpec, fn(&Value) -> BlockOutcome);

    impl Block for Fake {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move { Ok((self.1)(ctx.config())) })
        }
    }

    fn registry(root: &Path) -> BlockRegistry {
        fn one(port: &str, m: Manifest) -> OutputDrafts {
            OutputDrafts::new().with(port, OutputDraft::new(m, DraftPayload::Bytes(b"x".into())))
        }
        let model_out = Port::new("model", ArtifactKind::Model);
        let fakes = [
            Fake(
                BlockSpec::new("t/model", "1", Stage::Train).with_output(model_out.clone()),
                |_| BlockOutcome::Produced(one("model", model(json!(["x"])))),
            ),
            Fake(
                BlockSpec::new("t/eval", "1", Stage::Evaluate)
                    .with_input(model_out)
                    .with_output(Port::new("metrics", ArtifactKind::Metrics)),
                |with| match with["gate"].as_str() {
                    Some("skipped") => BlockOutcome::Skipped {
                        reason: "no data".into(),
                        outputs: OutputDrafts::new(),
                    },
                    gate => BlockOutcome::Produced(one("metrics", metrics(gate != Some("failed")))),
                },
            ),
            Fake(
                BlockSpec::new(EXTERNAL, "1", Stage::Custom),
                |_| unreachable!(),
            ),
        ];
        let mut registry = BlockRegistry::new();
        for fake in fakes {
            registry.register(Arc::new(fake)).unwrap();
        }
        let inference = Inference {
            root: root.to_owned(),
            ..Inference::new()
        };
        registry.register(Arc::new(inference)).unwrap();
        for block in [ServeBlock::source_http(), ServeBlock::sink_reply()] {
            registry.register(Arc::new(block)).unwrap();
        }
        registry
    }

    /// `http` → `clean` → `model` → `out`, with an evaluation of `model`.
    fn pipeline(gate: &str) -> PipelineBuilder {
        pipeline_with(gate, "python3")
    }

    fn pipeline_with(gate: &str, python: &str) -> PipelineBuilder {
        let mut b = PipelineBuilder::new("t");
        b.block("model", "t/model".parse().unwrap());
        b.block("eval", "t/eval".parse().unwrap())
            .input("model", "model.model")
            .with(json!({"gate": gate}));
        b.inference("model").input("data", "clean.rows");
        b.inference_block("http", SOURCE_HTTP.parse().unwrap());
        b.inference_block("clean", EXTERNAL.parse().unwrap())
            .input("data", "http.rows")
            .with(json!({
                "command": [python, "./clean.py"],
                "files": ["clean.py"],
                "inputs": {"data": "dataset"},
                "outputs": {},
            }));
        b.inference_block("out", SINK_REPLY.parse().unwrap())
            .input("data", "model.rows");
        b
    }

    async fn run(store: &Arc<dyn ArtifactStore>, root: &Path, gate: &str) -> RunSummary {
        let pipeline = pipeline(gate).build(&registry(root)).unwrap();
        let mut config = RuntimeConfig::new(Arc::clone(store));
        config.workdir_root = root.to_owned();
        Runtime::new(config).run(&pipeline).await.unwrap()
    }

    #[tokio::test]
    async fn runtime_makes_a_new_package_when_a_script_changes() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("clean.py");
        std::fs::write(&script, "a").unwrap();
        let mut ids = Vec::new();
        for (text, cached) in [("a", false), ("a", true), ("b", false)] {
            std::fs::write(&script, text).unwrap();
            let summary = run(&store, root.path(), "passed").await;
            let node = &summary.nodes["inference"];
            assert_eq!(node.status, Status::Succeeded, "{:?}", node.error);
            assert_eq!(node.cached, cached, "{text}");
            ids.push(node.outputs[PACKAGE]);
        }
        assert_eq!(ids[0], ids[1]);
        assert_ne!(ids[0], ids[2]);
        let dest = tempfile::tempdir().unwrap();
        crate::InferencePackage::load(&*store, &ids[2], &dest.path().join("p"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn runtime_makes_no_package_without_a_passed_gate() {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("clean.py"), "a").unwrap();
        for gate in ["skipped", "failed"] {
            let summary = run(&store, root.path(), gate).await;
            let node = &summary.nodes["inference"];
            assert_eq!(node.status, Status::Skipped, "{gate}: {:?}", node.error);
            assert!(node.outputs.is_empty(), "{gate}");
        }
    }

    #[test]
    fn an_unset_variable_is_a_warning() {
        let b = pipeline_with("passed", "${env:NOT_SET}");
        let pipeline = b.build(&registry(Path::new(""))).unwrap();
        let warnings: Vec<_> = pipeline
            .warnings()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("blocks.clean.with.command.0") && warnings[0].contains("NOT_SET"),
            "{warnings:?}"
        );
    }

    /// The paths are those of the file, after the core has rewritten them.
    #[test]
    fn validate_reports_the_errors_at_their_place_in_the_file() {
        type Case = (
            fn(&mut PipelineBuilder),
            &'static [(&'static str, &'static str)],
        );
        let cases: [Case; 5] = [
            (|_| {}, &[]),
            (
                |b| _ = b.inference("model").input("nope", "http.rows"),
                &[("inference.model.nope", "unknown port")],
            ),
            (
                |b| _ = b.inference("eval"),
                &[
                    ("inference.eval", "exactly one output"),
                    ("inference.eval.data", "missing required port"),
                ],
            ),
            (
                |b| {
                    b.inference_block("m", "t/model".parse().unwrap())
                        .input("data", "http.rows");
                },
                &[("inference.m", "must also be in `build`")],
            ),
            (
                |b| {
                    b.inference_block("out2", SINK_REPLY.parse().unwrap())
                        .input("data", "model.rows");
                },
                &[("inference", "exactly one `std/sink.reply`, found 2")],
            ),
        ];
        for (change, expected) in cases {
            let mut b = pipeline("passed");
            change(&mut b);
            let found = match b.build(&registry(Path::new(""))) {
                Ok(_) => Vec::new(),
                Err(e) => errors(e),
            };
            assert_eq!(found.len(), expected.len(), "{found:?}");
            for (path, needle) in expected {
                assert!(
                    found.iter().any(|(p, m)| p == path && m.contains(needle)),
                    "{path}: {found:?}"
                );
            }
        }
    }
}
