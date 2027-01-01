//! The sections `build` and `inference` (ADR-0024): from the two graphs of the
//! file to the nodes of the DAG, with the automatic node `inference`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::validate::{
    Edges, Resolved, block_errors, check_id, cycle_error, lookup, reach, resolve, sort, split_ref,
    with_path,
};
use crate::config::{BlockConfig, Connections, PipelineConfig, SERVE_WITH_SECTIONS, is_secret_env};
use crate::{
    ArtifactKind, Block, BlockRef, BlockRegistry, Error, Port, ResolvedPorts, Stage,
    ValidationError,
};

/// Id of the automatic node and name of the section it packs.
pub(super) const NODE: &str = "inference";
/// Block of the automatic node.
pub(crate) const BLOCK: &str = "std/inference";
/// External script block: its ports in `inference` may be a subset of those in `build`.
const EXTERNAL: &str = "std/external";
/// The only output of an inference node.
const ROWS: &str = "rows";
/// `std/explain.*` names this way an output of kind `metrics` that is not a gate (ADR-0024 D5).
const EXPLANATION: &str = "explanation";

/// The DAG of a file with the sections.
#[derive(Default)]
pub(super) struct Expanded {
    /// The nodes of `build`, with `in` taken from there, and the automatic node.
    pub nodes: BTreeMap<String, BlockConfig>,
    /// Those whose block, configuration and ports are valid.
    pub ok: BTreeMap<String, Resolved>,
    /// Problems that do not make the file invalid.
    pub warnings: Vec<ValidationError>,
}

/// Collects `(path, name)` of every `${env:NAME}` in the strings of `v`; list items are `.<n>`.
fn env_refs(v: &Value, path: &str, out: &mut Vec<(String, String)>) {
    match v {
        Value::String(s) => {
            for part in s.split("${env:").skip(1) {
                if let Some((name, _)) = part.split_once('}') {
                    out.push((path.to_owned(), name.to_owned()));
                }
            }
        }
        Value::Array(a) => {
            for (i, x) in a.iter().enumerate() {
                env_refs(x, &format!("{path}.{i}"), out);
            }
        }
        Value::Object(o) => {
            for (k, x) in o {
                env_refs(x, &format!("{path}.{k}"), out);
            }
        }
        _ => {}
    }
}

/// Whether `path` (list items as `.<n>` or `[<n>]`) is one of the fields with an unset variable.
fn is_unset(unset: &BTreeSet<String>, path: &str) -> bool {
    unset.contains(&path.replace('[', ".").replace(']', ""))
}

/// Path in the file of an error that `std/inference` reports at `path` of its own `with`.
fn inference_path(path: &str) -> String {
    let Some(rest) = path.strip_prefix("nodes.") else {
        return NODE.to_owned();
    };
    let (id, field) = rest.split_once('.').unwrap_or((rest, ""));
    if let Some(port) = field.strip_prefix("in.") {
        format!("{NODE}.{id}.{port}")
    } else if field == "with" || field.starts_with("with.") || field.starts_with("with[") {
        format!("blocks.{id}.{field}")
    } else {
        format!("{NODE}.{id}")
    }
}

/// Checks the definitions and the two sections, and builds the nodes of the DAG. The connections
/// of `build` are left to the caller.
///
/// Problems of the file go to `errs`.
pub(super) fn expand(
    cfg: &PipelineConfig,
    registry: &BlockRegistry,
    errs: &mut Vec<ValidationError>,
) -> Result<Expanded, Error> {
    let none = Connections::new();
    let build = cfg.build.as_ref().unwrap_or(&none);
    let mut out = Expanded::default();

    if build.is_empty() && cfg.inference.is_none() {
        errs.push(ValidationError::new(
            "build",
            "no `build` and no `inference`: nothing to run",
        ));
    }
    if cfg.serve.is_some() {
        errs.push(ValidationError::new("serve", SERVE_WITH_SECTIONS));
    }
    for (id, ins) in build {
        let path = format!("build.{id}");
        if cfg.inference.is_some() && id == NODE {
            errs.push(reserved(path));
        } else if let Some(b) = cfg.blocks.get(id) {
            let node = BlockConfig {
                r#in: ins.clone(),
                ..b.clone()
            };
            out.nodes.insert(id.clone(), node);
        } else {
            errs.push(undefined(path, id));
        }
    }

    let defs = check_definitions(cfg, build, registry, &mut out, errs);
    if let Some(section) = &cfg.inference {
        check_graph(cfg, section, &defs.blocks, errs);
        add_node(cfg, section, &defs, registry, &mut out, errs)?;
    }
    Ok(out)
}

fn reserved(path: String) -> ValidationError {
    ValidationError::new(
        path,
        format!("the id `{NODE}` is reserved for the node of the section `{NODE}`"),
    )
}

fn undefined(path: String, id: &str) -> ValidationError {
    ValidationError::new(path, format!("`{id}` is not defined in `blocks`"))
}

/// What [`check_definitions`] learns for the section `inference`.
struct Definitions<'a> {
    /// The blocks found in the registry.
    blocks: BTreeMap<&'a str, Arc<dyn Block>>,
    /// Paths of the fields of inference-only blocks with an unset `${env:NAME}`.
    unset: BTreeSet<String>,
    /// Whether every block of `inference` is fit to be given to `std/inference`.
    ok: bool,
}

/// The `with` to check: with the variables that are set, if the file was parsed.
fn checked_with<'a>(cfg: &'a PipelineConfig, id: &str, b: &'a BlockConfig) -> &'a Value {
    cfg.resolved_with.get(id).unwrap_or(&b.with)
}

/// Checks every definition, used or not, and resolves those of `build`.
fn check_definitions<'a>(
    cfg: &'a PipelineConfig,
    build: &Connections,
    registry: &BlockRegistry,
    out: &mut Expanded,
    errs: &mut Vec<ValidationError>,
) -> Definitions<'a> {
    let mut defs = Definitions {
        blocks: BTreeMap::new(),
        unset: BTreeSet::new(),
        ok: true,
    };
    for (id, b) in &cfg.blocks {
        let path = format!("blocks.{id}");
        if !check_id(id, errs) {
            continue;
        }
        let is_reserved = cfg.inference.is_some() && id == NODE;
        if is_reserved {
            errs.push(reserved(path.clone()));
        }
        if !b.r#in.is_empty() {
            errs.push(ValidationError::new(
                format!("{path}.in"),
                format!("connections go in `build.{id}`"),
            ));
        }
        if is_reserved {
            continue; // the automatic node takes this id: no cascading errors
        }
        let in_build = build.contains_key(id);
        let in_inference = cfg.inference.as_ref().is_some_and(|s| s.contains_key(id));
        if in_inference && !in_build {
            for (field, set) in [("cache", b.cache.is_some()), ("seed", b.seed.is_some())] {
                if set {
                    errs.push(ValidationError::new(
                        format!("{path}.{field}"),
                        "has no effect on a block that is only in `inference`",
                    ));
                }
            }
        }
        let Some(block) = lookup(id, b, registry, errs) else {
            continue;
        };
        defs.blocks.insert(id, Arc::clone(&block));
        if in_build {
            if block.spec().stage == Stage::Serve {
                defs.ok &= !in_inference;
                errs.push(ValidationError::new(
                    format!("build.{id}"),
                    format!(
                        "`{}` is a source or a sink: it belongs in `inference`",
                        b.r#use
                    ),
                ));
            } else if let Some(r) = resolve(id, &b.with, block, errs) {
                out.ok.insert(id.clone(), r);
            }
            continue;
        }

        // ponytail: the resolved text is scanned again, so a value that itself contains `${env:`
        // looks like an unset variable; telling them apart means repeating the check in
        // `PipelineConfig::interpolate_env`, which knows what it did not resolve.
        let with = checked_with(cfg, id, b);
        let mut refs = Vec::new();
        env_refs(with, &with_path(id, ""), &mut refs);
        let (secrets, missing): (Vec<_>, Vec<_>) =
            refs.iter().partition(|(_, name)| is_secret_env(name));
        if in_inference {
            for (path, name) in secrets {
                errs.push(ValidationError::new(
                    path,
                    format!(
                        "`${{env:{name}}}` is a secret: name it in `secrets`, `password_secret` or `key_secret`"
                    ),
                ));
            }
        } else {
            out.warnings.push(ValidationError::new(
                path,
                "defined but not used in `build` or `inference`",
            ));
            for (path, name) in secrets {
                let message = format!("{name} is a secret and is not read");
                out.warnings.push(ValidationError::new(path, message));
            }
        }
        let when = if in_inference {
            ", checked when the server starts"
        } else {
            ""
        };
        for (path, name) in missing {
            let message = format!("{name} is not set{when}");
            out.warnings.push(ValidationError::new(path, message));
        }
        if !in_inference && !refs.is_empty() {
            continue; // nobody checks it later: the warnings are enough
        }
        defs.unset.extend(refs.into_iter().map(|(path, _)| path));
        if let Err(e) = block.validate_config(with) {
            for e in block_errors(e) {
                let path = with_path(id, &e.path);
                if !is_unset(&defs.unset, &path) {
                    defs.ok &= !in_inference;
                    errs.push(ValidationError::new(path, e.message));
                }
            }
        }
    }
    defs
}

/// Checks the graph of `inference`: definitions, references, cycles, source and sinks. The ports
/// of the nodes are checked by `std/inference`.
fn check_graph(
    cfg: &PipelineConfig,
    section: &Connections,
    blocks: &BTreeMap<&str, Arc<dyn Block>>,
    errs: &mut Vec<ValidationError>,
) {
    // Stage `serve`: a source has no inputs; a sink has inputs and no outputs.
    let serve = |source: bool| {
        section
            .keys()
            .map(String::as_str)
            .filter(|id| {
                blocks.get(id).is_some_and(|b| {
                    let spec = b.spec();
                    spec.stage == Stage::Serve
                        && spec.inputs.is_empty() == source
                        && (source || spec.outputs.is_empty())
                })
            })
            .collect::<Vec<_>>()
    };
    let (sources, sinks) = (serve(true), serve(false));

    let mut edges = Edges::default();
    for (id, ins) in section {
        if !cfg.blocks.contains_key(id) {
            errs.push(undefined(format!("{NODE}.{id}"), id));
        }
        for (port, r) in ins {
            let message = match split_ref(r) {
                None => format!("invalid reference `{r}`: expected `<node>.{ROWS}`"),
                Some((up, _)) if !section.contains_key(up) => {
                    format!("node `{up}` is not in `{NODE}`")
                }
                Some((up, _)) if sinks.contains(&up) => {
                    format!("node `{up}` is a sink: it has no output")
                }
                Some((up, ROWS)) => {
                    edges.add(up, id);
                    continue;
                }
                Some((up, _)) => format!("invalid reference `{r}`: expected `{up}.{ROWS}`"),
            };
            errs.push(ValidationError::new(format!("{NODE}.{id}.{port}"), message));
        }
    }
    let (_, cycles) = sort(section.keys().map(String::as_str), &edges);
    errs.extend(
        cycles
            .iter()
            .map(|c| cycle_error(NODE, c, |id| section.get(id))),
    );

    if sources.len() > 1 {
        errs.push(ValidationError::new(
            NODE,
            format!(
                "only one source is allowed, found `{}`",
                sources.join("`, `")
            ),
        ));
    }
    // No cascading errors: an unknown block may be the missing one.
    if section.keys().all(|id| blocks.contains_key(id.as_str())) {
        for (what, found) in [("source", sources), ("sink", sinks)] {
            if found.is_empty() {
                errs.push(ValidationError::new(NODE, format!("no {what}")));
            }
        }
    }
}

/// The output that a shared node carries to `inference`, by node (ADR-0024 D2).
fn steps<'a>(
    section: &'a Connections,
    ok: &BTreeMap<String, Resolved>,
    errs: &mut Vec<ValidationError>,
) -> BTreeMap<&'a str, Port> {
    let mut steps = BTreeMap::new();
    for id in section.keys() {
        let Some(node) = ok.get(id) else { continue };
        let carried: Vec<&Port> = node
            .ports
            .outputs
            .iter()
            .filter(|p| matches!(p.kind, ArtifactKind::Model | ArtifactKind::Transform))
            .collect();
        if let [port] = carried[..] {
            steps.insert(id.as_str(), port.clone());
            continue;
        }
        let names: Vec<_> = carried.iter().map(|p| format!("`{}`", p.name)).collect();
        let found = if names.is_empty() {
            "none".to_owned()
        } else {
            names.join(", ")
        };
        errs.push(ValidationError::new(
            format!("{NODE}.{id}"),
            format!("needs exactly one output of kind `model` or `transform`, found {found}"),
        ));
    }
    steps
}

/// The `(node, output)` pairs whose metrics decide the quality gate (ADR-0024 D5).
fn gate_metrics<'a>(
    steps: &BTreeMap<&str, Port>,
    nodes: &BTreeMap<String, BlockConfig>,
    ok: &'a BTreeMap<String, Resolved>,
) -> Vec<(&'a str, &'a str)> {
    let mut edges = Edges::default();
    for (id, node) in nodes {
        for (up, _) in node.r#in.values().filter_map(|r| split_ref(r)) {
            edges.add(up, id);
        }
    }
    let any_model = steps.values().any(|p| p.kind == ArtifactKind::Model);
    let judged: BTreeSet<&str> = steps
        .iter()
        .filter(|(_, p)| !any_model || p.kind == ArtifactKind::Model)
        .flat_map(|(id, _)| reach(id, &edges.fwd).into_iter().filter(move |n| n != id))
        .collect();
    let after_package = reach(NODE, &edges.fwd);
    ok.iter()
        .filter(|(id, n)| {
            matches!(n.block.spec().stage, Stage::Evaluate | Stage::Custom)
                && judged.contains(id.as_str())
                && !after_package.contains(id.as_str())
        })
        .flat_map(|(id, n)| n.ports.outputs.iter().map(move |p| (id.as_str(), p)))
        .filter(|(_, p)| p.kind == ArtifactKind::Metrics && p.name != EXPLANATION)
        .map(|(id, p)| (id, &*p.name))
        .collect()
}

/// The `with` of the automatic node; `with_of` gives the `with` of an inference-only node, which
/// is there also when it is null: only those nodes have it.
fn nodes_with<'a>(
    cfg: &'a PipelineConfig,
    section: &Connections,
    with_of: impl Fn(&str, &'a BlockConfig) -> &'a Value,
) -> Value {
    let shared = |id: &String| cfg.build.as_ref().is_some_and(|s| s.contains_key(id));
    let nodes: Map<String, Value> = section
        .iter()
        .filter_map(|(id, ins)| {
            let b = cfg.blocks.get(id)?;
            let mut node = json!({ "use": b.r#use.to_string(), "in": ins });
            if !shared(id) {
                node["with"] = with_of(id, b).clone();
            }
            Some((id.clone(), node))
        })
        .collect();
    json!({ "nodes": nodes })
}

/// Adds the automatic node, whose inputs come from the other nodes of `out`.
fn add_node(
    cfg: &PipelineConfig,
    section: &Connections,
    defs: &Definitions<'_>,
    registry: &BlockRegistry,
    out: &mut Expanded,
    errs: &mut Vec<ValidationError>,
) -> Result<(), Error> {
    let steps = steps(section, &out.ok, errs);
    let mut ports = ResolvedPorts::default();
    let mut r#in = BTreeMap::new();
    for (id, output) in &steps {
        let name = format!("step.{id}");
        r#in.insert(name.clone(), format!("{id}.{}", output.name));
        ports.inputs.push(Port::new(name, output.kind));
        if output.kind != ArtifactKind::Model
            && out
                .ok
                .get(*id)
                .is_some_and(|n| n.block.spec().id.as_ref() == EXTERNAL)
            && let Some(build_in) = out.nodes.get(*id).map(|n| &n.r#in)
            && let Some(inf_in) = section.get(*id)
        {
            for port in build_in.keys().filter(|p| !inf_in.contains_key(*p)) {
                out.warnings.push(ValidationError::new(
                    format!("{NODE}.{id}.{port}"),
                    "connected only in `build`: the script will not receive it in requests",
                ));
            }
        }
    }
    for (id, output) in gate_metrics(&steps, &out.nodes, &out.ok) {
        let name = format!("metrics.{id}.{output}");
        r#in.insert(name.clone(), format!("{id}.{output}"));
        ports.inputs.push(Port::new(name, ArtifactKind::Metrics));
    }

    let r#use: BlockRef = BLOCK.parse()?;
    if let Some(block) = registry.get(&r#use) {
        // No cascading errors: `std/inference` only sees nodes that are valid by themselves.
        if defs.ok
            && section
                .keys()
                .all(|id| defs.blocks.contains_key(id.as_str()))
        {
            let with = nodes_with(cfg, section, |id, b| checked_with(cfg, id, b));
            if let Err(e) = block.validate_config(&with) {
                errs.extend(
                    block_errors(e)
                        .into_iter()
                        .map(|e| ValidationError::new(inference_path(&e.path), e.message))
                        .filter(|e| !is_unset(&defs.unset, &e.path)),
                );
            }
        }
        // The format of the package is known to the block, not to the core.
        ports.outputs.clone_from(&block.spec().outputs);
        out.ok.insert(NODE.to_owned(), Resolved { block, ports });
    } else {
        errs.push(ValidationError::new(
            NODE,
            format!("this build does not have `{BLOCK}`"),
        ));
    }
    let node = BlockConfig {
        r#use,
        r#in,
        with: nodes_with(cfg, section, |_, b| &b.with),
        cache: None,
        seed: None,
    };
    out.nodes.insert(NODE.to_owned(), node);
    Ok(())
}

#[cfg(all(test, feature = "yaml"))]
mod tests {
    use super::*;
    use crate::{BlockOutcome, BlockSpec, BoxFuture, Context, Inputs, ValidatedPipeline};

    type Check = fn(&Value) -> Vec<(String, &'static str)>;

    /// Block with the ports of its spec, whose `run` panics.
    struct Fake(BlockSpec, Check);

    impl Block for Fake {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn resolve_ports(&self, with: &Value) -> Result<ResolvedPorts, Error> {
            let mut ports = ResolvedPorts::new(self.0.inputs.clone(), self.0.outputs.clone());
            if with["model"] == true {
                ports.outputs = vec![Port::new("model", ArtifactKind::Model)];
            }
            Ok(ports)
        }
        fn validate_config(&self, with: &Value) -> Result<(), Error> {
            let errs = (self.1)(with);
            if errs.is_empty() {
                return Ok(());
            }
            Err(Error::Validation(
                errs.into_iter()
                    .map(|(p, m)| ValidationError::new(p, m))
                    .collect(),
            ))
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            panic!("validate must never run a block")
        }
    }

    /// The checks of an MQTT block: `connection.url`, `qos` and, for `pathless: true`, an error
    /// without a path.
    fn mqtt(with: &Value) -> Vec<(String, &'static str)> {
        let mut errs = Vec::new();
        if let Some(url) = with["connection"]["url"].as_str()
            && !url.starts_with("mqtt://")
        {
            errs.push(("connection.url".into(), "must start with `mqtt://`"));
        }
        if let Some(arg) = with["command"][0].as_str()
            && arg.contains('$')
        {
            errs.push(("command[0]".into(), "bad argument"));
        }
        if with["qos"].as_u64().is_some_and(|q| q > 1) {
            errs.push(("qos".into(), "must be 0 or 1"));
        }
        if with["pathless"] == true {
            errs.push((String::new(), "no idea where"));
        }
        errs
    }

    /// One rule of `std/inference` for each path it can report.
    fn inference_rules(with: &Value) -> Vec<(String, &'static str)> {
        let mut errs = Vec::new();
        let nodes = with["nodes"].as_object().unwrap();
        for (id, n) in nodes {
            if n["in"].get("nope").is_some() {
                errs.push((format!("nodes.{id}.in.nope"), "unknown port"));
            }
            let Some(with) = n.get("with") else { continue };
            if n["use"] == "t/ingest" {
                errs.push((format!("nodes.{id}"), "must also be in `build`"));
            }
            if with["topic"].as_str().is_some_and(|t| t != "ok") {
                errs.push((format!("nodes.{id}.with.topic"), "loop"));
            }
        }
        if nodes.len() == 2 {
            errs.push((String::new(), "needs one `std/sink.reply`"));
        }
        errs
    }

    fn registry(with_inference: bool) -> BlockRegistry {
        use ArtifactKind::{Blob, Dataset, Metrics, Model, Package, Transform};
        let ds = |n: &'static str| Port::new(n, Dataset);
        let step = || Port::new("step", Transform).with_format("json");
        let spec = |id, stage, ins: Vec<Port>, outs: Vec<Port>| {
            let mut s = BlockSpec::new(id, "1", stage);
            (s.inputs, s.outputs) = (ins, outs);
            s
        };
        let feat = |n: &'static str| Port::new(n, ArtifactKind::Features);
        let none: Check = |_| Vec::new();
        let mut blocks = vec![
            (
                spec("std/ingest.csv", Stage::Ingest, vec![], vec![ds("dataset")]),
                none,
            ),
            (
                spec("t/ingest", Stage::Ingest, vec![], vec![ds("dataset")]),
                none,
            ),
            (
                spec(
                    "std/validate.tabular",
                    Stage::Preprocess,
                    vec![ds("data")],
                    vec![ds("data"), step()],
                ),
                none,
            ),
            (
                spec(
                    "std/preprocess.tabular",
                    Stage::Preprocess,
                    vec![ds("data")],
                    vec![
                        feat("train"),
                        feat("test"),
                        Port::new("transform", Transform),
                    ],
                ),
                none,
            ),
            (
                spec(
                    "std/train.smartcore",
                    Stage::Train,
                    vec![feat("train")],
                    vec![Port::new("model", Model), Port::new("report", Metrics)],
                ),
                none,
            ),
            (
                spec(
                    "std/evaluate.classification",
                    Stage::Evaluate,
                    vec![Port::new("model", Model), feat("test")],
                    vec![Port::new("metrics", Metrics), ds("predictions")],
                ),
                none,
            ),
            (
                spec(
                    "std/explain.permutation",
                    Stage::Evaluate,
                    vec![Port::new("model", Model)],
                    vec![Port::new("explanation", Metrics)],
                ),
                none,
            ),
            (
                spec(
                    "std/external",
                    Stage::Custom,
                    vec![ds("a"), ds("b")],
                    vec![ds("data"), step()],
                ),
                none,
            ),
            (
                spec(
                    "std/monitor.profile",
                    Stage::Monitor,
                    vec![ds("data")],
                    vec![step()],
                ),
                none,
            ),
            // Judges the package: it can never be a gate of the package itself.
            (
                spec(
                    "t/score",
                    Stage::Evaluate,
                    vec![
                        Port::new("package", Package).with_format("dir"),
                        ds("data").optional(),
                    ],
                    vec![Port::new("metrics", Metrics), ds("data"), step()],
                ),
                none,
            ),
            (
                spec(
                    "t/judge",
                    Stage::Custom,
                    vec![ds("data")],
                    vec![Port::new("metrics", Metrics), ds("data")],
                ),
                none,
            ),
            (
                spec(
                    "t/twosteps",
                    Stage::Custom,
                    vec![],
                    vec![Port::new("model", Model), Port::new("transform", Transform)],
                ),
                none,
            ),
            (
                spec(
                    "t/blob",
                    Stage::Custom,
                    vec![],
                    vec![Port::new("out", Blob)],
                ),
                none,
            ),
            (
                spec("t/step", Stage::Custom, vec![ds("a")], vec![step()]),
                none,
            ),
            (
                spec("std/source.mqtt", Stage::Serve, vec![], vec![ds("rows")]),
                mqtt as Check,
            ),
            (
                spec("std/sink.mqtt", Stage::Serve, vec![ds("data")], vec![]),
                mqtt as Check,
            ),
        ];
        if with_inference {
            let package = Port::new("package", Package).with_format("dir");
            blocks.push((
                spec(BLOCK, Stage::Package, vec![], vec![package]),
                inference_rules as Check,
            ));
        }
        let mut reg = BlockRegistry::new();
        for (spec, check) in blocks {
            reg.register(Arc::new(Fake(spec, check))).unwrap();
        }
        reg
    }

    fn parse(src: &str) -> PipelineConfig {
        PipelineConfig::from_yaml_str(src, "t", &|n| (n == "SET").then(|| "mqtt://h".to_owned()))
            .unwrap()
    }

    fn ok(src: &str) -> ValidatedPipeline {
        parse(src).validate(&registry(true)).unwrap()
    }

    fn lines(errs: &[ValidationError]) -> Vec<String> {
        errs.iter().map(ToString::to_string).collect()
    }

    fn errors(cfg: &PipelineConfig, registry: &BlockRegistry) -> Vec<String> {
        match cfg.validate(registry) {
            Err(Error::Validation(v)) => lines(&v),
            other => panic!("expected validation errors, got {other:?}"),
        }
    }

    /// A file with these definitions added to `raw`, `prep` (shared), `in` and `out`.
    fn file(blocks: &str, sections: &str) -> String {
        format!(
            r#"
version: 1
name: p
blocks:
  raw: {{ use: std/ingest.csv }}
  prep: {{ use: std/preprocess.tabular }}
  in: {{ use: std/source.mqtt }}
  out: {{ use: std/sink.mqtt }}
{blocks}
{sections}
"#
        )
    }

    const BUILD: &str = "build: { raw: {}, prep: { data: raw.dataset } }";
    const INFERENCE: &str =
        "inference: { in: {}, prep: { data: in.rows }, out: { data: prep.rows } }";

    /// The errors of `file(blocks, sections)` are exactly at `paths`, the first with `message`.
    #[track_caller]
    fn check(blocks: &str, sections: &str, paths: &[&str], message: &str) {
        let errs = errors(&parse(&file(blocks, sections)), &registry(true));
        let found: Vec<_> = errs.iter().map(|e| e.split(": ").next().unwrap()).collect();
        assert_eq!(found, paths, "{errs:#?}");
        assert!(errs[0].contains(message), "{errs:#?}");
    }

    /// The example of ADR-0024.
    const EXAMPLE: &str = r#"
version: 1
name: churn
blocks:
  raw: { use: std/ingest.csv, with: { path: data/customers.csv } }
  mqtt:
    use: std/source.mqtt
    with:
      connection: { url: "${env:BROKER_URL}", client_id: churn-in, password_secret: MQTT_PASSWORD }
      topic: ok
  validate: { use: std/validate.tabular, with: { min_rows: 100 } }
  features: { use: std/preprocess.tabular, with: { target: churned } }
  model_a: { use: std/train.smartcore, with: { algorithm: logistic_regression } }
  model_b: { use: std/train.smartcore, with: { algorithm: decision_tree_classifier } }
  eval_a: { use: std/evaluate.classification }
  eval_b: { use: std/evaluate.classification }
  media: { use: std/external, with: { inputs: { a: dataset, b: dataset }, outputs: { data: dataset } } }
  watch: { use: std/monitor.profile }
  out:
    use: std/sink.mqtt
    with:
      connection: { url: "${env:BROKER_URL}", client_id: churn-out, password_secret: MQTT_PASSWORD }
      topic: ok
build:
  raw: {}
  validate: { data: raw.dataset }
  features: { data: validate.data }
  model_a: { train: features.train }
  model_b: { train: features.train }
  eval_a: { model: model_a.model, test: features.test }
  eval_b: { model: model_b.model, test: features.test }
  media: { a: eval_a.predictions, b: eval_b.predictions }
  watch: { data: media.data }
inference:
  mqtt: {}
  validate: { data: mqtt.rows }
  features: { data: validate.rows }
  model_a: { data: features.rows }
  model_b: { data: features.rows }
  media: { a: model_a.rows, b: model_b.rows }
  watch: { data: media.rows }
  out: { data: watch.rows }
register: { model: churn }
"#;

    #[test]
    fn the_example_of_the_adr_is_valid() {
        let p = ok(EXAMPLE);
        assert_eq!(p.nodes().len(), 10);
        let n = p.nodes().last().unwrap();
        assert_eq!((n.id.as_str(), n.block.spec().id.as_ref()), (NODE, BLOCK));
        let want = [
            ("metrics.eval_a.metrics", "eval_a.metrics"),
            ("metrics.eval_b.metrics", "eval_b.metrics"),
            ("step.features", "features.transform"),
            ("step.media", "media.step"),
            ("step.model_a", "model_a.model"),
            ("step.model_b", "model_b.model"),
            ("step.validate", "validate.step"),
            ("step.watch", "watch.step"),
        ];
        let wires: Vec<_> = n.config.r#in.iter().map(|(p, r)| (&**p, &**r)).collect();
        assert_eq!(wires, want);
        let mut ports: Vec<_> = n.ports.inputs.iter().map(|p| &*p.name).collect();
        ports.sort_unstable();
        assert_eq!(ports, want.map(|(p, _)| p));
        assert!(n.ports.inputs.iter().all(|p| p.required));
        assert_eq!(n.ports.outputs.len(), 1);
        assert_eq!(n.ports.outputs[0].name, "package");

        let nodes = &n.config.with["nodes"];
        assert_eq!(nodes.as_object().unwrap().len(), 8);
        assert_eq!(
            nodes["media"],
            json!({ "use": "std/external", "in": { "a": "model_a.rows", "b": "model_b.rows" } })
        );
        assert_eq!(
            nodes["mqtt"]["with"]["connection"]["url"],
            "${env:BROKER_URL}"
        );
        assert_eq!(
            lines(p.warnings()),
            [
                "blocks.mqtt.with.connection.url: BROKER_URL is not set, checked when the server starts",
                "blocks.out.with.connection.url: BROKER_URL is not set, checked when the server starts",
            ]
        );
    }

    #[test]
    fn build_only_and_inference_only_files() {
        let p = ok(&file("", BUILD));
        let ids: Vec<_> = p.nodes().iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, ["raw", "prep"]);
        assert_eq!(p.nodes()[1].config.r#in["data"], "raw.dataset");
        assert_eq!(
            lines(p.warnings()),
            ["in", "out"]
                .map(|id| format!("blocks.{id}: defined but not used in `build` or `inference`"))
        );
        let src = file(
            "  own: { use: std/external }",
            "inference: { in: {}, own: { data: in.rows }, out: { data: own.rows } }",
        );
        let p = ok(&src);
        assert_eq!(p.nodes().len(), 1);
        assert!(p.nodes()[0].config.r#in.is_empty());
        // Without `with`, null: the key still says that the node is only in `inference`.
        let nodes = &p.nodes()[0].config.with["nodes"];
        assert_eq!(nodes["own"].get("with"), Some(&Value::Null));
    }

    #[test]
    fn metrics_follow_the_models_of_inference() {
        // `eval_c` judges a model that is not in `inference`; `why` is an explanation; `judge` is
        // a custom block; `score` reads the package and `after` depends on it only through
        // `score`, so they are not gates and there is no cycle.
        let src = file(
            "
  m: { use: std/train.smartcore }
  c: { use: std/train.smartcore }
  eval_m: { use: std/evaluate.classification }
  eval_c: { use: std/evaluate.classification }
  why: { use: std/explain.permutation }
  judge: { use: t/judge }
  score: { use: t/score }
  after: { use: t/judge }",
            "
build:
  raw: {}
  prep: { data: raw.dataset }
  m: { train: prep.train }
  c: { train: prep.train }
  eval_m: { model: m.model, test: prep.test }
  eval_c: { model: c.model, test: prep.test }
  why: { model: m.model }
  judge: { data: eval_m.predictions }
  score: { package: inference.package, data: eval_m.predictions }
  after: { data: score.data }
inference: { in: {}, prep: { data: in.rows }, m: { data: prep.rows }, out: { data: m.rows } }",
        );
        let metrics = |src: &str| {
            let p = ok(src);
            let n = p.nodes().iter().find(|n| n.id == NODE).unwrap();
            let ports = n.config.r#in.keys().filter(|p| p.starts_with("metrics."));
            ports.cloned().collect::<Vec<_>>()
        };
        assert_eq!(
            metrics(&src),
            ["metrics.eval_m.metrics", "metrics.judge.metrics"]
        );
        // Without a model in `inference`, any shared node counts.
        let src = src.replace(
            "m: { data: prep.rows }, out: { data: m.rows }",
            "out: { data: prep.rows }",
        );
        assert_eq!(
            metrics(&src),
            [
                "metrics.eval_c.metrics",
                "metrics.eval_m.metrics",
                "metrics.judge.metrics"
            ]
        );
    }

    #[test]
    fn a_secret_variable_of_an_unused_block_is_a_warning() {
        let p = ok(&file(
            "  u: { use: std/source.mqtt, with: { url: \"${env:MALLOPS_SECRET_X}\" } }",
            &format!("{BUILD}\n{INFERENCE}"),
        ));
        assert_eq!(
            lines(p.warnings()),
            [
                "blocks.u: defined but not used in `build` or `inference`",
                "blocks.u.with.url: MALLOPS_SECRET_X is a secret and is not read",
            ]
        );
    }

    #[test]
    fn errors_on_unset_fields_are_left_to_the_server() {
        let with = |with: &str| {
            file(
                &format!("  src: {{ use: std/source.mqtt, with: {with} }}"),
                &format!(
                    "{BUILD}\n{}",
                    INFERENCE
                        .replace("in:", "src:")
                        .replace("in.rows", "src.rows")
                ),
            )
        };
        // Set: the resolved value is checked, the literal one goes in the package.
        let p = ok(&with(r#"{ connection: { url: "${env:SET}" } }"#));
        let nodes = &p.nodes().last().unwrap().config.with["nodes"];
        assert_eq!(nodes["src"]["with"]["connection"]["url"], "${env:SET}");
        assert_eq!(p.warnings().len(), 1, "only the unused `in`");

        let unset = r#"connection: { url: "${env:UNSET}" }, command: ["${env:UNSET}"]"#;
        assert_eq!(ok(&with(&format!("{{ {unset} }}"))).warnings().len(), 3);
        for (extra, want) in [
            ("qos: 5", "blocks.src.with.qos: must be 0 or 1"),
            ("pathless: true", "blocks.src.with: no idea where"),
        ] {
            let cfg = parse(&with(&format!("{{ {unset}, {extra} }}")));
            assert_eq!(errors(&cfg, &registry(true)), [want]);
        }
        // `std/inference` too: `topic` is not `ok`, but it is not set.
        ok(&with(r#"{ topic: "${env:UNSET}" }"#));
        // Without the parser there is no resolved copy: the literal text is checked.
        let mut cfg = parse(&with(&format!("{{ {unset}, qos: 5 }}")));
        cfg.resolved_with.clear();
        assert_eq!(
            errors(&cfg, &registry(true)),
            ["blocks.src.with.qos: must be 0 or 1"]
        );
    }

    #[test]
    fn unused_blocks_are_checked_unless_a_variable_is_unset() {
        let src = |with: &str| {
            file(
                &format!("  x: {{ use: std/sink.mqtt, with: {with} }}"),
                BUILD,
            )
        };
        let cfg = parse(&src("{ qos: 5 }"));
        assert_eq!(
            errors(&cfg, &registry(true)),
            ["blocks.x.with.qos: must be 0 or 1"]
        );
        let p = ok(&src(r#"{ qos: 5, connection: { url: "${env:UNSET}" } }"#));
        assert_eq!(
            lines(p.warnings())[2..],
            [
                "blocks.x: defined but not used in `build` or `inference`",
                "blocks.x.with.connection.url: UNSET is not set",
            ]
        );
    }

    #[test]
    fn only_version_1_is_accepted() {
        for sections in ["", BUILD, INFERENCE] {
            let mut cfg = parse(&file("", sections));
            cfg.version = 2;
            assert_eq!(
                errors(&cfg, &registry(true)),
                ["version: unsupported version 2 (expected 1)"]
            );
        }
    }

    #[test]
    fn in_and_serve_are_refused_with_a_section() {
        let x = "  x: { use: std/preprocess.tabular, in: { data: raw.dataset } }";
        for sections in [BUILD, "build: {}", INFERENCE, "inference: {}"] {
            let serve = format!("{sections}\nserve: {{ package: x.package }}");
            let errs = errors(&parse(&file(x, &serve)), &registry(true));
            for expected in [
                "serve: cannot be used with `build` or `inference`: put the source",
                "blocks.x.in: connections go in `build.x`",
            ] {
                assert!(errs.iter().any(|e| e.starts_with(expected)), "{errs:#?}");
            }
        }
    }

    // From here, one test for each row **C** of the table of ADR-0024 D18.

    #[test]
    fn nothing_to_run() {
        check("", "build: {}", &["build"], "nothing to run");
    }

    #[test]
    fn std_inference_cannot_be_used_directly() {
        let block = "  x: { use: std/inference }";
        check(block, BUILD, &["blocks.x.use"], "directly");
    }

    #[test]
    fn the_id_inference_is_reserved_with_the_section() {
        let block = "  inference: { use: t/ingest }";
        let build = BUILD.replace("raw: {},", "raw: {}, inference: {},");
        check(
            block,
            &format!("{build}\n{INFERENCE}"),
            &["build.inference", "blocks.inference"],
            "reserved",
        );
        assert_eq!(ok(&file(block, &build)).nodes().len(), 3);
        // Nothing else is said about the reserved definition.
        check(
            "  inference: { use: std/missing, in: { a: b.c } }",
            &format!("{build}\n{INFERENCE}"),
            &["build.inference", "blocks.inference", "blocks.inference.in"],
            "reserved",
        );
    }

    #[test]
    fn cache_and_seed_have_no_effect_in_inference() {
        let src = file("", &format!("{BUILD}\n{INFERENCE}"))
            .replace(
                "std/source.mqtt }",
                "std/source.mqtt, cache: true, seed: 1 }",
            )
            .replace(
                "preprocess.tabular }",
                "preprocess.tabular, cache: false, seed: 1 }",
            );
        let errs = errors(&parse(&src), &registry(true));
        assert_eq!(errs.len(), 2, "{errs:?}");
        assert!(errs[0].starts_with("blocks.in.cache: has no effect"));
        assert!(errs[1].starts_with("blocks.in.seed: has no effect"));
    }

    #[test]
    fn configuration_of_an_inference_only_block() {
        let src = file("", &format!("{BUILD}\n{INFERENCE}"))
            .replace("std/sink.mqtt }", "std/sink.mqtt, with: { qos: 2 } }");
        assert_eq!(
            errors(&parse(&src), &registry(true)),
            ["blocks.out.with.qos: must be 0 or 1"]
        );
    }

    #[test]
    fn secrets_as_variables_are_refused_in_inference() {
        let with = r#"with: { list: ["${env:Mallops_Secret_X}"] }"#;
        let src = file("", &format!("{BUILD}\n{INFERENCE}"))
            .replace("std/sink.mqtt }", &format!("std/sink.mqtt, {with} }}"));
        let errs = errors(&parse(&src), &registry(true));
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(
            errs[0].starts_with("blocks.out.with.list.0: `${env:Mallops_Secret_X}` is a secret"),
            "{errs:?}"
        );
    }

    #[test]
    fn undefined_blocks_in_both_sections() {
        // References to them are not reported again, nor is `ghost2` a missing source or sink.
        check(
            "",
            "
build: { ghost: {}, prep: { data: ghost.dataset } }
inference: { ghost2: {}, prep: { data: ghost2.rows } }",
            &["build.ghost", "inference.ghost2"],
            "not defined in `blocks`",
        );
    }

    #[test]
    fn sources_and_sinks_belong_in_inference() {
        for (id, ins) in [("in", "{}"), ("out", "{ data: raw.dataset }")] {
            let build = format!("build: {{ raw: {{}}, {id}: {ins} }}");
            check(
                "",
                &build,
                &[&format!("build.{id}")],
                "belongs in `inference`",
            );
        }
    }

    #[test]
    fn connections_of_build() {
        for (prep, port, message) in [
            ("{ data: raw.dataset, x: raw.dataset }", "x", "not declared"),
            ("{}", "data", "required input is not connected"),
            ("{ data: b.out }", "data", "kind mismatch"),
            ("{ data: ghost.x }", "data", "unknown upstream node `ghost`"),
            ("{ data: raw.x }", "data", "unknown output port `x`"),
            ("{ data: raw }", "data", "invalid reference"),
            ("{ data: prep.train }", "data", "kind mismatch"),
        ] {
            let path = format!("build.prep.{port}");
            let mut paths = vec![path.as_str()];
            if prep.contains("prep.train") {
                paths.push(&path); // the cycle
            }
            let build = format!("build: {{ raw: {{}}, b: {{}}, prep: {prep} }}");
            check("  b: { use: t/blob }", &build, &paths, message);
        }
    }

    #[test]
    fn a_cycle_through_the_automatic_node_is_reported_where_the_user_wrote_it() {
        // `inference` needs the step of `s`, which needs the package.
        let sections = "
build: { s: { package: inference.package } }
inference: { in: {}, s: { data: in.rows }, out: { data: s.rows } }";
        check(
            "  s: { use: t/score }",
            sections,
            &["build.s.package"],
            "`inference`, `s`",
        );
    }

    #[test]
    fn a_shared_node_carries_exactly_one_step() {
        for (block, found) in [("t/blob", "none"), ("t/twosteps", "`model`, `transform`")] {
            check(
                &format!("  s: {{ use: {block} }}"),
                "build: { s: {} }\ninference: { in: {}, s: { data: in.rows }, out: { data: s.rows } }",
                &["inference.s"],
                found,
            );
        }
    }

    #[test]
    fn connections_of_inference() {
        for (data, message) in [
            ("in", "invalid reference"),
            ("in.dataset", "expected `in.rows`"),
            ("raw.rows", "node `raw` is not in `inference`"),
            ("out.rows", "is a sink"),
            ("prep.rows", "depends on itself"),
        ] {
            let inference = INFERENCE.replace("in.rows", data);
            check(
                "",
                &format!("{BUILD}\n{inference}"),
                &["inference.prep.data"],
                message,
            );
        }
        check(
            "  p2: { use: std/preprocess.tabular }",
            "
build: { raw: {}, prep: { data: raw.dataset }, p2: { data: raw.dataset } }
inference: { in: {}, prep: { data: p2.rows }, p2: { data: prep.rows }, out: { data: p2.rows } }",
            &["inference.p2.data"],
            "cycle between nodes `p2`, `prep`",
        );
    }

    #[test]
    fn one_source_and_at_least_one_sink() {
        for (section, message) in [
            (
                "prep: { data: v.rows }, v: {}, out: { data: prep.rows }",
                "no source",
            ),
            (
                "in: {}, in2: {}, prep: { data: in.rows }, out: { data: prep.rows }",
                "found `in`, `in2`",
            ),
            (
                "in: {}, prep: { data: in.rows }, v: { data: prep.rows }",
                "no sink",
            ),
        ] {
            check(
                "  in2: { use: std/source.mqtt }\n  v: { use: std/validate.tabular }",
                &format!(
                    "build: {{ raw: {{}}, prep: {{ data: v.data }}, v: {{ data: raw.dataset }} }}
inference: {{ {section} }}"
                ),
                &["inference"],
                message,
            );
        }
    }

    #[test]
    fn a_build_without_std_inference_says_so() {
        let cfg = parse(&file("", &format!("{BUILD}\n{INFERENCE}")));
        assert_eq!(
            errors(&cfg, &registry(false)),
            ["inference: this build does not have `std/inference`"]
        );
        // A node that uses the package is not reported too.
        let sections =
            "build: { raw: {}, prep: { data: raw.dataset }, s: { package: inference.package } }";
        let cfg = parse(&file(
            "  s: { use: t/score }",
            &format!("{sections}\n{INFERENCE}"),
        ));
        assert_eq!(errors(&cfg, &registry(false)).len(), 1);
    }

    #[test]
    fn register_needs_inference() {
        let register = "register: { model: churn }";
        check(
            "",
            &format!("{BUILD}\n{register}"),
            &["register"],
            "needs the section `inference`",
        );
        ok(&file("", &format!("{BUILD}\n{INFERENCE}\n{register}")));
    }

    /// The rows **I** of the table: the rules are of `std/inference`, the paths of the core.
    #[test]
    fn errors_of_std_inference_get_the_paths_of_the_file() {
        check(
            "  lone: { use: t/ingest }",
            &format!(
                "{BUILD}\n{}",
                INFERENCE.replace(
                    "prep: { data: in.rows }",
                    "prep: { nope: in.rows }, lone: { data: in.rows }"
                )
            ),
            &["inference.lone", "inference.prep.nope"],
            "must also be in `build`",
        );
        let src = file("", &format!("{BUILD}\n{INFERENCE}"))
            .replace("std/sink.mqtt }", "std/sink.mqtt, with: { topic: x } }");
        assert_eq!(
            errors(&parse(&src), &registry(true)),
            ["blocks.out.with.topic: loop"]
        );
        check(
            "",
            "inference: { in: {}, out: { data: in.rows } }",
            &["inference"],
            "needs one `std/sink.reply`",
        );
    }

    #[test]
    fn external_input_connected_only_in_build_is_a_warning() {
        let run = |extra_blocks: &str, build_node: &str, inf_node: &str| {
            let src = file(
                extra_blocks,
                &format!(
                    "build: {{ raw: {{}}, prep: {{ data: raw.dataset }}, {build_node} }}
inference: {{ in: {{}}, prep: {{ data: in.rows }}, {inf_node}, out: {{ data: ext.rows }} }}"
                ),
            );
            lines(ok(&src).warnings())
        };
        let ext = "  ext: { use: std/external }";
        let build_ext = "ext: { a: raw.dataset, b: raw.dataset }";

        // `b` is connected only in `build`: one warning.
        assert_eq!(
            run(ext, build_ext, "ext: { a: prep.rows }"),
            [
                "inference.ext.b: connected only in `build`: the script will not receive it in requests"
            ]
        );
        // Both ports connected in `inference`: no warning.
        assert!(run(ext, build_ext, "ext: { a: prep.rows, b: prep.rows }").is_empty());
        // With a `model` output, inference runs the model, not the script: no warning.
        assert!(
            run(
                "  ext: { use: std/external, with: { model: true } }",
                build_ext,
                "ext: { data: prep.rows }",
            )
            .is_empty()
        );
        // Other blocks always take `data` in `inference`: no warning even if `build` uses `a`.
        assert!(
            run(
                "  ext: { use: t/step }",
                "ext: { a: raw.dataset }",
                "ext: { data: prep.rows }",
            )
            .is_empty()
        );
    }
}
