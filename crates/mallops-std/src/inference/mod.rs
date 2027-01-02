//! The section `inference` of the pipeline file (ADR-0024): `std/inference` packs its graph,
//! [`InferencePackage`] reads it back. The checks here are shared by the two, so a package never
//! holds a node that `mallops validate` refuses.

mod block;
mod columns;
#[cfg_attr(
    not(any(test, feature = "serve-http")),
    expect(dead_code, reason = "used by `std/predict.batch` (#293)")
)]
mod exec;
mod package;
#[cfg(feature = "external")]
#[cfg_attr(
    not(any(test, feature = "serve-http")),
    expect(dead_code, reason = "used by `std/predict.batch` (#293)")
)]
mod script;
#[cfg(any(
    feature = "serve-http",
    feature = "deploy-local",
    feature = "deploy-docker"
))]
pub(crate) mod trust;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
#[cfg(feature = "validate")]
use std::sync::Arc;

use mallops_core::{ArtifactKind, BlockRef, Error, Manifest, RelPath, ValidationError};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::external::config::{ExternalConfig, ReadColumns, env_names, script_path};
use crate::external::files::regular_file;

pub(crate) use block::{Inference, ServeBlock};
#[cfg(feature = "serve-http")]
pub(crate) use exec::{Call, Failure, FailureKind, Graph, Model, Row};
pub use package::InferencePackage;
#[cfg(any(
    feature = "serve-http",
    feature = "deploy-local",
    feature = "deploy-docker"
))]
pub(crate) use package::SUMMARY;
#[cfg(all(test, feature = "serve-http"))]
pub(crate) use {
    block::fixture::{Fixture, graph as scripts},
    exec::tests::chain,
};

pub(crate) const SOURCE_HTTP: &str = "std/source.http";
pub(crate) const SOURCE_GRPC: &str = "std/source.grpc";
const SINK_REPLY: &str = "std/sink.reply";
const EXTERNAL: &str = "std/external";

/// The input of a node with only one, and the suffix of every reference (ADR-0024 D3).
const DATA: &str = "data";
const ROWS_REF: &str = ".rows";

/// Subdirectory of the scripts of a node.
const FILES: &str = "files";

/// Column type, written as in the `io_schema` of the standard blocks.
// ponytail: `ingest::ColumnType` needs Arrow, which the feature `package` does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ColumnType {
    Bool,
    Int64,
    Float64,
    String,
    Date32,
    Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    ty: ColumnType,
}

/// A node of the graph.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    r#use: String,
    r#in: BTreeMap<String, String>,
    /// Only for the nodes that are not in `build`, also when it is null.
    #[serde(default, deserialize_with = "present")]
    with: Option<Value>,
}

type Nodes = BTreeMap<String, Node>;

/// Tells a field that is `null` from one that is absent.
fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn is_source(r#use: &str) -> bool {
    r#use.starts_with("std/source.")
}

fn is_sink(r#use: &str) -> bool {
    r#use.starts_with("std/sink.")
}

/// Node of a `<node>.rows` reference.
fn upstream(reference: &str) -> Option<&str> {
    reference.strip_suffix(ROWS_REF)
}

/// Checks each node by itself, and the pairing of source and sinks. The paths are those of the
/// `with` of `std/inference` (`nodes.<id>…`), which the core rewrites: see [`file_errors`].
fn check_nodes(nodes: &Nodes) -> Vec<ValidationError> {
    let mut errs = Vec::new();
    for (id, node) in nodes {
        let at = format!("nodes.{id}");
        let name = node.r#use.as_str();
        if let Err(e) = name.parse::<BlockRef>() {
            errs.push(ValidationError::new(at, e.to_string()));
            continue;
        }
        let ports = match (&node.with, name) {
            (None, _) if is_source(name) || is_sink(name) => {
                errs.push(ValidationError::new(
                    at,
                    format!("`{name}` is a source or a sink: it carries nothing from `build`"),
                ));
                continue;
            }
            // Its ports are in `step.json`, which exists only after `build`: see `check_graph`.
            (None, EXTERNAL) => continue,
            (None, _) => vec![DATA.to_owned()],
            (Some(with), SOURCE_HTTP | SOURCE_GRPC | SINK_REPLY) => {
                if let Err(e) = crate::package::check_config(name, with) {
                    let message = match e {
                        Error::Config(m) => m,
                        e => e.to_string(),
                    };
                    errs.push(ValidationError::new(format!("{at}.with"), message));
                }
                if name == SINK_REPLY {
                    vec![DATA.to_owned()]
                } else {
                    Vec::new()
                }
            }
            (Some(with), EXTERNAL) => match ExternalConfig::parse_inference(with) {
                Ok(cfg) => {
                    check_script_ports(
                        &format!("{at}.in"),
                        &at,
                        &format!("{at}.with.columns"),
                        node,
                        &cfg,
                        &mut errs,
                    );
                    continue;
                }
                Err(e) => {
                    errs.extend(e.into_iter().map(|e| {
                        let path = if e.path.is_empty() {
                            format!("{at}.with")
                        } else {
                            format!("{at}.with.{}", e.path)
                        };
                        ValidationError::new(path, e.message)
                    }));
                    continue;
                }
            },
            (Some(_), _) => {
                errs.push(ValidationError::new(
                    at,
                    format!(
                        "`{name}` must also be in `build`: only `{SOURCE_HTTP}`, \
                         `{SOURCE_GRPC}`, `{SINK_REPLY}` and `{EXTERNAL}` can be only in \
                         `inference`"
                    ),
                ));
                continue;
            }
        };
        check_ports(&format!("{at}.in"), node, &ports, &mut errs);
    }
    let count = |name: &str| nodes.values().filter(|n| n.r#use == name).count();
    let replies = count(SINK_REPLY);
    for source in [SOURCE_HTTP, SOURCE_GRPC] {
        if count(source) > 0 && replies != 1 {
            errs.push(ValidationError::new(
                "",
                format!("`{source}` needs exactly one `{SINK_REPLY}`, found {replies}"),
            ));
        }
    }
    errs
}

/// Reports the unknown and the missing input ports of `node`, at `<at>.<port>`.
fn check_ports(at: &str, node: &Node, ports: &[String], errs: &mut Vec<ValidationError>) {
    for port in node.r#in.keys().filter(|p| !ports.contains(p)) {
        let expected = if ports.is_empty() {
            "it has no inputs".to_owned()
        } else {
            format!("expected `{}`", ports.join("`, `"))
        };
        errs.push(ValidationError::new(
            format!("{at}.{port}"),
            format!("unknown port of `{}`: {expected}", node.r#use),
        ));
    }
    for port in ports.iter().filter(|p| !node.r#in.contains_key(*p)) {
        errs.push(ValidationError::new(
            format!("{at}.{port}"),
            format!("missing required port of `{}`", node.r#use),
        ));
    }
}

/// Reports unknown ports, no connected port, and `columns` as a list with two or more connected
/// inputs on a `std/external` script node (ADR-0024 D3, D9).
fn check_script_ports(
    at_in: &str,
    at_node: &str,
    at_columns: &str,
    node: &Node,
    cfg: &ExternalConfig,
    errs: &mut Vec<ValidationError>,
) {
    for port in node.r#in.keys().filter(|p| !cfg.inputs.contains_key(*p)) {
        let expected = if cfg.inputs.is_empty() {
            "it has no inputs".to_owned()
        } else {
            let names: Vec<_> = cfg.inputs.keys().map(String::as_str).collect();
            format!("expected `{}`", names.join("`, `"))
        };
        errs.push(ValidationError::new(
            format!("{at_in}.{port}"),
            format!("unknown port of `{}`: {expected}", node.r#use),
        ));
    }
    if node.r#in.is_empty() {
        errs.push(ValidationError::new(
            at_node,
            format!("`{}` needs at least one connected input port", node.r#use),
        ));
    }
    if node.r#in.len() >= 2 && matches!(cfg.columns, Some(ReadColumns::One(_))) {
        errs.push(ValidationError::new(
            at_columns,
            "must be a map of lists when two or more inputs are connected",
        ));
    }
}

/// The errors of [`check_nodes`] with the paths of the pipeline file.
// ponytail: same rule as the private `inference_path` of the core, which rewrites only the errors
// of `validate_config`, not those of `run` and `cache_policy`.
fn file_errors(errs: Vec<ValidationError>) -> Vec<ValidationError> {
    let path = |path: &str| {
        let Some(rest) = path.strip_prefix("nodes.") else {
            return "inference".to_owned();
        };
        let (id, field) = rest.split_once('.').unwrap_or((rest, ""));
        if let Some(port) = field.strip_prefix("in.") {
            format!("inference.{id}.{port}")
        } else if field.starts_with("with") {
            format!("blocks.{id}.{field}")
        } else {
            format!("inference.{id}")
        }
    };
    errs.into_iter()
        .map(|e| ValidationError::new(path(&e.path), e.message))
        .collect()
}

/// `step.json` of `std/external` (ADR-0024 D2).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowsStep {
    v: u32,
    config: Value,
    input_columns: BTreeMap<String, Vec<Column>>,
    output_columns: Option<Vec<Column>>,
}

/// What a shared node carries from `build`, as far as the graph needs to know it.
#[derive(Debug)]
enum Step {
    Model {
        /// The columns it reads, if declared.
        input: Option<Vec<(String, Option<ColumnType>)>>,
        /// Type of `prediction`, if declared.
        prediction: Option<ColumnType>,
    },
    /// `std/preprocess.tabular`; without the target.
    Tabular {
        input: Vec<Column>,
        output: Vec<Column>,
    },
    /// `std/validate.tabular`: the rows do not change.
    #[cfg(feature = "validate")]
    Rules(Arc<crate::validate::Rules>),
    /// `std/monitor.profile`: the rows do not change.
    Check(Box<crate::monitor::profile::Profile>),
    Rows {
        config: Box<ExternalConfig>,
        input_columns: BTreeMap<String, Vec<Column>>,
        output_columns: Option<Vec<Column>>,
    },
}

/// The step of a shared node and its flavor.
#[derive(Debug)]
struct Carried {
    flavor: Option<String>,
    step: Step,
}

type Steps = BTreeMap<String, Carried>;

impl Carried {
    /// Reads what an artifact with this `manifest`, whose payload is in `dir`, does to the rows.
    fn load(manifest: &Manifest, dir: &Path) -> Result<Self, String> {
        let flavor = manifest.flavor.clone();
        let step = match (manifest.kind, flavor.as_deref()) {
            (ArtifactKind::Model, None) => {
                return Err("the model has no `flavor`: it cannot be served".into());
            }
            (ArtifactKind::Model, Some(_)) => model_step(manifest)?,
            (ArtifactKind::Transform, None) => tabular_step(manifest, dir)?,
            (ArtifactKind::Transform, Some("mallops-rules")) => rules_step(dir)?,
            (ArtifactKind::Transform, Some(crate::PROFILE_FLAVOR)) => {
                check_step(dir, crate::PROFILE_FILE)?
            }
            (ArtifactKind::Transform, Some("mallops-rows")) => rows_step(dir)?,
            (ArtifactKind::Transform, Some(f)) => {
                return Err(format!("no step for a transform of flavor `{f}`"));
            }
            (kind, _) => return Err(format!("a {kind} artifact is not a step")),
        };
        Ok(Self { flavor, step })
    }
}

fn model_step(manifest: &Manifest) -> Result<Step, String> {
    let io = manifest.io_schema.as_ref();
    let ty = |c: &Value| ColumnType::deserialize(c.get("type")?).ok();
    let input = crate::predictor::feature_names(io)
        .map_err(|e| e.to_string())?
        .map(|names| {
            let types = io.and_then(|s| s["input"].as_array()).into_iter().flatten();
            names.into_iter().zip(types.map(ty)).collect()
        });
    // The only output column is the target, which the predictor calls `prediction`.
    let prediction = match io
        .and_then(|s| s.get("output")?.as_array())
        .map(Vec::as_slice)
    {
        Some([c]) => ty(c),
        _ => None,
    };
    Ok(Step::Model { input, prediction })
}

fn tabular_step(manifest: &Manifest, dir: &Path) -> Result<Step, String> {
    let target = target(dir)?;
    let columns = |key: &str| {
        let list = manifest.io_schema.as_ref().and_then(|s| s.get(key));
        let columns = Vec::<Column>::deserialize(list.unwrap_or(&Value::Null))
            .map_err(|e| format!("the transform has no valid `io_schema.{key}`: {e}"))?;
        Ok::<_, String>(columns.into_iter().filter(|c| c.name != target).collect())
    };
    Ok(Step::Tabular {
        input: columns("input")?,
        output: columns("output")?,
    })
}

/// The target column of the transform in `dir`: its manifest does not tell it from the others.
#[cfg(feature = "preprocess-tabular")]
fn target(dir: &Path) -> Result<String, String> {
    crate::FittedTransform::from_dir(dir)
        .map(|t| t.target().to_owned())
        .map_err(|e| e.to_string())
}

#[cfg(not(feature = "preprocess-tabular"))]
fn target(_: &Path) -> Result<String, String> {
    Err(
        "a transform without flavor needs mallops-std built with the `preprocess-tabular` feature"
            .into(),
    )
}

#[cfg(feature = "validate")]
fn rules_step(dir: &Path) -> Result<Step, String> {
    use crate::validate::{RULES_FILE, Rules};
    let file = RelPath::parse(RULES_FILE).map_err(|e| e.to_string())?;
    let rules = Rules::from_file(&regular_file(dir, &file)?)?;
    Ok(Step::Rules(Arc::new(rules)))
}

#[cfg(not(feature = "validate"))]
fn rules_step(_: &Path) -> Result<Step, String> {
    Err("validation rules need mallops-std built with the `validate` feature".into())
}

fn check_step(dir: &Path, file: &str) -> Result<Step, String> {
    let path = regular_file(dir, &RelPath::parse(file).map_err(|e| e.to_string())?)?;
    let bytes = std::fs::read(&path).map_err(|e| format!("{file}: {e}"))?;
    let profile: crate::monitor::profile::Profile =
        serde_json::from_slice(&bytes).map_err(|e| format!("{file}: {e}"))?;
    profile.validate().map_err(|e| format!("{file}: {e}"))?;
    Ok(Step::Check(Box::new(profile)))
}

fn rows_step(dir: &Path) -> Result<Step, String> {
    const STEP_FILE: &str = "step.json";
    let bytes = std::fs::read(dir.join(STEP_FILE)).map_err(|e| format!("{STEP_FILE}: {e}"))?;
    let step: RowsStep = serde_json::from_slice(&bytes).map_err(|e| format!("{STEP_FILE}: {e}"))?;
    if step.v != 1 {
        return Err(format!("{STEP_FILE}: unsupported version {}", step.v));
    }
    // `mallops run` has resolved them: one left here would not be in the summary.
    if !env_names(&step.config).is_empty() {
        return Err(format!("{STEP_FILE}: `${{env:...}}` is not resolved"));
    }
    let config = ExternalConfig::parse(&step.config).map_err(|errs| {
        let errs: Vec<_> = errs
            .iter()
            .map(|e| {
                let dot = if e.path.is_empty() { "" } else { "." };
                format!("{STEP_FILE}: config{dot}{}: {}", e.path, e.message)
            })
            .collect();
        errs.join("; ")
    })?;
    if config.files.is_empty() {
        return Err(format!("{STEP_FILE}: config.files must not be empty"));
    }
    if let Some(target) = config.target.as_deref() {
        for (port, cols) in &step.input_columns {
            if cols.iter().any(|c| c.name == target) {
                return Err(format!(
                    "{STEP_FILE}: `input_columns.{port}` must not contain target `{target}`"
                ));
            }
        }
        if let Some(cols) = &step.output_columns
            && cols.iter().any(|c| c.name == target)
        {
            return Err(format!(
                "{STEP_FILE}: `output_columns` must not contain target `{target}`"
            ));
        }
    }
    for f in &config.files {
        let rel = script_path(f).map_err(|e| e.to_string())?;
        regular_file(&dir.join(FILES), &rel)?;
    }
    Ok(Step::Rows {
        config: Box::new(config),
        input_columns: step.input_columns,
        output_columns: step.output_columns,
    })
}

/// Checks the ports that only the steps know, the ids, the references, the source and the cycles;
/// returns the nodes in topological order.
///
/// The core checks all but the ports in a pipeline file; a package may come from anywhere.
fn check_graph<'a>(nodes: &'a Nodes, steps: &Steps) -> Result<Vec<&'a str>, Vec<ValidationError>> {
    let mut errs = Vec::new();
    for (id, node) in nodes {
        let at = format!("inference.{id}");
        if id.is_empty()
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            errs.push(ValidationError::new(at.clone(), "invalid node id"));
        }
        if id == "inference" {
            let message = "the id `inference` is reserved";
            errs.push(ValidationError::new(at.clone(), message));
        }
        match steps.get(id).map(|c| &c.step) {
            Some(Step::Rows {
                config,
                input_columns,
                ..
            }) => {
                check_script_ports(
                    &at,
                    &at,
                    &format!("blocks.{id}.with.columns"),
                    node,
                    config,
                    &mut errs,
                );
                // When `build` had multiple inputs and `columns` is a list, the block could not
                // know which port would be connected in `inference` (ADR-0024 D4).
                if config.inputs.len() > 1
                    && node.r#in.len() == 1
                    && let Some(ReadColumns::One(cols)) = &config.columns
                    && let Some(port) = node.r#in.keys().next()
                    && let Some(seen) = input_columns.get(port)
                {
                    for col in cols {
                        if !seen.iter().any(|c| c.name == *col) {
                            errs.push(ValidationError::new(
                                format!("blocks.{id}.with.columns"),
                                format!("column `{col}` is not in input `{port}` from `build`"),
                            ));
                        }
                    }
                }
            }
            Some(_) => check_ports(&at, node, &[DATA.to_owned()], &mut errs),
            None => {}
        }
        for (port, r) in &node.r#in {
            if !upstream(r)
                .and_then(|up| nodes.get(up))
                .is_some_and(|up| !is_sink(&up.r#use))
            {
                errs.push(ValidationError::new(
                    format!("{at}.{port}"),
                    format!("invalid reference `{r}`"),
                ));
            }
        }
    }
    let sources = nodes.values().filter(|n| is_source(&n.r#use)).count();
    if sources != 1 {
        errs.push(ValidationError::new(
            "inference",
            format!("needs exactly one source, found {sources}"),
        ));
    }
    if !errs.is_empty() {
        return Err(errs);
    }

    let mut order: Vec<&str> = Vec::new();
    // ponytail: quadratic scan, a graph has a handful of nodes.
    while let Some(id) = nodes.iter().find_map(|(id, n)| {
        let ready = !order.contains(&id.as_str())
            && n.r#in
                .values()
                .all(|r| upstream(r).is_some_and(|up| order.contains(&up)));
        ready.then_some(id.as_str())
    }) {
        order.push(id);
    }
    if order.len() < nodes.len() {
        return Err(vec![ValidationError::new("inference", "cycle")]);
    }
    Ok(order)
}

/// `metadata.inference` of the package: what deploy, signing and the API must know without
/// downloading it (ADR-0024 D6).
fn summary(nodes: &Nodes, steps: &Steps) -> Value {
    let uses = |pred: fn(&str) -> bool| -> BTreeSet<&str> {
        let uses = nodes.values().map(|n| n.r#use.as_str());
        uses.filter(|u| pred(u)).collect()
    };
    let (mut code, mut env, mut secrets) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for (id, node) in nodes {
        let script = match (&node.with, steps.get(id).map(|c| &c.step)) {
            (_, Some(Step::Rows { config, .. })) => Some((**config).clone()),
            (Some(with), _) => {
                env.extend(env_names(with));
                (node.r#use == EXTERNAL)
                    .then(|| ExternalConfig::parse_inference(with).ok())
                    .flatten()
            }
            _ => None,
        };
        if let Some(script) = script {
            code.insert(id);
            env.extend(script.env);
            secrets.extend(script.secrets);
        }
    }
    let flavors: BTreeSet<_> = steps.values().filter_map(|c| c.flavor.as_ref()).collect();
    json!({
        "source": uses(is_source).first(),
        "sinks": uses(is_sink),
        "flavors": flavors,
        "code": code,
        "env": env,
        "secrets": secrets,
        // Of the MQTT nodes (#291).
        "connections": [],
        "tls_files": [],
    })
}

#[cfg(test)]
mod tests {
    use super::block::fixture::graph;
    use super::*;

    fn check(with: Value) -> Vec<(String, String)> {
        let errs = block::parse(&with).err().unwrap_or_default();
        errs.into_iter().map(|e| (e.path, e.message)).collect()
    }

    #[test]
    fn nodes_are_checked_all_together() {
        assert_eq!(check(graph()), []);
        let mut g = graph();
        g["nodes"]["http"]["in"] = json!({"data": "out.rows"});
        g["nodes"]["http"]["with"] = json!({"port": 80});
        g["nodes"]["model_a"]["in"] = json!({"train": "clean.rows"});
        g["nodes"]["model_b"]["with"] = Value::Null;
        g["nodes"]["clean"]["with"]["env"] = json!(["PATH"]);
        g["nodes"].as_object_mut().unwrap().remove("out");
        let errs = check(g);
        let paths: Vec<_> = errs.iter().map(|e| &*e.0).collect();
        assert_eq!(
            paths,
            [
                "nodes.clean.with.env[0]",
                "nodes.http.with",
                "nodes.http.in.data",
                "nodes.model_a.in.train",
                "nodes.model_a.in.data",
                "nodes.model_b",
                "",
            ],
            "{errs:?}"
        );
        assert!(errs[6].1.contains("found 0"), "{errs:?}");
    }

    #[test]
    fn inference_only_external_ports_and_columns() {
        // Unknown port.
        let mut g = graph();
        g["nodes"]["clean"]["in"] = json!({"nope": "http.rows"});
        assert_eq!(
            check(g).iter().map(|(p, _)| &**p).collect::<Vec<_>>(),
            ["nodes.clean.in.nope"]
        );

        // No connected input port.
        let mut g = graph();
        g["nodes"]["clean"]["in"] = json!({});
        let errs = check(g);
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].0, "nodes.clean");
        assert!(errs[0].1.contains("at least one"), "{errs:?}");

        // Subset of `inputs` connected is allowed, even with `columns` as a list.
        let mut g = graph();
        g["nodes"]["clean"]["with"]["inputs"] = json!({"a": "dataset", "b": "dataset"});
        g["nodes"]["clean"]["in"] = json!({"a": "http.rows"});
        assert_eq!(check(g.clone()), []);

        // Two or more connected inputs with `columns` as a list is an error.
        g["nodes"]["clean"]["in"] = json!({"a": "http.rows", "b": "http.rows"});
        let errs = check(g);
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].0, "nodes.clean.with.columns");
        assert!(errs[0].1.contains("map of lists"), "{errs:?}");
    }

    #[test]
    fn a_grpc_source_has_the_rules_of_http() {
        for source in [SOURCE_HTTP, SOURCE_GRPC] {
            let mut g = graph();
            g["nodes"]["http"]["use"] = json!(source);
            assert_eq!(check(g.clone()), []);

            let mut with = g.clone();
            with["nodes"]["http"]["with"] = json!({"port": 80});
            let errs = check(with);
            assert_eq!(errs.len(), 1, "{errs:?}");
            assert_eq!(errs[0].0, "nodes.http.with");
            assert!(errs[0].1.contains(source), "{errs:?}");

            g["nodes"]["out2"] = g["nodes"]["out"].clone();
            let message = format!("`{source}` needs exactly one `std/sink.reply`, found 2");
            assert_eq!(check(g), [(String::new(), message)]);
        }

        let mut g = graph();
        g["nodes"]["http"]["use"] = json!("std/source.mqtt");
        let errs = check(g);
        assert!(errs[0].1.contains("`std/source.grpc`"), "{errs:?}");
    }

    #[test]
    fn script_configuration() {
        let paths = |with: Value| -> Vec<String> {
            match ExternalConfig::parse_inference(&with) {
                Ok(_) => Vec::new(),
                Err(errs) => errs.into_iter().map(|e| e.path).collect(),
            }
        };
        let base = |extra: Value| {
            let mut cfg = json!({
                "command": ["sh", "./a.sh"],
                "files": ["a.sh"],
                "inputs": {"data": "dataset"},
                "outputs": {},
            });
            cfg.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            cfg
        };
        for (with, expected) in [
            (base(json!({})), vec![]),
            (
                base(json!({
                    "command": ["sh", "./a.sh", "./${env:X}"],
                    "target": "y",
                    "request_timeout_secs": 5,
                })),
                vec![],
            ),
            (
                base(json!({
                    "inputs": {"a": "dataset", "b": "dataset"},
                    "columns": {"a": ["x"]},
                })),
                vec![],
            ),
            (Value::Null, vec![""]),
            (base(json!({"extra": 1})), vec![""]),
            (base(json!({"command": ["${secret:X}"]})), vec!["command"]),
            (base(json!({"command": []})), vec!["command"]),
            (base(json!({"command": [""]})), vec!["command[0]"]),
            (
                base(json!({"command": ["sh", "./b.sh"]})),
                vec!["command[1]"],
            ),
            (
                base(json!({"command": ["${env:mallops_secret_x}"]})),
                vec!["command[0]"],
            ),
            (base(json!({"columns": ["${env:X}"]})), vec!["columns"]),
            (
                base(json!({"files": [], "outputs": {"d": "dataset"}})),
                vec!["files", "outputs"],
            ),
            (
                base(json!({"inputs": {"a": "dataset", "B": "dataset"}})),
                vec!["inputs.B"],
            ),
            (
                base(json!({
                    "inputs": {"a": "dataset", "b": "dataset"},
                    "columns": {"c": []},
                })),
                vec!["columns.c"],
            ),
            (
                base(json!({"env": ["A", "1B"], "secrets": ["a", "MALLOPS_X"]})),
                vec!["env[1]", "secrets[0]", "secrets[1]"],
            ),
            (
                base(json!({"target": "", "request_timeout_secs": 0})),
                vec!["request_timeout_secs", "target"],
            ),
        ] {
            assert_eq!(paths(with.clone()), expected, "{with}");
        }
    }
}
