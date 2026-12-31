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

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
#[cfg(feature = "validate")]
use std::sync::Arc;

use mallops_core::{ArtifactKind, BlockRef, Error, Manifest, RelPath, ValidationError};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

pub(crate) use block::{Inference, ServeBlock};
#[cfg(feature = "serve-http")]
pub(crate) use exec::{Call, Failure, FailureKind, Graph, Model, Row};
pub use package::InferencePackage;
#[cfg(feature = "serve-http")]
pub(crate) use package::SUMMARY;
#[cfg(all(test, feature = "serve-http"))]
pub(crate) use {
    block::fixture::{Fixture, graph as scripts},
    exec::tests::chain,
};

const SOURCE_HTTP: &str = "std/source.http";
pub(crate) const SOURCE_GRPC: &str = "std/source.grpc";
const SINK_REPLY: &str = "std/sink.reply";
const EXTERNAL_ROWS: &str = "std/external.rows";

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
        let ports =
            match (&node.with, name) {
                (None, _) if is_source(name) || is_sink(name) => {
                    errs.push(ValidationError::new(
                        at,
                        format!("`{name}` is a source or a sink: it carries nothing from `build`"),
                    ));
                    continue;
                }
                // Its ports are in `step.json`, which exists only after `build`: see `check_graph`.
                (None, EXTERNAL_ROWS) => continue,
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
                (Some(with), EXTERNAL_ROWS) => match RowsConfig::parse(with) {
                    Ok(cfg) => cfg.ports(),
                    Err(e) => {
                        errs.extend(e.into_iter().map(|e| {
                            ValidationError::new(format!("{at}.with{}", e.path), e.message)
                        }));
                        continue;
                    }
                },
                (Some(_), _) => {
                    errs.push(ValidationError::new(
                        at,
                        format!(
                            "`{name}` must also be in `build`: only `{SOURCE_HTTP}`, \
                         `{SOURCE_GRPC}`, `{SINK_REPLY}` and `{EXTERNAL_ROWS}` can be only in \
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

/// `with` of `std/external.rows` (ADR-0024 D9).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowsConfig {
    command: Vec<String>,
    #[serde(default)]
    files: Vec<String>,
    #[serde(default)]
    inputs: Option<Vec<String>>,
    #[serde(default)]
    columns: Option<ReadColumns>,
    #[serde(default)]
    schema: Vec<Column>,
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    env: Vec<String>,
    #[serde(default)]
    secrets: Vec<String>,
    #[serde(default)]
    timeout_secs: Option<u64>,
}

/// The columns a script reads: a list, or one for each input.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum ReadColumns {
    One(Vec<String>),
    ByInput(BTreeMap<String, Vec<String>>),
}

impl RowsConfig {
    /// Deserializes and checks `with`; the paths of the errors are relative to it (`.files[0]`).
    fn parse(with: &Value) -> Result<Self, Vec<ValidationError>> {
        let cfg = Self::deserialize(with)
            .map_err(|e| vec![ValidationError::new("", format!("`{EXTERNAL_ROWS}`: {e}"))])?;
        let mut errs = Vec::new();
        // A name that is only known when the server starts could not be checked, hashed or shown
        // in the summary of the package.
        for (field, v) in with.as_object().into_iter().flatten() {
            if field != "command" && !env_names(v).is_empty() {
                errs.push(ValidationError::new(
                    format!(".{field}"),
                    "`${env:...}` is allowed only in `command`",
                ));
            }
        }
        if errs.is_empty() {
            cfg.check(with, &mut errs);
        }
        if errs.is_empty() { Ok(cfg) } else { Err(errs) }
    }

    fn check(&self, with: &Value, errs: &mut Vec<ValidationError>) {
        let mut err = |path: String, message: String| {
            errs.push(ValidationError::new(path, message));
        };
        if crate::has_secret_ref(with) {
            let message = "`${secret:...}` is not resolved here, use `secrets`";
            err(String::new(), message.into());
        }

        let mut files = BTreeSet::new();
        for (i, f) in self.files.iter().enumerate() {
            match script_path(f) {
                Ok(p) => _ = files.insert(p),
                Err(e) => err(format!(".files[{i}]"), e.to_string()),
            }
        }
        if self.command.first().is_none_or(String::is_empty) {
            err(".command".into(), "needs a program".into());
        }
        for (i, arg) in self.command.iter().enumerate() {
            let vars = env_names(&json!(arg));
            for name in &vars {
                if name.to_ascii_uppercase().starts_with("MALLOPS_SECRET_") {
                    err(
                        format!(".command[{i}]"),
                        format!("`${{env:{name}}}` is a secret: name it in `secrets`"),
                    );
                }
            }
            // With a variable, the server checks it when it starts.
            if arg.starts_with("./")
                && vars.is_empty()
                && !script_path(arg).is_ok_and(|p| files.contains(&p))
            {
                err(
                    format!(".command[{i}]"),
                    format!("`{arg}` is not in `files`"),
                );
            }
        }

        if let Some(inputs) = &self.inputs {
            if inputs.len() < 2 {
                err(".inputs".into(), "needs two or more names".into());
            }
            for (i, name) in inputs.iter().enumerate() {
                if !is_port_name(name) {
                    err(
                        format!(".inputs[{i}]"),
                        format!("`{name}` must match [a-z][a-z0-9_]*"),
                    );
                } else if inputs[..i].contains(name) {
                    err(
                        format!(".inputs[{i}]"),
                        format!("`{name}` is listed more than once"),
                    );
                }
            }
            if self.schema.is_empty() {
                err(".schema".into(), "is required with `inputs`".into());
            }
        }
        match (&self.inputs, &self.columns) {
            (Some(_), Some(ReadColumns::One(_))) => err(
                ".columns".into(),
                "with `inputs` must be a map of lists, one for each input".into(),
            ),
            (None, Some(ReadColumns::ByInput(_))) => err(
                ".columns".into(),
                "must be a list: there are no `inputs`".into(),
            ),
            (Some(inputs), Some(ReadColumns::ByInput(columns))) => {
                for name in columns.keys().filter(|n| !inputs.contains(n)) {
                    err(format!(".columns.{name}"), "is not one of `inputs`".into());
                }
            }
            _ => {}
        }
        for (i, c) in self.schema.iter().enumerate() {
            if c.name.is_empty() || self.schema[..i].iter().any(|o| o.name == c.name) {
                err(
                    format!(".schema[{i}]"),
                    format!("column name `{}` is empty or repeated", c.name),
                );
            }
        }
        if self.target.as_deref() == Some("") {
            err(".target".into(), "must not be empty".into());
        }

        let mut seen = BTreeSet::new();
        for (field, names) in [("env", &self.env), ("secrets", &self.secrets)] {
            for (i, name) in names.iter().enumerate() {
                let upper = name.to_ascii_uppercase();
                let message = if !is_env_name(name) {
                    "is not a valid variable name ([A-Za-z_][A-Za-z0-9_]*)"
                } else if upper == "PATH" || upper == "SYSTEMROOT" || upper.starts_with("MALLOPS_")
                {
                    "is reserved and set by mallops"
                } else if !seen.insert(upper) {
                    "is listed more than once in `env` and `secrets`"
                } else {
                    continue;
                };
                err(format!(".{field}[{i}]"), format!("`{name}` {message}"));
            }
        }
        if self.timeout_secs == Some(0) {
            err(".timeout_secs".into(), "must be greater than 0".into());
        }
    }

    fn ports(&self) -> Vec<String> {
        self.inputs.clone().unwrap_or_else(|| vec![DATA.to_owned()])
    }

    /// The columns read from `port`, if declared.
    fn reads(&self, port: &str) -> Option<&[String]> {
        match self.columns.as_ref()? {
            ReadColumns::One(c) => Some(c),
            ReadColumns::ByInput(c) => c.get(port).map(Vec::as_slice),
        }
    }
}

// ponytail: these two repeat `external/mod.rs`, private to a feature that `package` does not have;
// one copy is enough once `std/external.rows` exists (#288).
/// `[A-Za-z_][A-Za-z0-9_]*`
fn is_env_name(name: &str) -> bool {
    !name.starts_with(|c: char| c.is_ascii_digit())
        && !name.is_empty()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// `[a-z][a-z0-9_]*`
fn is_port_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Names of every `${env:NAME}` in the strings of `v`.
fn env_names(v: &Value) -> BTreeSet<String> {
    match v {
        Value::String(s) => s
            .split("${env:")
            .skip(1)
            .filter_map(|part| Some(part.split_once('}')?.0.to_owned()))
            .collect(),
        Value::Array(a) => a.iter().flat_map(env_names).collect(),
        Value::Object(o) => o.values().flat_map(env_names).collect(),
        _ => BTreeSet::new(),
    }
}

/// An item of `files`: `./a.py` and `a.py` are the same file.
fn script_path(file: &str) -> Result<RelPath, Error> {
    RelPath::parse(file.trim_start_matches("./"))
}

/// `root/rel`, if it is a regular file reached without links.
fn regular_file(root: &Path, rel: &RelPath) -> Result<PathBuf, String> {
    let mut path = root.to_path_buf();
    let mut parts = rel.as_path().components().peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        let meta = std::fs::symlink_metadata(&path).map_err(|e| format!("{rel}: {e}"))?;
        let expected = if parts.peek().is_some() {
            meta.is_dir()
        } else {
            meta.is_file()
        };
        if !expected {
            return Err(format!("{rel}: not a regular file (links are not allowed)"));
        }
    }
    Ok(path)
}

/// `step.json` of `std/external.rows` (ADR-0024 D2).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowsStep {
    v: u32,
    config: Value,
    input_columns: BTreeMap<String, Vec<Column>>,
    output_columns: Vec<Column>,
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
    /// Profiles: the rows do not change.
    Check,
    Rows {
        config: Box<RowsConfig>,
        input_columns: BTreeMap<String, Vec<Column>>,
        output_columns: Vec<Column>,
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
            (ArtifactKind::Transform, Some("mallops-profile")) => {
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
    // ponytail: the document is read by who runs it (#290).
    regular_file(dir, &RelPath::parse(file).map_err(|e| e.to_string())?)?;
    Ok(Step::Check)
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
    let config = RowsConfig::parse(&step.config).map_err(|errs| {
        let errs: Vec<_> = errs
            .iter()
            .map(|e| format!("{STEP_FILE}: config{}: {}", e.path, e.message))
            .collect();
        errs.join("; ")
    })?;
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
            Some(Step::Rows { config, .. }) => check_ports(&at, node, &config.ports(), &mut errs),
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
                (node.r#use == EXTERNAL_ROWS)
                    .then(|| RowsConfig::parse(with).ok())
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
    use super::block::fixture::{col, graph};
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
            match RowsConfig::parse(&with) {
                Ok(_) => Vec::new(),
                Err(errs) => errs.into_iter().map(|e| e.path).collect(),
            }
        };
        let schema = [col("p", "float64")];
        for (with, expected) in [
            (json!({"command": ["sh"]}), vec![]),
            (
                json!({"command": ["sh", "./a.sh", "./${env:X}"], "files": ["a.sh"], "target": "y",
                       "timeout_secs": 5}),
                vec![],
            ),
            (
                json!({"command": ["sh"], "inputs": ["a", "b"], "schema": schema,
                       "columns": {"a": ["x"]}}),
                vec![],
            ),
            (Value::Null, vec![""]),
            (json!({"command": ["sh"], "extra": 1}), vec![""]),
            (json!({"command": ["${secret:X}"]}), vec![""]),
            (json!({"command": []}), vec![".command"]),
            (json!({"command": [""]}), vec![".command"]),
            (json!({"command": ["sh", "./a.sh"]}), vec![".command[1]"]),
            (
                json!({"command": ["${env:mallops_secret_x}"]}),
                vec![".command[0]"],
            ),
            (
                json!({"command": ["sh"], "columns": ["${env:X}"]}),
                vec![".columns"],
            ),
            (
                json!({"command": ["sh"], "inputs": ["a"], "schema": schema}),
                vec![".inputs"],
            ),
            (
                json!({"command": ["sh"], "inputs": ["a", "a", "B"], "schema": schema}),
                vec![".inputs[1]", ".inputs[2]"],
            ),
            (
                json!({"command": ["sh"], "inputs": ["a", "b"], "columns": ["x"]}),
                vec![".schema", ".columns"],
            ),
            (
                json!({"command": ["sh"], "columns": {"a": ["x"]}}),
                vec![".columns"],
            ),
            (
                json!({"command": ["sh"], "inputs": ["a", "b"], "schema": schema,
                       "columns": {"c": []}}),
                vec![".columns.c"],
            ),
            (
                json!({"command": ["sh"], "schema": [schema[0], schema[0]]}),
                vec![".schema[1]"],
            ),
            (
                json!({"command": ["sh"], "env": ["A", "1B"], "secrets": ["a", "MALLOPS_X"]}),
                vec![".env[1]", ".secrets[0]", ".secrets[1]"],
            ),
            (
                json!({"command": ["sh"], "target": "", "timeout_secs": 0}),
                vec![".target", ".timeout_secs"],
            ),
        ] {
            assert_eq!(paths(with.clone()), expected, "{with}");
        }
    }
}
