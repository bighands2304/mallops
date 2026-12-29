//! `init`, `validate`, `graph`, `blocks list`: never execute blocks or spawn processes (task 10.1).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};
use std::path::Path;

use mallops_core::{BlockSpec, Port, ValidatedPipeline};
use serde::Serialize;

use crate::GraphFormat;

const INIT_TEMPLATE: &str = "\
version: 1
name: hello

blocks:
  hello:
    use: core/noop
  world:
    use: core/noop
    in:
      in: hello.out
";

/// Writes a minimal runnable `mallops.yaml` into `dir`; fails if it already exists.
pub(crate) fn init(dir: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(dir)?;
    let path = dir.join("mallops.yaml");
    let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            anyhow::bail!("{} already exists", path.display());
        }
        Err(e) => return Err(e.into()),
    };
    file.write_all(INIT_TEMPLATE.as_bytes())?;
    println!("created {}", path.display());
    Ok(())
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct PortReport {
    name: String,
    kind: &'static str,
    required: bool,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct BlockReport {
    id: String,
    version: String,
    stage: &'static str,
    inputs: Vec<PortReport>,
    outputs: Vec<PortReport>,
    config_schema: Option<serde_json::Value>,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ValidateError {
    pub(crate) path: String,
    pub(crate) message: String,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct ValidateReport {
    pub(crate) valid: bool,
    pub(crate) errors: Vec<ValidateError>,
    /// Problems that do not make the pipeline invalid; empty for an invalid one.
    pub(crate) warnings: Vec<ValidateError>,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct NodeReport {
    id: String,
    block: String,
    inputs: Vec<PortReport>,
    outputs: Vec<PortReport>,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct EdgeEnd {
    node: String,
    port: String,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct EdgeReport {
    from: EdgeEnd,
    to: EdgeEnd,
}

#[derive(Serialize, schemars::JsonSchema)]
pub(crate) struct GraphReport {
    name: String,
    nodes: Vec<NodeReport>,
    edges: Vec<EdgeReport>,
}

fn port_reports(ports: &[Port]) -> Vec<PortReport> {
    ports
        .iter()
        .map(|p| PortReport {
            name: p.name.to_string(),
            kind: p.kind.as_str(),
            required: p.required,
        })
        .collect()
}

/// The report errors of a failed load or check: every validation error, or the whole chain.
fn validate_errors(e: &anyhow::Error) -> Vec<ValidateError> {
    match e.downcast_ref::<mallops_core::Error>() {
        Some(mallops_core::Error::Validation(errs)) => errs
            .iter()
            .map(|v| ValidateError {
                path: v.path.clone(),
                message: v.message.clone(),
            })
            .collect(),
        _ => vec![ValidateError {
            path: String::new(),
            message: crate::format_error_chain(e),
        }],
    }
}

/// The checks of `validate` on a loaded pipeline: [`crate::run::check_backends`] after the load.
pub(crate) fn checked(
    loaded: anyhow::Result<ValidatedPipeline>,
) -> Result<ValidatedPipeline, Vec<ValidateError>> {
    loaded
        .and_then(|p| {
            crate::run::check_backends(p.config())?;
            Ok(p)
        })
        .map_err(|e| validate_errors(&e))
}

/// The `validate --json` document of a check outcome.
pub(crate) fn report(res: Result<ValidatedPipeline, Vec<ValidateError>>) -> ValidateReport {
    match res {
        Ok(p) => ValidateReport {
            valid: true,
            errors: Vec::new(),
            warnings: p
                .warnings()
                .iter()
                .map(|w| ValidateError {
                    path: w.path.clone(),
                    message: w.message.clone(),
                })
                .collect(),
        },
        Err(errors) => ValidateReport {
            valid: false,
            errors,
            warnings: Vec::new(),
        },
    }
}

/// Loads and checks `file`; every failure becomes a report error.
pub(crate) fn validate_report(file: &Path) -> ValidateReport {
    report(checked(crate::load(file)))
}

/// Builds the serializable DAG of `pipeline`, nodes in topological order.
pub(crate) fn graph_report(pipeline: &ValidatedPipeline) -> GraphReport {
    let nodes = pipeline
        .nodes()
        .iter()
        .map(|n| NodeReport {
            id: n.id.clone(),
            block: n.config.r#use.to_string(),
            inputs: port_reports(&n.ports.inputs),
            outputs: port_reports(&n.ports.outputs),
        })
        .collect();
    let edges = pipeline
        .nodes()
        .iter()
        .flat_map(|node| {
            node.config.r#in.iter().filter_map(move |(port, target)| {
                let (up, up_port) = target.split_once('.')?;
                Some(EdgeReport {
                    from: EdgeEnd {
                        node: up.to_owned(),
                        port: up_port.to_owned(),
                    },
                    to: EdgeEnd {
                        node: node.id.clone(),
                        port: port.clone(),
                    },
                })
            })
        })
        .collect();
    GraphReport {
        name: pipeline.config().name.clone(),
        nodes,
        edges,
    }
}

/// Builds the serializable list of registered blocks, sorted by id.
pub(crate) fn blocks_report(specs: &[&BlockSpec]) -> Vec<BlockReport> {
    specs
        .iter()
        .map(|s| BlockReport {
            id: s.id.to_string(),
            version: s.version.to_string(),
            stage: s.stage.as_str(),
            inputs: port_reports(&s.inputs),
            outputs: port_reports(&s.outputs),
            config_schema: s.config_schema.clone(),
        })
        .collect()
}

pub(crate) fn print_json(report: &impl Serialize) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string_pretty(report)?);
    Ok(())
}

/// Parses and validates `file`; prints `ok` or returns every validation error.
/// With `json`, prints a [`ValidateReport`] instead; returns whether the pipeline is valid.
pub(crate) fn validate(file: &Path, json: bool) -> anyhow::Result<bool> {
    if json {
        let report = validate_report(file);
        print_json(&report)?;
        return Ok(report.valid);
    }
    let pipeline = crate::load(file)?;
    crate::run::check_backends(pipeline.config())?;
    for w in pipeline.warnings() {
        eprintln!("warning: {w}");
    }
    println!(
        "ok: {} ({} blocks)",
        pipeline.config().name,
        pipeline.nodes().len()
    );
    Ok(true)
}

/// Prints the validated DAG of `file` as Mermaid, DOT or JSON.
pub(crate) fn graph(file: &Path, format: GraphFormat) -> anyhow::Result<()> {
    let report = graph_report(&crate::load(file)?);
    match format {
        GraphFormat::Mermaid => print!("{}", render_mermaid(&report)),
        GraphFormat::Dot => print!("{}", render_dot(&report)),
        GraphFormat::Json => print_json(&report)?,
    }
    Ok(())
}

/// Lists registered blocks (`id`, `version`, `stage`, ports), sorted by id.
pub(crate) fn blocks_list(json: bool) -> anyhow::Result<()> {
    let reg = crate::registry()?;
    let specs = reg.list();
    if json {
        return print_json(&blocks_report(&specs));
    }
    print!("{}", format_blocks_table(&blocks_report(&specs)));
    Ok(())
}

fn escape_mermaid(s: &str) -> String {
    s.replace('"', "&quot;").replace('|', "#124;")
}

fn escape_dot(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Nodes get synthetic ids (`n0`, `n1`, …): a node named `end` or `graph` would break Mermaid.
fn render_mermaid(report: &GraphReport) -> String {
    let mut out = String::from("flowchart TD\n");
    let index: HashMap<&str, usize> = report
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.id.as_str(), i))
        .collect();
    for (i, node) in report.nodes.iter().enumerate() {
        let id = escape_mermaid(&node.id);
        let block_use = escape_mermaid(&node.block);
        let _ = writeln!(out, "  n{i}[\"{id}<br/>{block_use}\"]");
    }
    for e in &report.edges {
        let _ = writeln!(
            out,
            "  n{} -->|{}| n{}",
            index[e.from.node.as_str()],
            escape_mermaid(&e.to.port),
            index[e.to.node.as_str()]
        );
    }
    out
}

fn render_dot(report: &GraphReport) -> String {
    let mut out = String::new();
    let name = escape_dot(&report.name);
    let _ = writeln!(out, "digraph \"{name}\" {{");
    for node in &report.nodes {
        let id = escape_dot(&node.id);
        let block_use = escape_dot(&node.block);
        let _ = writeln!(out, "  \"{id}\" [label=\"{id}\\n{block_use}\"];");
    }
    for e in &report.edges {
        let _ = writeln!(
            out,
            "  \"{}\" -> \"{}\" [label=\"{}\"];",
            escape_dot(&e.from.node),
            escape_dot(&e.to.node),
            escape_dot(&e.to.port),
        );
    }
    out.push_str("}\n");
    out
}

fn format_ports(ports: &[PortReport]) -> String {
    if ports.is_empty() {
        return "-".to_owned();
    }
    ports
        .iter()
        .map(|p| {
            if p.required {
                format!("{}:{}", p.name, p.kind)
            } else {
                format!("{}?:{}", p.name, p.kind)
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn format_blocks_table(specs: &[BlockReport]) -> String {
    let mut rows: Vec<[String; 5]> = Vec::with_capacity(specs.len() + 1);
    rows.push([
        "ID".to_owned(),
        "VERSION".to_owned(),
        "STAGE".to_owned(),
        "INPUTS".to_owned(),
        "OUTPUTS".to_owned(),
    ]);
    for spec in specs {
        rows.push([
            spec.id.clone(),
            spec.version.clone(),
            spec.stage.to_owned(),
            format_ports(&spec.inputs),
            format_ports(&spec.outputs),
        ]);
    }
    let mut widths = [0usize; 4];
    for row in &rows {
        for (w, cell) in widths.iter_mut().zip(row.iter()) {
            *w = (*w).max(cell.len());
        }
    }
    let mut out = String::new();
    for row in &rows {
        for (cell, &w) in row[..4].iter().zip(&widths) {
            let _ = write!(out, "{cell:<w$}  ");
        }
        let _ = writeln!(out, "{}", row[4]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use mallops_core::{ArtifactKind, BlockRef, PipelineBuilder, Stage};

    #[test]
    fn inspect_escape_quotes_dot_and_mermaid() {
        assert_eq!(escape_dot("a\"b\\c"), "a\\\"b\\\\c");
        assert_eq!(escape_mermaid("a\"b|c"), "a&quot;b#124;c");

        let noop: BlockRef = "core/noop".parse().unwrap();
        let mut builder = PipelineBuilder::new("pipe \"quoted\"");
        builder.block("a", noop.clone());
        builder.block("b", noop).input("in", "a.out");
        let pipeline = builder.build(&crate::registry().unwrap()).unwrap();

        let dot = render_dot(&graph_report(&pipeline));
        assert!(dot.starts_with("digraph \"pipe \\\"quoted\\\"\" {\n"));
    }

    #[test]
    fn inspect_mermaid_renders_reserved_word_node_id() {
        let noop: BlockRef = "core/noop".parse().unwrap();
        let mut builder = PipelineBuilder::new("p");
        builder.block("end", noop.clone());
        builder.block("graph", noop.clone()).input("in", "end.out");
        builder.block("a-b_c", noop).input("in", "graph.out");
        let pipeline = builder.build(&crate::registry().unwrap()).unwrap();
        let m = render_mermaid(&graph_report(&pipeline));
        assert!(m.contains("n0[\"end<br/>core/noop\"]"), "{m}");
        assert!(m.contains("n1[\"graph<br/>core/noop\"]"), "{m}");
        assert!(m.contains("n2[\"a-b_c<br/>core/noop\"]"), "{m}");
        assert!(m.contains("n0 -->|in| n1"), "{m}");
        assert!(m.contains("n1 -->|in| n2"), "{m}");
    }

    #[test]
    fn inspect_format_ports_and_table() {
        assert_eq!(format_ports(&[]), "-");
        let ports = [
            Port::new("data", ArtifactKind::Dataset),
            Port::new("opt", ArtifactKind::Blob).optional(),
        ];
        assert_eq!(
            format_ports(&port_reports(&ports)),
            "data:dataset,opt?:blob"
        );

        let s1 = BlockSpec::new("core/a", "1.0.0", Stage::Ingest)
            .with_output(Port::new("out", ArtifactKind::Dataset));
        let s2 = BlockSpec::new("std/train.fast", "0.2.0", Stage::Train)
            .with_input(Port::new("train", ArtifactKind::Features))
            .with_input(Port::new("val", ArtifactKind::Features).optional())
            .with_output(Port::new("model", ArtifactKind::Model));
        let table = format_blocks_table(&blocks_report(&[&s1, &s2]));
        let expected = "\
ID              VERSION  STAGE   INPUTS                        OUTPUTS
core/a          1.0.0    ingest  -                             out:dataset
std/train.fast  0.2.0    train   train:features,val?:features  model:model
";
        assert_eq!(table, expected);
    }
}
