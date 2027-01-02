//! The columns that travel between the nodes (ADR-0024 D4): refuses a graph where a node needs a
//! column that cannot arrive, and derives the `io_schema` of the package.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use mallops_core::ValidationError;
use serde::{Deserialize, Serialize};

use super::{Column, ColumnType, EXTERNAL, Node, Nodes, Step, Steps, is_sink, upstream};
use crate::external::config::ExternalConfig;

/// What a model may answer besides `prediction`: its manifest does not say.
const MODEL_EXTRAS: [&str; 3] = ["probability", "probabilities", "scores"];

/// `io_schema` of the package; a list is empty if it is not known.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IoSchema {
    pub(super) input: Vec<Column>,
    pub(super) output: Vec<Column>,
}

/// Where a column's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// Created or transformed by a node in the graph.
    Made,
    /// Passed through unchanged from the request (source).
    Source,
    /// Passed through from a node whose output was unknown.
    Unknown,
}

#[derive(Debug, Clone, PartialEq)]
struct Info {
    ty: Option<ColumnType>,
    origin: Origin,
}

/// The rows that leave a node.
#[derive(Debug, Clone, Default, PartialEq)]
struct Rows {
    columns: BTreeMap<String, Info>,
    /// Columns that may be there: needing one is checked on the request.
    maybe: BTreeSet<String>,
    /// Any other column of the request may be there (source, and rules/profile after it).
    open: bool,
    /// Output columns are not known (inference-only script, or shared script with
    /// `output_columns: null`): a column needed downstream is accepted, is not added to
    /// `io_schema.input`, and makes `io_schema.input` unknown (`[]`).
    unknown: bool,
}

impl Rows {
    fn made(columns: &[Column]) -> Self {
        let mut rows = Self::default();
        for c in columns {
            rows.columns.insert(
                c.name.clone(),
                Info {
                    ty: Some(c.ty),
                    origin: Origin::Made,
                },
            );
        }
        rows
    }

    fn unknown() -> Self {
        Self {
            unknown: true,
            ..Self::default()
        }
    }

    /// What a shared script with one connected input answers: a column in `output_columns` is
    /// passed on only if `input_columns` of that port has the same name AND type; otherwise the
    /// script makes it and it is always present.
    fn after_script(&self, input_columns: &[Column], output_columns: &[Column]) -> Self {
        let mut out = Self::default();
        for c in output_columns {
            let passed_on = input_columns
                .iter()
                .any(|i| i.name == c.name && i.ty == c.ty);
            if !passed_on {
                out.columns.insert(
                    c.name.clone(),
                    Info {
                        ty: Some(c.ty),
                        origin: Origin::Made,
                    },
                );
                continue;
            }
            let origin = match self.columns.get(&c.name) {
                Some(info) => info.origin,
                None if self.unknown => Origin::Unknown,
                None if self.open => Origin::Source,
                None if self.maybe.contains(&c.name) => {
                    out.maybe.insert(c.name.clone());
                    continue;
                }
                None => continue,
            };
            out.columns.insert(
                c.name.clone(),
                Info {
                    ty: Some(c.ty),
                    origin,
                },
            );
        }
        out
    }

    fn has_source_columns(&self) -> bool {
        self.open || self.unknown || self.columns.values().any(|c| c.origin != Origin::Made)
    }
}

/// The columns of the request that the nodes need.
#[derive(Default)]
struct Needed {
    columns: BTreeMap<String, Option<ColumnType>>,
    /// Some node does not say what it needs, reads from an unknown output, or two disagree on a
    /// type.
    unknown: bool,
}

impl Needed {
    fn add(&mut self, name: String, ty: Option<ColumnType>) {
        let known = self.columns.entry(name).or_default();
        match (*known, ty) {
            (None, ty) => *known = ty,
            (Some(a), Some(b)) if a != b => self.unknown = true,
            _ => {}
        }
    }
}

/// The configuration of a script, shared or only in `inference`.
fn script<'a>(node: &Node, step: Option<&'a Step>) -> Option<Cow<'a, ExternalConfig>> {
    match (step, &node.with) {
        (Some(Step::Rows { config, .. }), _) => Some(Cow::Borrowed(config)),
        (None, Some(with)) if node.r#use == EXTERNAL => {
            ExternalConfig::parse_inference(with).ok().map(Cow::Owned)
        }
        _ => None,
    }
}

/// The columns that a node needs from `port`; `None` if it does not say.
pub(super) fn needs(
    script: Option<&ExternalConfig>,
    step: Option<&Step>,
    port: &str,
) -> Option<Vec<(String, Option<ColumnType>)>> {
    if let Some(script) = script {
        if let Some(reads) = script.reads(port) {
            let ty = |name: &String| {
                let Some(Step::Rows { input_columns, .. }) = step else {
                    return None;
                };
                input_columns
                    .get(port)?
                    .iter()
                    .find(|c| c.name == *name)
                    .map(|c| c.ty)
            };
            return Some(reads.iter().map(|n| (n.clone(), ty(n))).collect());
        }
        return match step {
            Some(Step::Rows { input_columns, .. }) => input_columns
                .get(port)
                .map(|cols| cols.iter().map(|c| (c.name.clone(), Some(c.ty))).collect()),
            _ => None,
        };
    }
    match step {
        Some(Step::Model { input, .. }) => input.clone(),
        Some(Step::Tabular { input, .. }) => {
            Some(input.iter().map(|c| (c.name.clone(), Some(c.ty))).collect())
        }
        // Rules, profiles and sinks take whatever arrives.
        _ => Some(Vec::new()),
    }
}

/// Computes the rows leaving a non-sink `node`, given the rows already computed for its upstreams.
fn node_rows(
    node: &Node,
    step: Option<&Step>,
    script: Option<&ExternalConfig>,
    rows: &BTreeMap<&str, Rows>,
) -> Rows {
    // Received rows come from the only connected port, whatever its name.
    let single_in = (node.r#in.len() == 1)
        .then(|| node.r#in.iter().next())
        .flatten();
    let received = single_in
        .and_then(|(_, r)| rows.get(upstream(r)?))
        .cloned()
        .unwrap_or_default();
    match (step, script) {
        (Some(Step::Model { prediction, .. }), _) => Rows {
            columns: BTreeMap::from([(
                "prediction".to_owned(),
                Info {
                    ty: *prediction,
                    origin: Origin::Made,
                },
            )]),
            maybe: MODEL_EXTRAS.map(str::to_owned).into(),
            open: false,
            unknown: false,
        },
        (Some(Step::Tabular { output, .. }), _) => Rows::made(output),
        (
            Some(Step::Rows {
                input_columns,
                output_columns: Some(output_columns),
                ..
            }),
            _,
        ) => match single_in {
            Some((port, _)) => {
                let seen = input_columns.get(port).map(Vec::as_slice).unwrap_or(&[]);
                received.after_script(seen, output_columns)
            }
            None => Rows::made(output_columns),
        },
        (
            Some(Step::Rows {
                output_columns: None,
                ..
            }),
            _,
        )
        | (None, Some(_)) => Rows::unknown(),
        // The source.
        (None, None) => Rows {
            open: true,
            ..Rows::default()
        },
        // Rules and profiles pass the received rows through unchanged.
        (Some(_), _) => received,
    }
}

/// Follows the rows through `nodes`, which are in this `order`.
pub(super) fn io_schema(
    nodes: &Nodes,
    order: &[&str],
    steps: &Steps,
) -> Result<IoSchema, Vec<ValidationError>> {
    let mut errs = Vec::new();
    let mut needed = Needed::default();
    let mut rows: BTreeMap<&str, Rows> = BTreeMap::new();
    let mut sinks: Vec<Rows> = Vec::new();
    for &id in order {
        let node = &nodes[id];
        let step = steps.get(id).map(|c| &c.step);
        let script = script(node, step);
        let script = script.as_deref();
        for (port, r) in &node.r#in {
            let Some((up, received)) = upstream(r).and_then(|up| Some((up, rows.get(up)?))) else {
                continue; // `check_graph` refuses it
            };
            let Some(list) = needs(script, step, port) else {
                needed.unknown |= received.has_source_columns();
                continue;
            };
            for (name, ty) in list {
                match received.columns.get(&name) {
                    Some(c) => match c.origin {
                        Origin::Source => needed.add(name, ty.or(c.ty)),
                        Origin::Made => {}
                        Origin::Unknown => needed.unknown = true,
                    },
                    None if received.unknown => needed.unknown = true,
                    None if received.open => needed.add(name, ty),
                    None if received.maybe.contains(&name) => {}
                    None => errs.push(ValidationError::new(
                        format!("inference.{id}.{port}"),
                        format!("column `{name}` is needed by `{id}` but `{up}` does not give it"),
                    )),
                }
            }
        }

        if step.is_none() && script.is_none() && is_sink(&node.r#use) {
            let received = (node.r#in.len() == 1)
                .then(|| node.r#in.values().next())
                .flatten()
                .and_then(|r| rows.get(upstream(r)?))
                .cloned()
                .unwrap_or_default();
            sinks.push(received);
            continue;
        }
        rows.insert(id, node_rows(node, step, script, &rows));
    }
    if !errs.is_empty() {
        return Err(errs);
    }

    let list = |columns: &BTreeMap<String, Option<ColumnType>>| -> Vec<Column> {
        let typed = columns.iter().map(|(name, ty)| {
            Some(Column {
                name: name.clone(),
                ty: (*ty)?,
            })
        });
        typed.collect::<Option<_>>().unwrap_or_default()
    };
    let mut outputs = sinks.iter().map(|r| {
        let columns = r.columns.iter().map(|(n, c)| (n.clone(), c.ty)).collect();
        if r.open || r.unknown {
            Vec::new()
        } else {
            list(&columns)
        }
    });
    let output = outputs.next().unwrap_or_default();
    let same = outputs.all(|o| o == output);
    Ok(IoSchema {
        input: if needed.unknown {
            Vec::new()
        } else {
            list(&needed.columns)
        },
        output: if same { output } else { Vec::new() },
    })
}

/// The columns that can reach monitor node `id`, or `None` when every column of its profile
/// should be monitored (ADR-0024 D15).
///
/// `io_input` is the set of column names in the package's `io_schema.input` (empty when unknown).
#[cfg(any(test, feature = "serve-http"))]
pub(super) fn watched(
    nodes: &Nodes,
    order: &[String],
    steps: &Steps,
    io_input: &BTreeSet<String>,
    id: &str,
) -> Option<BTreeSet<String>> {
    let mut rows: BTreeMap<&str, Rows> = BTreeMap::new();
    for at in order {
        let node = &nodes[at];
        let step = steps.get(at).map(|c| &c.step);
        let script = script(node, step);
        if step.is_none() && script.is_none() && is_sink(&node.r#use) {
            continue;
        }
        let out = node_rows(node, step, script.as_deref(), &rows);
        if at == id {
            if out.unknown {
                return None;
            }
            if out.open {
                return (!io_input.is_empty()).then(|| io_input.clone());
            }
            return Some(out.columns.into_keys().chain(out.maybe).collect());
        }
        rows.insert(at, out);
    }
    None
}

/// Which columns of a rules node reach a downstream node unchanged.
#[cfg(feature = "validate")]
#[derive(Clone)]
enum Passed {
    /// All columns of the rules node pass through unchanged.
    All,
    /// Only these columns of the rules node pass through unchanged.
    Only(BTreeSet<String>),
    /// Passed through a script whose output is unknown.
    Unknown,
}

/// Those of `columns`, checked by the rules of node `id`, that a request may leave out with no
/// node after `id` refusing it. Empty if those nodes say all that they need.
#[cfg(feature = "validate")]
pub(super) fn unrequired(
    nodes: &Nodes,
    order: &[String],
    steps: &Steps,
    id: &str,
    mut columns: Vec<&str>,
) -> Vec<String> {
    let mut required = BTreeSet::new();
    let (mut readers, mut silent) = (false, false);
    let mut passed: BTreeMap<&str, Passed> = BTreeMap::from([(id, Passed::All)]);
    for at in order {
        let node = &nodes[at];
        let step = steps.get(at).map(|c| &c.step);
        let script = script(node, step);
        for (port, r) in &node.r#in {
            let Some(up_passed) = upstream(r).and_then(|up| passed.get(up)).cloned() else {
                continue;
            };
            if is_sink(&node.r#use) {
                continue;
            }
            if let Some(Step::Rules(_) | Step::Check(_)) = step {
                passed.insert(at, up_passed);
                continue;
            }
            readers = true;
            match &up_passed {
                Passed::Unknown => silent = true,
                Passed::All | Passed::Only(_) => match needs(script.as_deref(), step, port) {
                    Some(list) => {
                        for (name, _) in list {
                            let ok = match &up_passed {
                                Passed::All => true,
                                Passed::Only(set) => set.contains(&name),
                                Passed::Unknown => false,
                            };
                            if ok {
                                required.insert(name);
                            }
                        }
                    }
                    None => silent = true,
                },
            }
            if script.is_some() && node.r#in.len() == 1 {
                let next = match step {
                    Some(Step::Rows {
                        input_columns,
                        output_columns: Some(out_cols),
                        ..
                    }) => {
                        let seen = input_columns.get(port).map(Vec::as_slice).unwrap_or(&[]);
                        let mut kept = BTreeSet::new();
                        let mut any_passed = false;
                        for c in out_cols {
                            if seen.iter().any(|i| i.name == c.name && i.ty == c.ty) {
                                any_passed = true;
                                match &up_passed {
                                    Passed::All => _ = kept.insert(c.name.clone()),
                                    Passed::Only(set) if set.contains(&c.name) => {
                                        _ = kept.insert(c.name.clone());
                                    }
                                    Passed::Only(_) | Passed::Unknown => {}
                                }
                            }
                        }
                        if matches!(up_passed, Passed::Unknown) {
                            any_passed.then_some(Passed::Unknown)
                        } else if kept.is_empty() {
                            None
                        } else {
                            Some(Passed::Only(kept))
                        }
                    }
                    _ => Some(Passed::Unknown),
                };
                if let Some(next) = next {
                    passed.insert(at, next);
                }
            }
        }
    }
    if readers && !silent {
        return Vec::new();
    }
    columns.retain(|c| !required.contains(*c));
    columns.into_iter().map(str::to_owned).collect()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::block::fixture::{col, errors, model};
    use super::super::{Carried, DATA, EXTERNAL, SINK_REPLY, SOURCE_HTTP, check_graph};
    use super::*;

    /// A chain `src` → each node → `out`; a node is `(port_name, step_or_inference_only_with)`.
    fn chain_ports(list: Vec<(&str, Result<Step, Value>)>) -> Result<Value, Vec<(String, String)>> {
        let node = |used: &str, in_port: Option<(&str, &str)>, with: Option<Value>| Node {
            r#use: used.into(),
            r#in: in_port
                .map(|(p, u)| (p.to_owned(), format!("{u}.rows")))
                .into_iter()
                .collect(),
            with,
        };
        let mut nodes = Nodes::from([("src".into(), node(SOURCE_HTTP, None, Some(Value::Null)))]);
        let mut steps = Steps::new();
        let mut up = "src".to_owned();
        for (i, (port, item)) in list.into_iter().enumerate() {
            let id = format!("n{i}");
            match item {
                Ok(step) => {
                    let used = if matches!(step, Step::Rows { .. }) {
                        EXTERNAL
                    } else {
                        "t/any"
                    };
                    nodes.insert(id.clone(), node(used, Some((port, &up)), None));
                    steps.insert(id.clone(), Carried { flavor: None, step });
                }
                Err(with) => {
                    nodes.insert(id.clone(), node(EXTERNAL, Some((port, &up)), Some(with)));
                }
            }
            up = id;
        }
        nodes.insert(
            "out".into(),
            node(SINK_REPLY, Some((DATA, &up)), Some(Value::Null)),
        );
        let order = check_graph(&nodes, &steps).unwrap();
        io_schema(&nodes, &order, &steps)
            .map(|io| serde_json::to_value(io).unwrap())
            .map_err(|e| errors(mallops_core::Error::Validation(e)))
    }

    fn chain(list: Vec<Result<Step, Value>>) -> Result<Value, Vec<(String, String)>> {
        chain_ports(list.into_iter().map(|item| (DATA, item)).collect())
    }

    fn inf_script(port: &str, extra: Value) -> Value {
        let mut cfg = json!({
            "command": ["sh", "./s.sh"],
            "files": ["s.sh"],
            "inputs": { port: "dataset" },
            "outputs": {},
        });
        cfg.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        cfg
    }

    fn model_step(input: Value) -> Step {
        super::super::model_step(&model(input)).unwrap()
    }

    fn tabular(input: Value, output: Value) -> Step {
        let list = |v| serde_json::from_value(v).unwrap();
        Step::Tabular {
            input: list(input),
            output: list(output),
        }
    }

    fn shared_script_on(port: &str, extra: Value, input: Value, output: Value) -> Step {
        let mut cfg = json!({
            "command": ["sh", "./s.sh"],
            "files": ["s.sh"],
            "inputs": { port: "dataset" },
            "outputs": { "out": "dataset" },
        });
        cfg.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Step::Rows {
            config: Box::new(ExternalConfig::parse(&cfg).unwrap()),
            input_columns: serde_json::from_value(json!({ port: input })).unwrap(),
            output_columns: serde_json::from_value(output).unwrap(),
        }
    }

    fn shared_script(extra: Value, input: Value, output: Value) -> Step {
        shared_script_on(DATA, extra, input, output)
    }

    fn does_not_give(path: &str, message: &str) -> Vec<(String, String)> {
        vec![(path.into(), message.into())]
    }

    fn check_step() -> Step {
        use crate::monitor::profile::{Bounds, Method, Profile};
        Step::Check(Box::new(Profile {
            schema_version: 1,
            method: Method::Quantile,
            window: 10,
            consecutive: 1,
            max_out: 0.05,
            columns: BTreeMap::from([("x".into(), Bounds { lo: 0.0, hi: 1.0 })]),
        }))
    }

    #[test]
    fn columns_come_from_the_node_before() {
        let (x, z) = (col("x", "float64"), col("z", "float64"));
        let features = || tabular(json!([x]), json!([z]));
        let io = chain(vec![
            Ok(check_step()),
            Ok(features()),
            Ok(model_step(json!([z]))),
        ]);
        assert_eq!(
            io.unwrap(),
            json!({"input": [x], "output": [col("prediction", "int64")]})
        );
        // `x` stops at the preprocessing, also after a node that changes nothing.
        let io = chain(vec![
            Ok(features()),
            Ok(check_step()),
            Ok(model_step(json!([x]))),
        ]);
        let expected = "column `x` is needed by `n2` but `n1` does not give it";
        assert_eq!(
            io.unwrap_err(),
            does_not_give("inference.n2.data", expected)
        );
    }

    #[test]
    fn watched_columns_cover_open_known_maybe_and_unknown() {
        // Builds `src` → `list` → `out`, runs `io_schema` and returns `watched` for `target_id`.
        let watched_at = |list: Vec<(&str, Result<Step, Value>)>, target: &str| {
            let mk = |used: &str, up: Option<&str>, with: Option<Value>| Node {
                r#use: used.into(),
                r#in: up
                    .map(|u| (DATA.to_owned(), format!("{u}.rows")))
                    .into_iter()
                    .collect(),
                with,
            };
            let mut nodes = Nodes::from([("src".into(), mk(SOURCE_HTTP, None, Some(Value::Null)))]);
            let mut steps = Steps::new();
            let mut up = "src".to_owned();
            for (id, item) in list {
                match item {
                    Ok(step) => {
                        let used = if matches!(step, Step::Rows { .. }) {
                            EXTERNAL
                        } else {
                            "t/any"
                        };
                        nodes.insert(id.into(), mk(used, Some(&up), None));
                        steps.insert(id.into(), Carried { flavor: None, step });
                    }
                    Err(with) => {
                        nodes.insert(id.into(), mk(EXTERNAL, Some(&up), Some(with)));
                    }
                }
                up = id.into();
            }
            nodes.insert("out".into(), mk(SINK_REPLY, Some(&up), Some(Value::Null)));
            let order = check_graph(&nodes, &steps).unwrap();
            let io = io_schema(&nodes, &order, &steps).unwrap();
            let io_input: BTreeSet<String> = io.input.into_iter().map(|c| c.name).collect();
            let order: Vec<String> = order.into_iter().map(str::to_owned).collect();
            watched(&nodes, &order, &steps, &io_input, target)
        };
        let set = |names: &[&str]| Some(names.iter().map(|s| (*s).to_owned()).collect());
        let (x, z) = (col("x", "float64"), col("z", "float64"));

        // 1. Known columns (preprocess, model with `maybe` columns, shared script with declared outputs).
        assert_eq!(
            watched_at(
                vec![
                    ("prep", Ok(tabular(json!([x]), json!([z])))),
                    ("w_feat", Ok(check_step())),
                    ("m", Ok(model_step(json!([z])))),
                    ("w_pred", Ok(check_step())),
                ],
                "w_feat",
            ),
            set(&["z"])
        );
        assert_eq!(
            watched_at(
                vec![
                    ("prep", Ok(tabular(json!([x]), json!([z])))),
                    ("m", Ok(model_step(json!([z])))),
                    ("w_pred", Ok(check_step())),
                ],
                "w_pred",
            ),
            set(&["prediction", "probability", "probabilities", "scores"])
        );
        assert_eq!(
            watched_at(
                vec![
                    ("s", Ok(shared_script(json!({}), json!([x]), json!([z])))),
                    ("w_script", Ok(check_step())),
                ],
                "w_script",
            ),
            set(&["z"])
        );

        // 2. Open source rows (also after another monitor/rules): `io_schema.input`, or all if `[]`.
        assert_eq!(
            watched_at(
                vec![
                    ("w1", Ok(check_step())),
                    ("w2", Ok(check_step())),
                    ("m", Ok(model_step(json!([x])))),
                ],
                "w2",
            ),
            set(&["x"])
        );
        let opaque = Step::Model {
            input: None,
            prediction: None,
        };
        assert_eq!(
            watched_at(
                vec![("w_raw", Ok(check_step())), ("m", Ok(opaque))],
                "w_raw"
            ),
            None
        );

        // 3. After a script with undeclared outputs (shared `output_columns: null` or inference-only): all.
        assert_eq!(
            watched_at(
                vec![
                    ("s", Ok(shared_script(json!({}), json!([x]), Value::Null))),
                    ("w", Ok(check_step())),
                ],
                "w",
            ),
            None
        );
        assert_eq!(
            watched_at(
                vec![
                    ("s", Err(inf_script(DATA, json!({"columns": ["x"]})))),
                    ("w", Ok(check_step())),
                ],
                "w",
            ),
            None
        );
    }

    #[test]
    fn a_model_may_answer_more_than_the_prediction() {
        let script = |c: &str| Err(inf_script(DATA, json!({"columns": [c]})));
        for (column, ok) in [
            ("prediction", true),
            ("probability", true),
            ("scores", true),
            ("x", false),
        ] {
            let io = chain(vec![Ok(model_step(json!(["x"]))), script(column)]);
            assert_eq!(io.is_ok(), ok, "{column}: {io:?}");
        }
    }

    #[test]
    fn shared_script_tells_made_columns_from_passed_on_columns() {
        let x = col("x", "float64");
        let cat_str = col("cat", "string");
        let cat_i64 = col("cat", "int64");
        let made = col("made", "float64");
        let raw = col("raw", "float64");
        let script = |port: &str| {
            shared_script_on(
                port,
                json!({}),
                json!([x, cat_str]),
                json!([x, cat_i64, made]),
            )
        };

        // source -> script -> model(x, made): `made` is made by the script, input is `cat, x`.
        let io = chain(vec![Ok(script(DATA)), Ok(model_step(json!([x, made])))]).unwrap();
        assert_eq!(io["input"], json!([cat_str, x]));

        // source -> script -> model(x, cat(int64), made): `cat` was retyped, so no conflict.
        let io = chain(vec![
            Ok(script(DATA)),
            Ok(model_step(json!([x, cat_i64, made]))),
        ])
        .unwrap();
        assert_eq!(io["input"], json!([cat_str, x]));

        // preprocess -> script -> model(made): valid, input is `raw`.
        let io = chain(vec![
            Ok(tabular(json!([raw]), json!([x, cat_str]))),
            Ok(script(DATA)),
            Ok(model_step(json!([made]))),
        ])
        .unwrap();
        assert_eq!(io["input"], json!([raw]));

        // A port not called `data`.
        let io = chain_ports(vec![
            ("letture", Ok(script("letture"))),
            (DATA, Ok(model_step(json!([x, cat_i64, made])))),
        ])
        .unwrap();
        assert_eq!(io["input"], json!([cat_str, x]));
    }

    #[test]
    fn unknown_output_is_distinct_from_open() {
        let x = col("x", "float64");
        let made = col("made", "float64");
        // Shared script with `output_columns: null`: downstream model is accepted, input is `[]`.
        let io = chain(vec![
            Ok(shared_script(json!({}), json!([x]), Value::Null)),
            Ok(model_step(json!([x, made]))),
        ])
        .unwrap();
        assert_eq!(io["input"], json!([]));
        assert_eq!(io["output"], json!([col("prediction", "int64")]));

        // Shared script with `output_columns: null` directly before the sink: input is known,
        // output is unknown (`[]`).
        let io = chain(vec![Ok(shared_script(json!({}), json!([x]), Value::Null))]).unwrap();
        assert_eq!(io, json!({"input": [x], "output": []}));

        // Inference-only script: output is unknown, downstream column is accepted, input is `[]`.
        let io = chain(vec![
            Err(inf_script(DATA, json!({"columns": ["x"]}))),
            Ok(model_step(json!([x, made]))),
        ])
        .unwrap();
        assert_eq!(io["input"], json!([]));
    }

    #[test]
    fn scripts_pass_the_columns_they_receive() {
        let x = col("x", "float64");
        // Shared: the columns seen in `build`, without `probability`, which may not arrive, and
        // `gone`, which does not.
        let seen = json!([
            col("gone", "int64"),
            col("prediction", "int64"),
            col("probability", "float64")
        ]);
        let shared = |columns: Value| {
            shared_script(json!({"columns": ["prediction"]}), seen.clone(), columns)
        };
        let after = |need: &str| {
            chain(vec![
                Ok(model_step(json!([x]))),
                Ok(shared(seen.clone())),
                Ok(model_step(json!([need]))),
            ])
        };
        assert!(after("prediction").is_ok());
        assert!(after("probability").is_ok());
        assert!(after("gone").is_err());
        // From the source `gone` may arrive, and it is then a column of the request.
        let io = chain(vec![
            Ok(shared_script(
                json!({"columns": ["prediction"]}),
                seen.clone(),
                seen.clone(),
            )),
            Ok(model_step(json!(["gone"]))),
        ]);
        let input = json!([col("gone", "int64"), col("prediction", "int64")]);
        assert_eq!(io.unwrap()["input"], input);
    }

    #[test]
    fn the_input_is_empty_when_it_is_not_known() {
        let x = col("x", "float64");
        for (what, list) in [
            ("no type", vec![Ok(model_step(json!(["x"])))]),
            (
                "a script without `columns`",
                vec![Err(inf_script(DATA, json!({}))), Ok(model_step(json!([x])))],
            ),
            (
                "a conflict",
                vec![
                    Ok(shared_script(
                        json!({"columns": ["x"]}),
                        json!([col("x", "int64")]),
                        json!([col("x", "int64")]),
                    )),
                    Ok(model_step(json!([x]))),
                ],
            ),
        ] {
            let io = chain(list).unwrap();
            assert_eq!(io["input"], json!([]), "{what}");
            assert_eq!(io["output"], json!([col("prediction", "int64")]), "{what}");
        }
        // A model without `io_schema` needs nothing that can be checked.
        let opaque = || Step::Model {
            input: None,
            prediction: None,
        };
        let io = chain(vec![Ok(opaque()), Ok(opaque())]).unwrap();
        assert_eq!(io, json!({"input": [], "output": []}));
        // What goes from the source to the sink is not known.
        assert_eq!(chain(vec![]).unwrap(), json!({"input": [], "output": []}));
    }

    #[cfg(feature = "validate")]
    #[test]
    fn a_column_is_not_required_only_if_no_node_after_the_rules_needs_it() {
        // `src` → `rules` → the nodes (id, input, step or `with` of a script) → a sink each.
        let absent = |list: Vec<(&str, &str, Result<Step, Value>)>| {
            let node = |used: &str, up: &str, with| Node {
                r#use: used.into(),
                r#in: BTreeMap::from([(DATA.to_owned(), format!("{up}.rows"))]),
                with,
            };
            let mut source = node(SOURCE_HTTP, "", Some(Value::Null));
            source.r#in.clear();
            let mut nodes = Nodes::from([("src".into(), source)]);
            let mut steps = Steps::new();
            let rules = ("rules", "src", Ok(check_step()));
            for (id, up, item) in std::iter::once(rules).chain(list) {
                let sink = node(SINK_REPLY, id, Some(Value::Null));
                nodes.insert(format!("{id}_out"), sink);
                let node = match item {
                    Ok(step) => {
                        let used = if matches!(step, Step::Rows { .. }) {
                            EXTERNAL
                        } else {
                            "t/any"
                        };
                        steps.insert(id.into(), Carried { flavor: None, step });
                        node(used, up, None)
                    }
                    Err(with) => node(EXTERNAL, up, Some(with)),
                };
                nodes.insert(id.into(), node);
            }
            let order = check_graph(&nodes, &steps).unwrap();
            let order: Vec<_> = order.into_iter().map(str::to_owned).collect();
            unrequired(&nodes, &order, &steps, "rules", vec!["x", "y"])
        };
        let reads_x = || Ok(model_step(json!(["x"])));
        let silent = || {
            Ok(Step::Model {
                input: None,
                prediction: None,
            })
        };
        let script = |extra: Value| Err(inf_script(DATA, extra));
        let x = [col("x", "float64")];
        let x_i64 = [col("x", "int64")];

        for (what, list, expected) in [
            ("only sinks", vec![], vec!["x", "y"]),
            (
                "only sinks and checks",
                vec![("c", "rules", Ok(check_step()))],
                vec!["x", "y"],
            ),
            ("all is known", vec![("m", "rules", reads_x())], vec![]),
            (
                "a model does not say",
                vec![("m", "rules", silent())],
                vec!["x", "y"],
            ),
            (
                "a script does not say, a model after a check needs `x`",
                vec![
                    ("s", "rules", script(json!({}))),
                    ("c", "rules", Ok(check_step())),
                    ("m", "c", reads_x()),
                ],
                vec!["y"],
            ),
            (
                "the silent model gets other rows",
                vec![
                    ("t", "rules", Ok(tabular(json!(x), json!(x)))),
                    ("m", "t", silent()),
                ],
                vec![],
            ),
            (
                "inference-only script has unknown output: downstream `x` may be made by it",
                vec![("s", "rules", script(json!({}))), ("m", "s", reads_x())],
                vec!["x", "y"],
            ),
            (
                "inference-only script declares `x`, model after it needs `y` (unknown output)",
                vec![
                    ("s", "rules", script(json!({"columns": ["x"]}))),
                    ("m", "s", Ok(model_step(json!(["y"])))),
                ],
                vec!["y"],
            ),
            (
                "shared script passes `x` (same name and type)",
                vec![
                    ("silent", "rules", silent()),
                    (
                        "s",
                        "rules",
                        Ok(shared_script(json!({"columns": []}), json!(x), json!(x))),
                    ),
                    ("m", "s", reads_x()),
                ],
                vec!["y"],
            ),
            (
                "shared script retypes `x` (not passed on)",
                vec![
                    ("silent", "rules", silent()),
                    (
                        "s",
                        "rules",
                        Ok(shared_script(
                            json!({"columns": []}),
                            json!(x),
                            json!(x_i64),
                        )),
                    ),
                    ("m", "s", reads_x()),
                ],
                vec!["x", "y"],
            ),
            (
                "shared script with `output_columns: null` has unknown output",
                vec![
                    (
                        "s",
                        "rules",
                        Ok(shared_script(
                            json!({"columns": ["x"]}),
                            json!(x),
                            Value::Null,
                        )),
                    ),
                    ("m", "s", Ok(model_step(json!(["y"])))),
                ],
                vec!["y"],
            ),
        ] {
            assert_eq!(absent(list), expected, "{what}");
        }
    }

    /// The target is only in `transform.json`: the manifest lists it with the other columns.
    #[cfg(feature = "preprocess-tabular")]
    #[test]
    fn the_target_is_not_a_column_of_the_request() {
        use mallops_core::{ArtifactKind, Manifest};

        let dir = tempfile::tempdir().unwrap();
        let columns = json!([col("x", "float64"), col("y", "int64")]);
        let transform = json!({"v": 1, "target": "y", "input": columns, "steps": []});
        std::fs::write(dir.path().join("transform.json"), transform.to_string()).unwrap();
        let manifest = Manifest::new(ArtifactKind::Transform, "json")
            .with_io_schema(json!({"input": columns, "output": columns}));
        let step = || Ok(Carried::load(&manifest, dir.path()).unwrap().step);
        let io = chain(vec![step(), Ok(model_step(json!(["x"])))]).unwrap();
        assert_eq!(io["input"], json!([col("x", "float64")]));
        let err = chain(vec![step(), Ok(model_step(json!(["y"])))]).unwrap_err();
        let expected = "column `y` is needed by `n1` but `n0` does not give it";
        assert_eq!(err, does_not_give("inference.n1.data", expected));
    }
}
