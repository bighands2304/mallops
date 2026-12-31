//! The columns that travel between the nodes (ADR-0024 D4): refuses a graph where a node needs a
//! column that cannot arrive, and derives the `io_schema` of the package.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use mallops_core::ValidationError;
use serde::{Deserialize, Serialize};

use super::{Column, ColumnType, DATA, Node, Nodes, RowsConfig, Step, Steps, is_sink, upstream};

/// What a model may answer besides `prediction`: its manifest does not say.
const MODEL_EXTRAS: [&str; 3] = ["probability", "probabilities", "scores"];

/// `io_schema` of the package; a list is empty if it is not known.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IoSchema {
    pub(super) input: Vec<Column>,
    pub(super) output: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq)]
struct Info {
    ty: Option<ColumnType>,
    /// It is a column of the request, unchanged.
    from_source: bool,
}

/// The rows that leave a node.
#[derive(Debug, Clone, Default, PartialEq)]
struct Rows {
    columns: BTreeMap<String, Info>,
    /// Columns that may be there: needing one is checked on the request.
    maybe: BTreeSet<String>,
    /// Any other column of the request may be there.
    open: bool,
}

impl Rows {
    fn made(columns: &[Column]) -> Self {
        let mut rows = Self::default();
        rows.set(columns);
        rows
    }

    /// Adds or replaces columns made by a node.
    fn set(&mut self, columns: &[Column]) {
        for c in columns {
            let info = Info {
                ty: Some(c.ty),
                from_source: false,
            };
            self.maybe.remove(&c.name);
            self.columns.insert(c.name.clone(), info);
        }
    }

    /// What a script with one input answers: the columns `seen` in `build`, without those that did
    /// not arrive here.
    fn after_script(&self, schema: &[Column], seen: &[Column]) -> Self {
        let mut out = Self::default();
        for c in seen {
            let from_source = match self.columns.get(&c.name) {
                Some(info) => info.from_source,
                None if self.open => true,
                None if self.maybe.contains(&c.name) => {
                    out.maybe.insert(c.name.clone());
                    continue;
                }
                None => continue,
            };
            let info = Info {
                ty: Some(c.ty),
                from_source,
            };
            out.columns.insert(c.name.clone(), info);
        }
        out.set(schema);
        out
    }

    fn has_source_columns(&self) -> bool {
        self.open || self.columns.values().any(|c| c.from_source)
    }
}

/// The columns of the request that the nodes need.
#[derive(Default)]
struct Needed {
    columns: BTreeMap<String, Option<ColumnType>>,
    /// Some node does not say what it needs, or two disagree on a type.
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
fn script<'a>(node: &Node, step: Option<&'a Step>) -> Option<Cow<'a, RowsConfig>> {
    match (step, &node.with) {
        (Some(Step::Rows { config, .. }), _) => Some(Cow::Borrowed(config)),
        (None, Some(with)) => RowsConfig::parse(with).ok().map(Cow::Owned),
        _ => None,
    }
}

/// The columns that a node needs from `port`; `None` if it does not say.
fn needs(
    script: Option<&RowsConfig>,
    step: Option<&Step>,
    port: &str,
) -> Option<Vec<(String, Option<ColumnType>)>> {
    if let Some(script) = script {
        let ty = |name: &String| {
            let Some(Step::Rows { input_columns, .. }) = step else {
                return None;
            };
            let mut seen = input_columns.get(port)?.iter();
            seen.find(|c| c.name == *name).map(|c| c.ty)
        };
        let reads = script.reads(port)?;
        return Some(reads.iter().map(|n| (n.clone(), ty(n))).collect());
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
                    Some(c) if c.from_source => needed.add(name, ty.or(c.ty)),
                    Some(_) => {}
                    None if received.open => needed.add(name, ty),
                    None if received.maybe.contains(&name) => {}
                    None => errs.push(ValidationError::new(
                        format!("inference.{id}.{port}"),
                        format!("column `{name}` is needed by `{id}` but `{up}` does not give it"),
                    )),
                }
            }
        }

        let received = node.r#in.get(DATA).and_then(|r| rows.get(upstream(r)?));
        let received = received.cloned().unwrap_or_default();
        let out = match (step, script) {
            (Some(Step::Model { prediction, .. }), _) => Rows {
                columns: BTreeMap::from([(
                    "prediction".to_owned(),
                    Info {
                        ty: *prediction,
                        from_source: false,
                    },
                )]),
                maybe: MODEL_EXTRAS.map(str::to_owned).into(),
                open: false,
            },
            (Some(Step::Tabular { output, .. }), _) => Rows::made(output),
            (_, Some(script)) if script.inputs.is_some() => Rows::made(&script.schema),
            (Some(Step::Rows { output_columns, .. }), Some(script)) => {
                received.after_script(&script.schema, output_columns)
            }
            (None, Some(script)) => {
                let mut out = received;
                out.set(&script.schema);
                out
            }
            (None, None) if is_sink(&node.r#use) => {
                sinks.push(received);
                continue;
            }
            // The source.
            (None, None) => Rows {
                open: true,
                ..Rows::default()
            },
            (Some(_), _) => received,
        };
        rows.insert(id, out);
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
        if r.open { Vec::new() } else { list(&columns) }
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
    // The nodes whose rows have the columns of `id`, but for those that a script made again.
    let mut passed: BTreeMap<&str, BTreeSet<String>> = BTreeMap::from([(id, BTreeSet::new())]);
    for at in order {
        let node = &nodes[at];
        let step = steps.get(at).map(|c| &c.step);
        let script = script(node, step);
        for (port, r) in &node.r#in {
            let Some(made) = upstream(r).and_then(|up| passed.get(up)) else {
                continue;
            };
            if is_sink(&node.r#use) {
                continue;
            }
            if let Some(Step::Rules(_) | Step::Check) = step {
                let made = made.clone();
                passed.insert(at, made);
                continue;
            }
            readers = true;
            match needs(script.as_deref(), step, port) {
                Some(list) => {
                    let names = list.into_iter().map(|(name, _)| name);
                    required.extend(names.filter(|n| !made.contains(n)));
                }
                None => silent = true,
            }
            if let Some(script) = script.as_deref().filter(|s| s.inputs.is_none()) {
                let schema = script.schema.iter().map(|c| c.name.clone());
                let made = made.iter().cloned().chain(schema).collect();
                passed.insert(at, made);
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
    use super::super::{Carried, EXTERNAL_ROWS, SINK_REPLY, SOURCE_HTTP, check_graph};
    use super::*;

    /// A chain `src` → each node → `out`; a node is a step, or the `with` of a script.
    fn chain(list: Vec<Result<Step, Value>>) -> Result<Value, Vec<(String, String)>> {
        let node = |used: &str, up: Option<&str>, with: Option<Value>| super::super::Node {
            r#use: used.into(),
            r#in: up
                .map(|u| (DATA.to_owned(), format!("{u}.rows")))
                .into_iter()
                .collect(),
            with,
        };
        let mut nodes = Nodes::from([("src".into(), node(SOURCE_HTTP, None, Some(Value::Null)))]);
        let mut steps = Steps::new();
        let mut up = "src".to_owned();
        for (i, item) in list.into_iter().enumerate() {
            let id = format!("n{i}");
            match item {
                Ok(step) => {
                    nodes.insert(id.clone(), node("t/any", Some(&up), None));
                    steps.insert(id.clone(), Carried { flavor: None, step });
                }
                Err(with) => {
                    nodes.insert(id.clone(), node(EXTERNAL_ROWS, Some(&up), Some(with)));
                }
            }
            up = id;
        }
        nodes.insert("out".into(), node(SINK_REPLY, Some(&up), Some(Value::Null)));
        let order = check_graph(&nodes, &steps).unwrap();
        io_schema(&nodes, &order, &steps)
            .map(|io| serde_json::to_value(io).unwrap())
            .map_err(|e| errors(mallops_core::Error::Validation(e)))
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

    fn shared_script(config: Value, input: Value, output: Value) -> Step {
        Step::Rows {
            config: Box::new(RowsConfig::parse(&config).unwrap()),
            input_columns: serde_json::from_value(json!({ "data": input })).unwrap(),
            output_columns: serde_json::from_value(output).unwrap(),
        }
    }

    fn does_not_give(path: &str, message: &str) -> Vec<(String, String)> {
        vec![(path.into(), message.into())]
    }

    #[test]
    fn columns_come_from_the_node_before() {
        let (x, z) = (col("x", "float64"), col("z", "float64"));
        let features = || tabular(json!([x]), json!([z]));
        let io = chain(vec![
            Ok(Step::Check),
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
            Ok(Step::Check),
            Ok(model_step(json!([x]))),
        ]);
        let expected = "column `x` is needed by `n2` but `n1` does not give it";
        assert_eq!(
            io.unwrap_err(),
            does_not_give("inference.n2.data", expected)
        );
    }

    #[test]
    fn a_model_may_answer_more_than_the_prediction() {
        let script = |c: &str| Err(json!({"command": ["sh"], "columns": [c]}));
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
    fn scripts_pass_the_columns_they_receive() {
        let (x, z) = (col("x", "float64"), col("z", "int64"));
        // Only in `inference`: what arrives, plus `schema`.
        let only = || Err(json!({"command": ["sh"], "columns": ["x"], "schema": [z]}));
        let io = chain(vec![only(), Ok(model_step(json!([x, z])))]).unwrap();
        assert_eq!(io["input"], json!([x]), "`z` is made by the script");

        // Shared: the columns seen in `build`, without `probability`, which may not arrive, and
        // `gone`, which does not.
        let seen = json!([
            col("gone", "int64"),
            col("prediction", "int64"),
            col("probability", "float64")
        ]);
        let shared =
            |columns: Value| shared_script(json!({"command": ["sh"]}), seen.clone(), columns);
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
                json!({"command": ["sh"], "columns": ["prediction"]}),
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
                vec![Err(json!({"command": ["sh"]})), Ok(model_step(json!([x])))],
            ),
            (
                "a conflict",
                vec![
                    Ok(shared_script(
                        json!({"command": ["sh"], "columns": ["x"]}),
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
            let node = |used: &str, up: &str, with| super::super::Node {
                r#use: used.into(),
                r#in: BTreeMap::from([(DATA.to_owned(), format!("{up}.rows"))]),
                with,
            };
            let mut source = node(SOURCE_HTTP, "", Some(Value::Null));
            source.r#in.clear();
            let mut nodes = Nodes::from([("src".into(), source)]);
            let mut steps = Steps::new();
            let rules = ("rules", "src", Ok(Step::Check));
            for (id, up, item) in std::iter::once(rules).chain(list) {
                let sink = node(SINK_REPLY, id, Some(Value::Null));
                nodes.insert(format!("{id}_out"), sink);
                let node = match item {
                    Ok(step) => {
                        steps.insert(id.into(), Carried { flavor: None, step });
                        node("t/any", up, None)
                    }
                    Err(with) => node(EXTERNAL_ROWS, up, Some(with)),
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
        let script = |with: Value| {
            let mut all = json!({"command": ["sh"]});
            all.as_object_mut()
                .unwrap()
                .extend(with.as_object().unwrap().clone());
            Err(all)
        };
        let x = [col("x", "float64")];

        for (what, list, expected) in [
            ("only sinks", vec![], vec!["x", "y"]),
            (
                "only sinks and checks",
                vec![("c", "rules", Ok(Step::Check))],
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
                    ("c", "rules", Ok(Step::Check)),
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
                "the script passes `x`",
                vec![("s", "rules", script(json!({}))), ("m", "s", reads_x())],
                vec!["y"],
            ),
            (
                "the script makes `x`",
                vec![
                    ("s", "rules", script(json!({ "schema": x }))),
                    ("m", "s", reads_x()),
                ],
                vec!["x", "y"],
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
