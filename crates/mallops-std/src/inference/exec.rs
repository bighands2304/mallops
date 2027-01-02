//! The executor of a packaged graph (ADR-0024 D4, D7), for `serve` and batch: the rows of a request
//! go through the nodes, one after the other, and come out as each sink would get them.
//!
//! It has no side effects: nothing is counted, sent or written. [`Graph::confirm`] counts the
//! drift checks collected by [`Graph::process`] once the sinks have accepted the rows.

use std::any::Any;
use std::collections::BTreeMap;
#[cfg(feature = "serve-http")]
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mallops_core::{Artifact, BoxFuture, CancelToken, Error, SecretProvider};
use serde_json::{Map, Value};

#[cfg(feature = "external")]
use super::EXTERNAL;
#[cfg(feature = "validate")]
use super::columns::unrequired;
#[cfg(feature = "serve-http")]
use super::columns::watched;
#[cfg(feature = "external")]
use super::script::{PreparedScript, Script};
use super::{Carried, DATA, InferencePackage, Step, is_sink, is_source, upstream};
#[cfg(feature = "preprocess-tabular")]
use crate::FittedTransform;
use crate::predictor::{LoadedPredictor, PredictInput, Predictor, PredictorRegistry};
#[cfg(feature = "serve-http")]
use crate::serve::drift::{Drift, Event, Flags};
#[cfg(feature = "validate")]
use crate::validate::Rules;

pub(crate) type Row = Map<String, Value>;

/// The rows that leave a node, shared by the branches that read them.
pub(crate) type Rows = Arc<Vec<Row>>;

/// Rows with `None` in the positions answered `null` ("not ready") by a script.
pub(crate) type SparseRows = Arc<Vec<Option<Row>>>;

/// Rows leaving a node: dense (`Arc<Vec<Row>>`) when all rows are ready (shared without copying
/// between nodes), sparse (`Arc<Vec<Option<Row>>>`) only when at least one row is `null`.
#[derive(Debug, Clone)]
pub(crate) enum Batch {
    Dense(Rows),
    Sparse(SparseRows),
}

impl Batch {
    fn is_ready(&self, i: usize) -> bool {
        match self {
            Self::Dense(_) => true,
            Self::Sparse(rows) => rows[i].is_some(),
        }
    }

    fn row(&self, i: usize) -> Option<&Row> {
        match self {
            Self::Dense(rows) => Some(&rows[i]),
            Self::Sparse(rows) => rows[i].as_ref(),
        }
    }

    /// Consumes this batch into JSON values (`null` for not-ready rows).
    #[cfg(any(test, feature = "serve-http"))]
    pub(crate) fn into_values(self) -> Vec<Value> {
        match self {
            Self::Dense(rows) => Arc::unwrap_or_clone(rows)
                .into_iter()
                .map(Value::Object)
                .collect(),
            Self::Sparse(rows) => Arc::unwrap_or_clone(rows)
                .into_iter()
                .map(|r| r.map_or(Value::Null, Value::Object))
                .collect(),
        }
    }

    #[cfg(test)]
    fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Dense(a), Self::Dense(b)) => Arc::ptr_eq(a, b),
            (Self::Sparse(a), Self::Sparse(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

/// Result of [`Graph::process`]: rows reaching each sink, how many `null` rows each node
/// produced (for `mallops_serve_not_ready_total`), and the drift checks not yet counted.
#[derive(Debug)]
pub(crate) struct Output {
    pub(crate) sinks: BTreeMap<String, Batch>,
    pub(crate) not_ready: BTreeMap<String, u64>,
    #[cfg(feature = "serve-http")]
    drift: BTreeMap<String, Flags>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// The request is wrong (400).
    Refused,
    /// A script reported an application error (`ok: false, error: "..."`): 500 with its text to
    /// the client, never logged (ADR-0024 D10, D12).
    #[cfg(feature = "external")]
    ScriptError,
    /// The node did not do its job (500 generic to client, logged at WARN).
    Failed,
    /// The caller cancelled.
    Stopped,
}

/// Why [`Graph::process`] gave no rows.
///
/// Only the message of [`FailureKind::Refused`] (and [`FailureKind::ScriptError`], which never
/// enters the log) is for the client: it never has a value of the request. The one of
/// [`FailureKind::Failed`] may quote the stderr of a script: it is only for the log.
#[derive(Debug)]
pub(crate) struct Failure {
    /// The node that refused or failed; for [`FailureKind::Stopped`], the next one, the one whose
    /// work was given up or, after the last, the last one.
    pub(crate) node: String,
    /// The refused row, if it is a single one.
    pub(crate) index: Option<usize>,
    pub(crate) message: String,
    pub(crate) kind: FailureKind,
}

impl Failure {
    fn refused(node: &str, index: Option<usize>, why: &str) -> Self {
        let row = index.map(|i| format!("row {i} ")).unwrap_or_default();
        Self {
            node: node.to_owned(),
            index,
            message: format!("{row}refused by `{node}`: {why}"),
            kind: FailureKind::Refused,
        }
    }

    #[cfg(feature = "external")]
    fn script_error(node: &str, why: &str) -> Self {
        Self {
            node: node.to_owned(),
            index: None,
            message: format!("{node}: {why}"),
            kind: FailureKind::ScriptError,
        }
    }

    fn failed(node: &str, why: impl std::fmt::Display) -> Self {
        Self {
            node: node.to_owned(),
            index: None,
            message: format!("node `{node}`: {why}"),
            kind: FailureKind::Failed,
        }
    }

    fn stopped(node: &str) -> Self {
        Self {
            node: node.to_owned(),
            index: None,
            message: format!("stopped at `{node}`"),
            kind: FailureKind::Stopped,
        }
    }
}

/// Node-local failure before [`Graph::process`] remaps compact row indices to request indices.
#[derive(Debug)]
pub(super) enum NodeError {
    Refused {
        index: Option<usize>,
        why: String,
    },
    #[cfg(feature = "external")]
    ScriptError(String),
    Failed(String),
}

enum NodeOut {
    PassThrough {
        #[cfg(feature = "serve-http")]
        drift: Option<Flags>,
    },
    Dense(Rows),
    Sparse(Vec<Option<Row>>),
}

/// A model in memory. The fields drop in this order: a predictor may work in the directory.
pub(crate) struct Model {
    pub(crate) predictor: Box<dyn LoadedPredictor>,
    /// Keeps the directory of the package.
    // Not a `TempDir`: the feature `package` does not have `tempfile`.
    pub(crate) _dir: Arc<dyn Any + Send + Sync>,
}

/// How [`Graph::process`] calls a model: `serve` may join the calls of several requests.
pub(crate) type Call = dyn Fn(Arc<Model>, Vec<PredictInput>) -> BoxFuture<'static, Result<Vec<PredictInput>, Error>>
    + Send
    + Sync;

#[cfg(test)]
type Fake = dyn Fn(&BTreeMap<&str, Rows>) -> Vec<Value> + Send + Sync;

/// What a node does to the rows.
enum Work {
    #[cfg(feature = "preprocess-tabular")]
    Tabular(Arc<FittedTransform>),
    #[cfg(feature = "validate")]
    Rules(Arc<Rules>),
    #[cfg(feature = "serve-http")]
    Monitor(Arc<Drift>),
    #[cfg(not(feature = "serve-http"))]
    Monitor,
    Model {
        /// The columns it reads; all of them if it does not say.
        columns: Option<Arc<[String]>>,
        model: Arc<Model>,
    },
    #[cfg(feature = "external")]
    Script(Box<Script>),
    #[cfg(test)]
    Fake { f: Box<Fake>, allow_null: bool },
}

impl Work {
    /// The answer of the node to the `n` ready rows of each of its input ports.
    async fn run(
        &self,
        inputs: &BTreeMap<&str, Rows>,
        n: usize,
        cancel: &CancelToken,
        call: &Call,
    ) -> Result<NodeOut, NodeError> {
        #[cfg(not(feature = "external"))]
        let _ = cancel;
        let (out, allow_null) = match self {
            #[cfg(feature = "validate")]
            Self::Rules(rules) => {
                let (rules, rows) = (Arc::clone(rules), Arc::clone(&inputs[DATA]));
                let check = move || match rules.check(&rows) {
                    Ok(()) => Ok(NodeOut::PassThrough {
                        #[cfg(feature = "serve-http")]
                        drift: None,
                    }),
                    Err(r) => Err(NodeError::Refused {
                        index: r.index,
                        why: r.message,
                    }),
                };
                return blocking(check).await;
            }
            #[cfg(feature = "serve-http")]
            Self::Monitor(drift) => {
                let (drift, rows) = (Arc::clone(drift), Arc::clone(&inputs[DATA]));
                return blocking(move || {
                    Ok(NodeOut::PassThrough {
                        drift: Some(drift.check(&rows)),
                    })
                })
                .await;
            }
            #[cfg(not(feature = "serve-http"))]
            Self::Monitor => return Ok(NodeOut::PassThrough {}),
            #[cfg(feature = "preprocess-tabular")]
            Self::Tabular(transform) => {
                let (t, rows) = (Arc::clone(transform), Arc::clone(&inputs[DATA]));
                (blocking(move || transformed(&t, &rows)).await?, false)
            }
            Self::Model { columns, model } => {
                let (columns, rows) = (columns.clone(), Arc::clone(&inputs[DATA]));
                let rows = blocking(move || pick(&rows, columns.as_deref())).await?;
                let rows = rows.into_iter().map(PredictInput::Json).collect();
                let out = call(Arc::clone(model), rows).await;
                let out = out
                    .map_err(|e| NodeError::Failed(e.to_string()))?
                    .into_iter();
                let out = out
                    .map(|o| match o {
                        PredictInput::Json(v) => v,
                        // Not an object either: `objects` fails the node (`allow_null = false`).
                        PredictInput::Bytes { .. } => Value::Null,
                    })
                    .collect();
                (out, false)
            }
            #[cfg(feature = "external")]
            Self::Script(script) => (script.run(inputs, n, cancel).await?, true),
            #[cfg(test)]
            Self::Fake { f, allow_null } => (f(inputs), *allow_null),
        };
        objects(out, n, allow_null)
    }
}

/// Runs the CPU-bound `f` on a blocking thread, so probes and timeouts keep running.
pub(super) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, NodeError> + Send + 'static,
) -> Result<T, NodeError> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(NodeError::Failed(e.to_string())))
}

/// The transformed columns of `rows`, without the target.
#[cfg(feature = "preprocess-tabular")]
fn transformed(t: &FittedTransform, rows: &[Row]) -> Result<Vec<Value>, NodeError> {
    let batch = t.apply_rows(rows).map_err(|r| NodeError::Refused {
        index: r.index,
        why: r.message,
    })?;
    let schema = batch.schema();
    let names = schema.fields().iter().map(|f| f.name().clone());
    let names: Vec<_> = names.filter(|n| n != t.target()).collect();
    crate::rows::rows(&batch, &names).map_err(|e| NodeError::Failed(e.to_string()))
}

/// Only the `columns` of `rows`: a predictor may refuse the others.
fn pick(rows: &[Row], columns: Option<&[String]>) -> Result<Vec<Value>, NodeError> {
    let Some(columns) = columns else {
        return Ok(rows.iter().cloned().map(Value::Object).collect());
    };
    let row = |(i, row): (usize, &Row)| {
        let cells = columns.iter().map(|c| match row.get(c) {
            Some(v) => Ok((c.clone(), v.clone())),
            None => Err(NodeError::Refused {
                index: Some(i),
                why: format!("missing column '{c}'"),
            }),
        });
        cells.collect::<Result<_, _>>().map(Value::Object)
    };
    rows.iter().enumerate().map(row).collect()
}

/// The answer of a node to `n` rows: one object per row (or `null` when `allow_null`, for
/// `std/external` scripts), or a row would be lost.
fn objects(out: Vec<Value>, n: usize, allow_null: bool) -> Result<NodeOut, NodeError> {
    if out.len() != n {
        let why = format!("answered {} rows for {n}", out.len());
        return Err(NodeError::Failed(why));
    }
    if allow_null && out.iter().any(Value::is_null) {
        let row = |(i, v)| match v {
            Value::Object(row) => Ok(Some(row)),
            Value::Null => Ok(None),
            _ => Err(NodeError::Failed(format!(
                "answer {i} is not a JSON object"
            ))),
        };
        return out
            .into_iter()
            .enumerate()
            .map(row)
            .collect::<Result<Vec<_>, _>>()
            .map(NodeOut::Sparse);
    }
    let row = |(i, v)| match v {
        Value::Object(row) => Ok(row),
        _ => Err(NodeError::Failed(format!(
            "answer {i} is not a JSON object"
        ))),
    };
    out.into_iter()
        .enumerate()
        .map(row)
        .collect::<Result<Vec<_>, _>>()
        .map(|rows| NodeOut::Dense(Arc::new(rows)))
}

/// Prefixes a node load/startup error with ``node `<id>`: `` in one place.
#[cfg(feature = "external")]
fn at_node(id: &str, e: Error) -> Error {
    match e {
        Error::Config(m) => Error::Config(format!("node `{id}`: {m}")),
        Error::Secret(m) => Error::Secret(format!("node `{id}`: {m}")),
        Error::Runtime(m) => Error::Runtime(format!("node `{id}`: {m}")),
        other => other,
    }
}

struct GraphNode {
    id: String,
    /// The node that feeds each input port.
    inputs: BTreeMap<String, String>,
    work: Work,
}

/// What the rules of a node do not check on live rows (ADR-0024 D4), for the log.
#[cfg(feature = "validate")]
#[derive(Debug, PartialEq)]
pub(crate) struct Unchecked {
    pub(crate) node: String,
    /// The rules that apply only in `build`.
    pub(crate) build_only: Vec<String>,
    /// The columns that a request may leave out, if the nodes after do not say what they need.
    pub(crate) absent: Vec<String>,
}

/// A packaged graph, with its models in memory.
pub(crate) struct Graph {
    /// One for each node of rules.
    #[cfg(feature = "validate")]
    pub(crate) unchecked: Vec<Unchecked>,
    source: String,
    /// In topological order, without source and sinks.
    nodes: Vec<GraphNode>,
    /// The node that feeds each sink.
    sinks: BTreeMap<String, String>,
}

/// A node that was checked; a model or script is started only when all of them are.
enum Checked {
    Ready(Work),
    Model {
        predictor: Arc<dyn Predictor>,
        columns: Option<Arc<[String]>>,
        artifact: Box<Artifact>,
        dir: PathBuf,
    },
    #[cfg(feature = "external")]
    Script(Box<PreparedScript>),
}

impl Graph {
    /// Loads the nodes of `pkg`. Each model and script keeps `dir`, the owner of the temporary
    /// directory of the package, and scripts run in subdirectories of `work_root` (never inside
    /// the verified package copy).
    ///
    /// # Errors
    ///
    /// Before any model or script process is started: [`Error::Config`] if this build cannot run a
    /// node, if a flavor or script executes code without `trust_unsafe_flavors`, if a flavor has
    /// no predictor, or if a declared environment variable or `command` `${env:...}` is unset or
    /// resolves outside `files`; [`Error::Secret`] if a declared secret cannot be resolved;
    /// [`Error::Runtime`] if a model declares that it reads no columns. Then any [`Error`] of a
    /// predictor or script startup.
    pub(crate) async fn load(
        pkg: InferencePackage,
        dir: Arc<dyn Any + Send + Sync>,
        work_root: &Path,
        predictors: &PredictorRegistry,
        secrets: &dyn SecretProvider,
        trust_unsafe_flavors: bool,
    ) -> Result<Self, Error> {
        #[cfg(feature = "serve-http")]
        let io_input: BTreeSet<String> = pkg
            .io_schema()
            .get("input")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|c| c.get("name").and_then(Value::as_str).map(str::to_owned))
            .collect();
        let InferencePackage {
            nodes,
            order,
            mut steps,
            mut artifacts,
            #[cfg(feature = "external")]
            mut dirs,
            #[cfg(not(feature = "external"))]
            dirs,
            ..
        } = pkg;
        #[cfg(not(feature = "external"))]
        let _ = (work_root, secrets, dirs);
        #[cfg(feature = "validate")]
        let unchecked = order
            .iter()
            .filter_map(|id| {
                let Step::Rules(rules) = &steps.get(id)?.step else {
                    return None;
                };
                let columns = rules.checked_columns();
                Some(Unchecked {
                    node: id.clone(),
                    build_only: rules.build_only(),
                    absent: unrequired(&nodes, &order, &steps, id, columns),
                })
            })
            .collect();
        #[cfg(feature = "serve-http")]
        let mut watched_cols: BTreeMap<String, Option<BTreeSet<String>>> = order
            .iter()
            .filter(|id| {
                matches!(
                    steps.get(id.as_str()).map(|c| &c.step),
                    Some(Step::Check(_))
                )
            })
            .map(|id| (id.clone(), watched(&nodes, &order, &steps, &io_input, id)))
            .collect();
        let (mut source, mut sinks) = (String::new(), BTreeMap::new());
        let mut checked = Vec::new();
        for id in order {
            let node = &nodes[&id];
            let inputs = node.r#in.iter();
            let mut inputs: BTreeMap<_, _> = inputs
                .filter_map(|(port, r)| Some((port.clone(), upstream(r)?.to_owned())))
                .collect();
            if is_source(&node.r#use) {
                source = id;
                continue;
            }
            if is_sink(&node.r#use) {
                sinks.extend(inputs.remove(DATA).map(|up| (id, up)));
                continue;
            }
            let ready = match (steps.remove(&id), artifacts.remove(&id)) {
                (
                    Some(Carried {
                        flavor: Some(flavor),
                        step: Step::Model { input, .. },
                    }),
                    Some((artifact, dir)),
                ) => {
                    if input.as_ref().is_some_and(Vec::is_empty) {
                        return Err(Error::Runtime(format!(
                            "node `{id}`: model `io_schema.input` is empty: nothing to send to the predictor"
                        )));
                    }
                    Checked::Model {
                        predictor: predictors.get(&flavor, trust_unsafe_flavors)?,
                        columns: input.map(|c| c.into_iter().map(|(name, _)| name).collect()),
                        artifact: Box::new(artifact),
                        dir,
                    }
                }
                #[cfg(feature = "preprocess-tabular")]
                (
                    Some(Carried {
                        step: Step::Tabular { .. },
                        ..
                    }),
                    Some((_, dir)),
                ) => Checked::Ready(Work::Tabular(Arc::new(FittedTransform::from_dir(&dir)?))),
                #[cfg(feature = "validate")]
                (
                    Some(Carried {
                        step: Step::Rules(rules),
                        ..
                    }),
                    _,
                ) => Checked::Ready(Work::Rules(rules)),
                (
                    Some(Carried {
                        step: Step::Check(profile),
                        ..
                    }),
                    _,
                ) => {
                    #[cfg(feature = "serve-http")]
                    let work = {
                        let keep = watched_cols.remove(&id).flatten();
                        Work::Monitor(Arc::new(Drift::new(*profile, keep.as_ref(), Some(&id))))
                    };
                    #[cfg(not(feature = "serve-http"))]
                    let work = {
                        let _ = profile;
                        Work::Monitor
                    };
                    Checked::Ready(work)
                }
                #[cfg(feature = "external")]
                (step, artifact)
                    if matches!(
                        step,
                        Some(Carried {
                            step: Step::Rows { .. },
                            ..
                        })
                    ) || (step.is_none() && artifact.is_none() && node.r#use == EXTERNAL) =>
                {
                    if !trust_unsafe_flavors {
                        return Err(Error::Config(format!(
                            "node `{id}` runs its own code (`{EXTERNAL}`): pass --trust-unsafe-flavors"
                        )));
                    }
                    let step = step.map(|c| c.step);
                    let payload_dir = match artifact {
                        Some((_, dir)) => dir,
                        None => dirs.remove(&id).ok_or_else(|| {
                            Error::Runtime(format!("node `{id}`: missing script directory"))
                        })?,
                    };
                    let prep = PreparedScript::prepare(
                        node,
                        step.as_ref(),
                        payload_dir,
                        secrets,
                        &|name| std::env::var(name).ok(),
                    )
                    .map_err(|e| at_node(&id, e))?;
                    Checked::Script(Box::new(prep))
                }
                // `std/external` without the `external` feature.
                _ => {
                    return Err(Error::Config(format!(
                        "this build cannot run `{}` (node `{id}`)",
                        node.r#use
                    )));
                }
            };
            checked.push((id, inputs, ready));
        }

        let mut nodes = Vec::with_capacity(checked.len());
        #[cfg(feature = "external")]
        let mut script_idx = 0usize;
        for (id, inputs, ready) in checked {
            let work = match ready {
                Checked::Ready(work) => work,
                Checked::Model {
                    predictor,
                    columns,
                    artifact,
                    dir: payload,
                } => Work::Model {
                    columns,
                    model: Arc::new(Model {
                        predictor: predictor.load(&artifact, &payload).await?,
                        _dir: Arc::clone(&dir),
                    }),
                },
                #[cfg(feature = "external")]
                Checked::Script(prep) => {
                    let workdir = work_root.join("work").join(format!("{script_idx:03}"));
                    script_idx += 1;
                    let script = prep
                        .start(workdir, Arc::clone(&dir))
                        .await
                        .map_err(|e| at_node(&id, e))?;
                    Work::Script(Box::new(script))
                }
            };
            nodes.push(GraphNode { id, inputs, work });
        }
        Ok(Self {
            #[cfg(feature = "validate")]
            unchecked,
            source,
            nodes,
            sinks,
        })
    }

    /// Passes the rows of a request through every node and returns those for each sink, by id: as
    /// many as `rows`, in the same order (`None` in positions answered `null` by a script), plus
    /// the count of `null` rows produced by each node. No rows run no node. The models are called
    /// through `call`.
    ///
    /// `cancel` is checked before each node, forwarded to scripts (queued requests are never sent),
    /// and checked after the last: an already-started node is not interrupted. After a cancel an
    /// error is a stop.
    ///
    /// # Errors
    ///
    /// The [`Failure`] of the first node that refuses the rows or fails, or the stop.
    pub(crate) async fn process(
        &self,
        rows: Vec<Row>,
        cancel: &CancelToken,
        call: &Call,
    ) -> Result<Output, Failure> {
        let n = rows.len();
        let rows = Batch::Dense(Arc::new(rows));
        if n == 0 {
            let sinks = self
                .sinks
                .keys()
                .map(|id| (id.clone(), rows.clone()))
                .collect();
            return Ok(Output {
                sinks,
                not_ready: BTreeMap::new(),
                #[cfg(feature = "serve-http")]
                drift: BTreeMap::new(),
            });
        }
        // ponytail: the rows of every node stay in memory until the end; drop them after their last
        // reader if the datasets of a batch (#293) need it.
        let mut done: BTreeMap<&str, Batch> = BTreeMap::from([(self.source.as_str(), rows)]);
        let mut not_ready: BTreeMap<String, u64> = BTreeMap::new();
        #[cfg(feature = "serve-http")]
        let mut drift: BTreeMap<String, Flags> = BTreeMap::new();
        for node in &self.nodes {
            if cancel.is_cancelled() {
                return Err(Failure::stopped(&node.id));
            }
            let all_dense = node
                .inputs
                .values()
                .all(|up| matches!(done[up.as_str()], Batch::Dense(_)));
            let (ready, inputs, active_n) = if all_dense {
                let inputs = node
                    .inputs
                    .iter()
                    .filter_map(|(port, up)| match &done[up.as_str()] {
                        Batch::Dense(rows) => Some((port.as_str(), Arc::clone(rows))),
                        Batch::Sparse(_) => None,
                    })
                    .collect();
                (None, inputs, n)
            } else {
                let ready: Vec<usize> = (0..n)
                    .filter(|&i| node.inputs.values().all(|up| done[up.as_str()].is_ready(i)))
                    .collect();
                if ready.is_empty() {
                    done.insert(&node.id, Batch::Sparse(Arc::new(vec![None; n])));
                    continue;
                }
                let active_n = ready.len();
                let inputs = node
                    .inputs
                    .iter()
                    .map(|(port, up)| {
                        let rows = match &done[up.as_str()] {
                            Batch::Dense(rows) if active_n == n => Arc::clone(rows),
                            src => Arc::new(
                                ready.iter().filter_map(|&i| src.row(i).cloned()).collect(),
                            ),
                        };
                        (port.as_str(), rows)
                    })
                    .collect();
                (Some(ready), inputs, active_n)
            };
            let out = match node.work.run(&inputs, active_n, cancel, call).await {
                Err(_) if cancel.is_cancelled() => return Err(Failure::stopped(&node.id)),
                Err(NodeError::Refused { index, why }) => {
                    let index = index.map(|i| ready.as_ref().map_or(i, |r| r[i]));
                    return Err(Failure::refused(&node.id, index, &why));
                }
                #[cfg(feature = "external")]
                Err(NodeError::ScriptError(why)) => {
                    return Err(Failure::script_error(&node.id, &why));
                }
                Err(NodeError::Failed(why)) => return Err(Failure::failed(&node.id, why)),
                Ok(out) => out,
            };
            let result = match out {
                NodeOut::PassThrough {
                    #[cfg(feature = "serve-http")]
                        drift: flags,
                } => {
                    #[cfg(feature = "serve-http")]
                    if let Some(flags) = flags {
                        drift.insert(node.id.clone(), flags);
                    }
                    done[node.inputs[DATA].as_str()].clone()
                }
                NodeOut::Dense(rows) => match ready {
                    None => Batch::Dense(rows),
                    Some(ready) => {
                        let mut full = vec![None; n];
                        for (idx, row) in ready.into_iter().zip(Arc::unwrap_or_clone(rows)) {
                            full[idx] = Some(row);
                        }
                        Batch::Sparse(Arc::new(full))
                    }
                },
                NodeOut::Sparse(out) => {
                    let newly_null = out.iter().filter(|r| r.is_none()).count() as u64;
                    if newly_null > 0 {
                        *not_ready.entry(node.id.clone()).or_default() += newly_null;
                    }
                    match ready {
                        None => Batch::Sparse(Arc::new(out)),
                        Some(ready) => {
                            let mut full = vec![None; n];
                            for (idx, row) in ready.into_iter().zip(out) {
                                full[idx] = row;
                            }
                            Batch::Sparse(Arc::new(full))
                        }
                    }
                }
            };
            done.insert(&node.id, result);
        }
        if cancel.is_cancelled() {
            let last = self.nodes.last().map_or(&self.source, |n| &n.id);
            return Err(Failure::stopped(last));
        }
        let sinks = self
            .sinks
            .iter()
            .map(|(id, up)| (id.clone(), done[up.as_str()].clone()))
            .collect();
        Ok(Output {
            sinks,
            not_ready,
            #[cfg(feature = "serve-http")]
            drift,
        })
    }

    /// Counts the drift checks of `output` into each monitor node's windows and returns the
    /// resulting events per node (only nodes with at least one event).
    #[cfg(feature = "serve-http")]
    pub(crate) fn confirm(&self, output: &Output) -> BTreeMap<String, Vec<Event>> {
        let mut events = BTreeMap::new();
        for node in &self.nodes {
            if let Work::Monitor(drift) = &node.work
                && let Some(flags) = output.drift.get(&node.id)
            {
                let node_events = drift.record(flags);
                if !node_events.is_empty() {
                    events.insert(node.id.clone(), node_events);
                }
            }
        }
        events
    }

    /// The `"nodes"` object of `GET /monitor`: one entry per monitor node, sorted by id.
    #[cfg(feature = "serve-http")]
    pub(crate) fn monitor_report(&self) -> Map<String, Value> {
        let mut nodes = Map::new();
        for node in &self.nodes {
            if let Work::Monitor(drift) = &node.work {
                nodes.insert(node.id.clone(), drift.node_report());
            }
        }
        nodes
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use mallops_core::{ArtifactKind, CancelSource, Manifest};
    use serde_json::json;

    use super::super::block::fixture::{Fixture, col, model};
    use super::*;

    /// Models of one flavor that answer `<payload>:<row received>`; a null is an error, as in the
    /// standard predictors. Counts the loaded models.
    struct Mock {
        flavor: &'static str,
        unsafe_flavor: bool,
        loads: Arc<AtomicUsize>,
    }

    impl Predictor for Mock {
        fn flavors(&self) -> &[&str] {
            std::slice::from_ref(&self.flavor)
        }
        fn executes_code(&self) -> bool {
            self.unsafe_flavor
        }
        fn load<'a>(
            &'a self,
            _: &'a Artifact,
            dir: &'a Path,
        ) -> BoxFuture<'a, Result<Box<dyn LoadedPredictor>, Error>> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            let file = std::fs::read_dir(dir).unwrap().next().unwrap().unwrap();
            let name = std::fs::read_to_string(file.path()).unwrap();
            Box::pin(async { Ok(Box::new(MockModel(name)) as Box<dyn LoadedPredictor>) })
        }
    }

    struct MockModel(String);

    impl LoadedPredictor for MockModel {
        fn predict(&self, _: PredictInput) -> BoxFuture<'_, Result<PredictInput, Error>> {
            unreachable!("the executor sends batches")
        }
        fn predict_batch(
            &self,
            inputs: Vec<PredictInput>,
        ) -> BoxFuture<'_, Result<Vec<PredictInput>, Error>> {
            let answer = |input| match input {
                PredictInput::Json(Value::Object(row)) if !row.values().any(Value::is_null) => {
                    let text = format!("{}:{}", self.0, Value::Object(row));
                    Ok(PredictInput::Json(json!({"prediction": text})))
                }
                _ => Err(Error::Runtime("null feature".into())),
            };
            let out = inputs.into_iter().map(answer).collect();
            Box::pin(async { out })
        }
    }

    /// The flavors `mock` and `mock-unsafe`, and how many models they have loaded.
    fn predictors() -> (PredictorRegistry, Arc<AtomicUsize>) {
        let loads = Arc::new(AtomicUsize::new(0));
        let mut registry = PredictorRegistry::new();
        for (flavor, unsafe_flavor) in [("mock", false), ("mock-unsafe", true)] {
            let loads = Arc::clone(&loads);
            let mock = Mock {
                flavor,
                unsafe_flavor,
                loads,
            };
            registry.register(Arc::new(mock)).unwrap();
        }
        (registry, loads)
    }

    fn rows(rows: Value) -> Vec<Row> {
        serde_json::from_value(rows).unwrap()
    }

    fn node(id: &str, inputs: &[(&str, &str)], work: Work) -> GraphNode {
        let inputs = inputs.iter();
        GraphNode {
            id: id.into(),
            inputs: inputs.map(|(p, up)| ((*p).into(), (*up).into())).collect(),
            work,
        }
    }

    fn mock_model(name: &str, columns: &[&str]) -> Work {
        Work::Model {
            columns: Some(columns.iter().map(|c| (*c).to_owned()).collect()),
            model: Arc::new(Model {
                predictor: Box::new(MockModel(name.into())),
                _dir: Arc::new(()),
            }),
        }
    }

    fn fake(f: impl Fn(&BTreeMap<&str, Rows>) -> Vec<Value> + Send + Sync + 'static) -> Work {
        Work::Fake {
            f: Box::new(f),
            allow_null: false,
        }
    }

    fn fake_script(
        f: impl Fn(&BTreeMap<&str, Rows>) -> Vec<Value> + Send + Sync + 'static,
    ) -> Work {
        Work::Fake {
            f: Box::new(f),
            allow_null: true,
        }
    }

    /// `http` → `nodes` → `out`, which reads the last one.
    fn graph(nodes: Vec<GraphNode>) -> Graph {
        let last = nodes.last().unwrap().id.clone();
        Graph {
            #[cfg(feature = "validate")]
            unchecked: Vec::new(),
            source: "http".into(),
            nodes,
            sinks: BTreeMap::from([("out".into(), last)]),
        }
    }

    /// Calls the model alone.
    fn direct(
        model: Arc<Model>,
        rows: Vec<PredictInput>,
    ) -> BoxFuture<'static, Result<Vec<PredictInput>, Error>> {
        Box::pin(async move { model.predictor.predict_batch(rows).await })
    }

    /// The rows that reach the sink `out`.
    async fn process(g: &Graph, input: Value) -> Result<Value, Failure> {
        let cancel = CancelSource::new().token();
        let mut out = g.process(rows(input), &cancel, &direct).await?;
        assert_eq!(out.sinks.len(), 1);
        Ok(Value::Array(out.sinks.remove("out").unwrap().into_values()))
    }

    /// The `with` of `std/inference` for a chain `http` → `nodes` (id, `use`, `with`) → `out`.
    pub(crate) fn chain(nodes: &[(&str, &str, Option<Value>)]) -> Value {
        let mut all = json!({"http": {"use": "std/source.http", "in": {}, "with": null}});
        let mut up = "http";
        for (id, r#use, with) in nodes {
            all[id] = json!({"use": r#use, "in": {"data": format!("{up}.rows")}});
            if let Some(with) = with {
                all[id]["with"] = with.clone();
            }
            up = id;
        }
        let out = json!({"data": format!("{up}.rows")});
        all["out"] = json!({"use": "std/sink.reply", "in": out, "with": {}});
        json!({"nodes": all})
    }

    /// Packs the graph and loads it back.
    async fn load(
        f: &Fixture,
        with: Value,
        predictors: &PredictorRegistry,
        trust: bool,
    ) -> Result<Graph, Error> {
        let id = f.package(with).await.unwrap().id();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let dest = root.join("package");
        let pkg = InferencePackage::load(&*f.store, &id, &dest).await;
        let secrets = mallops_core::MemorySecretProvider::default();
        Graph::load(
            pkg.unwrap(),
            Arc::new(dir),
            &root,
            predictors,
            &secrets,
            trust,
        )
        .await
    }

    #[tokio::test]
    async fn two_models_rejoin_by_position() {
        let join = fake(|inputs| {
            let pairs = inputs["a"].iter().zip(inputs["b"].iter());
            pairs
                .map(|(a, b)| json!({"a": a["prediction"], "b": b["prediction"]}))
                .collect()
        });
        let g = graph(vec![
            node("model_a", &[(DATA, "http")], mock_model("A", &["x"])),
            node("model_b", &[(DATA, "http")], mock_model("B", &["z"])),
            node("media", &[("a", "model_a"), ("b", "model_b")], join),
        ]);
        let input = json!([{"x": 3, "z": 30}, {"x": 1, "z": 10}, {"x": 2, "z": 20, "w": 0}]);
        assert_eq!(
            process(&g, input).await.unwrap(),
            json!([
                {"a": "A:{\"x\":3}", "b": "B:{\"z\":30}"},
                {"a": "A:{\"x\":1}", "b": "B:{\"z\":10}"},
                {"a": "A:{\"x\":2}", "b": "B:{\"z\":20}"},
            ])
        );
    }

    #[tokio::test]
    async fn a_package_is_loaded_and_run() {
        let mut f = Fixture::new().await;
        let second = model(json!([col("prediction", "string")]));
        f.put("step.model_b", second, &[("b.json", b"b")]).await;
        let with = chain(&[("model_a", "t/model", None), ("model_b", "t/model", None)]);
        let (predictors, loads) = predictors();
        let g = load(&f, with, &predictors, false).await;
        let g = g.unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        let input = json!([{"x": 2.5, "z": 1, "extra": 0}, {"x": 0.5, "z": 2}]);
        assert_eq!(
            process(&g, input).await.unwrap(),
            json!([
                {"prediction": r#"b:{"prediction":"a:{\"x\":2.5,\"z\":1}"}"#},
                {"prediction": r#"b:{"prediction":"a:{\"x\":0.5,\"z\":2}"}"#},
            ])
        );
    }

    #[tokio::test]
    async fn an_answer_that_is_not_one_object_per_row_fails_the_node() {
        for (answer, why) in [
            (json!([{}]), "answered 1 rows for 2"),
            (json!([{}, {}, {}]), "answered 3 rows for 2"),
            (json!([{}, 1]), "answer 1 is not a JSON object"),
            // `null` is allowed only from a script (`allow_null = true`), never from other nodes.
            (json!([{}, null]), "answer 1 is not a JSON object"),
        ] {
            let answer = answer.as_array().unwrap().clone();
            let g = graph(vec![
                node("bad", &[(DATA, "http")], fake(move |_| answer.clone())),
                node("next", &[(DATA, "bad")], fake(|_| panic!("must not run"))),
            ]);
            let e = process(&g, json!([{}, {}])).await.unwrap_err();
            assert_eq!((e.kind, &*e.node), (FailureKind::Failed, "bad"));
            assert_eq!(e.message, format!("node `bad`: {why}"));
        }
    }

    #[tokio::test]
    async fn a_missing_column_is_refused_and_a_null_fails_the_model() {
        let g = graph(vec![node("m", &[(DATA, "http")], mock_model("m", &["x"]))]);
        let e = process(&g, json!([{"x": 1}, {"z": "secret"}]))
            .await
            .unwrap_err();
        assert_eq!((e.kind, e.index), (FailureKind::Refused, Some(1)));
        assert_eq!(e.node, "m");
        assert_eq!(e.message, "row 1 refused by `m`: missing column 'x'");

        let e = process(&g, json!([{"x": null}])).await.unwrap_err();
        assert_eq!((e.kind, e.index), (FailureKind::Failed, None));
        assert!(e.message.contains("null feature"), "{e:?}");
    }

    #[tokio::test]
    async fn a_model_that_declares_no_columns_gets_them_all() {
        let mut f = Fixture::new().await;
        let silent = Manifest::new(ArtifactKind::Model, "json").with_flavor("mock");
        f.put("step.model_a", silent, &[("m", b"m")]).await;
        let with = chain(&[("model_a", "t/model", None)]);
        let g = load(&f, with, &predictors().0, false).await;
        assert_eq!(
            process(&g.unwrap(), json!([{"x": 1, "z": 2}]))
                .await
                .unwrap(),
            json!([{"prediction": "m:{\"x\":1,\"z\":2}"}])
        );
    }

    #[tokio::test]
    async fn a_stop_is_seen_between_two_nodes_and_after_the_last() {
        let cancel = CancelSource::new();
        let token = cancel.token();
        let last = node("last", &[(DATA, "http")], fake(|_| panic!("must not run")));
        let first = fake(move |_| {
            cancel.cancel();
            vec![json!({})]
        });
        let mut g = graph(vec![node("first", &[(DATA, "http")], first), last]);
        let e = g.process(rows(json!([{}])), &token, &direct);
        let e = e.await.unwrap_err();
        assert_eq!((e.kind, &*e.node), (FailureKind::Stopped, "last"));

        let cancel = CancelSource::new();
        let token = cancel.token();
        g.nodes.truncate(1);
        g.sinks.insert("out".into(), "first".into());
        g.nodes[0].work = fake(move |_| {
            cancel.cancel();
            vec![json!({})]
        });
        let e = g.process(rows(json!([{}])), &token, &direct);
        let e = e.await.unwrap_err();
        assert_eq!((e.kind, &*e.node), (FailureKind::Stopped, "first"));
    }

    #[tokio::test]
    async fn a_model_call_given_up_after_a_cancel_is_a_stop() {
        let g = graph(vec![node("m", &[(DATA, "http")], mock_model("m", &["x"]))]);
        for (cancelled, kind) in [(true, FailureKind::Stopped), (false, FailureKind::Failed)] {
            let cancel = CancelSource::new();
            let token = cancel.token();
            let call = move |_, _| -> BoxFuture<'static, _> {
                if cancelled {
                    cancel.cancel();
                }
                Box::pin(async { Err(Error::Runtime("given up".into())) })
            };
            let e = g.process(rows(json!([{"x": 1}])), &token, &call).await;
            let e = e.unwrap_err();
            assert_eq!((e.kind, &*e.node), (kind, "m"));
        }
    }

    #[tokio::test]
    async fn not_ready_rows_skip_downstream_and_remap_refusal_index() {
        // Row 0 is `null`, row 1 is `{"z": 1}` (missing `x` for model `m`), row 2 is `{"x": 2}`.
        let filter = fake_script(|inputs| {
            inputs[DATA]
                .iter()
                .map(|r| {
                    if r.get("skip").is_some() {
                        Value::Null
                    } else {
                        Value::Object(r.clone())
                    }
                })
                .collect()
        });
        let g = graph(vec![
            node("s", &[(DATA, "http")], filter),
            node("m", &[(DATA, "s")], mock_model("M", &["x"])),
        ]);

        // Row 0 -> null, row 1 -> refused at original index 1 (both `index` and `message`).
        let e = process(&g, json!([{"skip": true}, {"z": 1}, {"x": 2}]))
            .await
            .unwrap_err();
        assert_eq!(
            (e.kind, &*e.node, e.index),
            (FailureKind::Refused, "m", Some(1))
        );
        assert_eq!(e.message, "row 1 refused by `m`: missing column 'x'");

        // Mixed ready and not-ready rows keep positions (including asymmetric cases where reversing
        // ready positions would fail) and count `not_ready` on `s` only.
        let cancel = CancelSource::new().token();
        let out = g
            .process(
                rows(json!([{"skip": true}, {"x": 1}, {"x": 2}])),
                &cancel,
                &direct,
            )
            .await
            .unwrap();
        assert_eq!(out.not_ready, BTreeMap::from([("s".into(), 1)]));
        assert_eq!(
            Value::Array(out.sinks["out"].clone().into_values()),
            json!([null, {"prediction": "M:{\"x\":1}"}, {"prediction": "M:{\"x\":2}"}])
        );

        let out = g
            .process(
                rows(json!([{"x": 1}, {"skip": true}, {"x": 2}])),
                &cancel,
                &direct,
            )
            .await
            .unwrap();
        assert_eq!(out.not_ready, BTreeMap::from([("s".into(), 1)]));
        assert_eq!(
            Value::Array(out.sinks["out"].clone().into_values()),
            json!([{"prediction": "M:{\"x\":1}"}, null, {"prediction": "M:{\"x\":2}"}])
        );

        // When no row is ready, downstream nodes do not run at all.
        let g_all_null = graph(vec![
            node("s", &[(DATA, "http")], fake_script(|_| vec![Value::Null])),
            node("never", &[(DATA, "s")], fake(|_| panic!("must not run"))),
        ]);
        let out = g_all_null
            .process(rows(json!([{"x": 1}])), &cancel, &direct)
            .await
            .unwrap();
        assert_eq!(out.not_ready, BTreeMap::from([("s".into(), 1)]));
        assert_eq!(out.sinks["out"].clone().into_values(), [Value::Null]);

        // Multi-input join: neither row has both branches ready, so join does not run.
        let g_join = graph(vec![
            node(
                "a",
                &[(DATA, "http")],
                fake_script(|_| vec![Value::Null, json!({"v": 1})]),
            ),
            node(
                "b",
                &[(DATA, "http")],
                fake_script(|_| vec![json!({"v": 2}), Value::Null]),
            ),
            node(
                "join",
                &[("a", "a"), ("b", "b")],
                fake(|_| panic!("must not run")),
            ),
        ]);
        let out = g_join
            .process(rows(json!([{}, {}])), &cancel, &direct)
            .await
            .unwrap();
        assert_eq!(
            out.not_ready,
            BTreeMap::from([("a".into(), 1), ("b".into(), 1)])
        );
        assert_eq!(
            out.sinks["out"].clone().into_values(),
            [Value::Null, Value::Null]
        );
    }

    #[tokio::test]
    async fn dense_rows_are_shared_without_copying_between_nodes() {
        use std::sync::Mutex;

        let seen_b: Arc<Mutex<Option<Rows>>> = Arc::default();
        let seen_c: Arc<Mutex<Option<Rows>>> = Arc::default();
        let sb = Arc::clone(&seen_b);
        let sc = Arc::clone(&seen_c);
        let g = graph(vec![
            node(
                "b",
                &[(DATA, "http")],
                fake(move |inputs| {
                    *sb.lock().unwrap() = Some(Arc::clone(&inputs[DATA]));
                    vec![json!({"b": 1})]
                }),
            ),
            node(
                "c",
                &[(DATA, "http")],
                fake(move |inputs| {
                    *sc.lock().unwrap() = Some(Arc::clone(&inputs[DATA]));
                    vec![json!({"c": 1})]
                }),
            ),
        ]);
        let cancel = CancelSource::new().token();
        g.process(rows(json!([{"x": 1}])), &cancel, &direct)
            .await
            .unwrap();
        let a = seen_b.lock().unwrap().take().unwrap();
        let b = seen_c.lock().unwrap().take().unwrap();
        assert!(
            Arc::ptr_eq(&a, &b),
            "dense rows must be shared by Arc::clone without copying"
        );
    }

    #[cfg(all(unix, feature = "external"))]
    #[tokio::test]
    async fn script_load_error_names_the_failing_node() {
        let f = Fixture::new().await;
        std::fs::write(
            f.root.path().join("good.sh"),
            "echo '{\"v\":1,\"type\":\"ready\"}'\nwhile read line; do :; done\n",
        )
        .unwrap();
        std::fs::write(f.root.path().join("bad.sh"), "echo B_BOOM >&2\nexit 1\n").unwrap();
        let script = |file: &str| {
            json!({
                "command": ["/bin/sh", format!("./{file}")],
                "files": [file],
                "inputs": {"data": "dataset"},
                "outputs": {},
            })
        };
        let with = chain(&[
            ("first", "std/external", Some(script("good.sh"))),
            ("second", "std/external", Some(script("bad.sh"))),
        ]);
        let err = load(&f, with, &predictors().0, true)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("node `second`:"), "{err}");
        assert!(err.contains("B_BOOM"), "{err}");
    }

    #[tokio::test]
    async fn no_rows_run_no_node() {
        let never = fake(|_| panic!("must not run"));
        let g = graph(vec![node("never", &[(DATA, "http")], never)]);
        assert_eq!(process(&g, json!([])).await.unwrap(), json!([]));
    }

    #[tokio::test]
    async fn what_cannot_run_is_refused_before_any_model_is_loaded() {
        let mut f = Fixture::new().await;
        let reads = json!([col("prediction", "string")]);
        let of = |flavor| model(reads.clone()).with_flavor(flavor);
        f.put("step.code", of("mock-unsafe"), &[("m", b"m")]).await;
        f.put("step.unknown", of("acme"), &[("m", b"m")]).await;
        f.put("step.blind", model(json!([])), &[("m", b"m")]).await;
        let script = json!({
            "command": ["python3", "./clean.py"],
            "files": ["clean.py"],
            "inputs": {"data": "dataset"},
            "outputs": {},
            "columns": ["prediction"],
        });

        let (predictors, loads) = predictors();
        // Each comes after `model_a`, which can run.
        for (id, r#use, with, needle) in [
            ("code", "t/model", None, "--trust-unsafe-flavors"),
            ("unknown", "t/model", None, "no predictor for flavor `acme`"),
            (
                "blind",
                "t/model",
                None,
                "node `blind`: model `io_schema.input` is empty",
            ),
            (
                "clean",
                "std/external",
                Some(script),
                if cfg!(feature = "external") {
                    "--trust-unsafe-flavors"
                } else {
                    "this build cannot run `std/external` (node `clean`)"
                },
            ),
        ] {
            let with = chain(&[("model_a", "t/model", None), (id, r#use, with)]);
            let err = load(&f, with, &predictors, false).await.err().unwrap();
            assert!(err.to_string().contains(needle), "{needle}: {err}");
            assert_eq!(loads.load(Ordering::SeqCst), 0, "{id}");
        }

        let with = chain(&[("model_a", "t/model", None), ("code", "t/model", None)]);
        assert!(load(&f, with, &predictors, true).await.is_ok());
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }

    fn profile_json(window: usize, consecutive: usize, cols: &[(&str, f64, f64)]) -> Vec<u8> {
        let columns: Map<String, Value> = cols
            .iter()
            .map(|(n, lo, hi)| ((*n).into(), json!({"lo": lo, "hi": hi})))
            .collect();
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "method": "quantile",
            "window": window,
            "consecutive": consecutive,
            "max_out": 0.05,
            "columns": columns,
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn invalid_profile_is_refused_with_node_name() {
        let watch_manifest =
            || Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
        // Refused when creating the package.
        for bad in [
            b"{}".as_slice(),
            br#"{"schema_version":1,"method":"quantile","window":0,"consecutive":1,"max_out":0.0,"columns":{}}"#,
        ] {
            let mut f = Fixture::new().await;
            f.put("step.watch", watch_manifest(), &[(crate::PROFILE_FILE, bad)])
                .await;
            let with = chain(&[("watch", "std/monitor.profile", None)]);
            let err = f.package(with).await.unwrap_err().to_string();
            assert!(err.contains("inference.watch"), "{err}");
            assert!(err.contains("profile.json"), "{err}");
        }

        // Refused when loading a tampered package from the store, naming the node.
        let mut f = Fixture::new().await;
        let good = profile_json(10, 1, &[("x", 0.0, 100.0)]);
        f.put(
            "step.watch",
            watch_manifest(),
            &[(crate::PROFILE_FILE, good.as_slice())],
        )
        .await;
        let valid = f
            .package(chain(&[("watch", "std/monitor.profile", None)]))
            .await
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let dir = f
            .store
            .fetch(&valid.id(), &tmp.path().join("tampered"))
            .await
            .unwrap();
        std::fs::write(dir.join("nodes/000").join(crate::PROFILE_FILE), b"{}").unwrap();
        let bad_id = f
            .store
            .put(
                valid.manifest().clone(),
                mallops_core::PayloadSource::Dir(&dir),
            )
            .await
            .unwrap();
        let err = InferencePackage::load(&*f.store, &bad_id, &tmp.path().join("out"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("node `watch`:"), "{err}");
        assert!(err.contains("profile.json"), "{err}");
    }

    #[tokio::test]
    async fn monitor_passes_rows_without_copy_and_counts_only_on_confirm() {
        let mut f = Fixture::new().await;
        let m = Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
        let bytes = profile_json(10, 1, &[("x", 0.0, 100.0)]);
        f.put("step.watch", m, &[(crate::PROFILE_FILE, bytes.as_slice())])
            .await;
        let with = chain(&[("watch", "std/monitor.profile", None)]);
        let mut g = load(&f, with, &predictors().0, false).await.unwrap();
        g.sinks.insert("raw".into(), "http".into());
        let cancel = CancelSource::new().token();
        let input = rows(Value::Array(vec![json!({"x": 200.0}); 10]));
        let out = g.process(input, &cancel, &direct).await.unwrap();
        assert!(
            out.sinks["out"].ptr_eq(&out.sinks["raw"]),
            "monitor node must pass rows through without copying"
        );

        #[cfg(feature = "serve-http")]
        {
            // `process` has no side effects until `confirm` is called.
            assert_eq!(g.monitor_report()["watch"]["rows"], 0);
            assert_eq!(
                g.monitor_report()["watch"]["columns"]["x"]["drifting"],
                false
            );
            let events = g.confirm(&out);
            assert_eq!(
                events.get("watch"),
                Some(&vec![Event {
                    column: "x".into(),
                    drifting: true,
                    out: 1.0,
                    consecutive: 1,
                }])
            );
            assert_eq!(
                g.monitor_report()["watch"]["columns"]["x"]["drifting"],
                true
            );

            // `null` rows from an upstream script do not reach the monitor node.
            let profile: crate::monitor::profile::Profile =
                serde_json::from_slice(&profile_json(10, 1, &[("x", 0.0, 100.0)])).unwrap();
            let filter = fake_script(|inputs| {
                inputs[DATA]
                    .iter()
                    .map(|r| {
                        if r.get("wait").is_some() {
                            Value::Null
                        } else {
                            Value::Object(r.clone())
                        }
                    })
                    .collect()
            });
            let g_null = graph(vec![
                node("s", &[(DATA, "http")], filter),
                node(
                    "watch",
                    &[(DATA, "s")],
                    Work::Monitor(Arc::new(Drift::new(profile, None, Some("watch")))),
                ),
            ]);
            let out = g_null
                .process(
                    rows(json!([{"wait": true}, {"x": 500.0}, {"wait": true}, {"x": 500.0}])),
                    &cancel,
                    &direct,
                )
                .await
                .unwrap();
            assert_eq!(g_null.confirm(&out), BTreeMap::new());
            assert_eq!(g_null.monitor_report()["watch"]["rows"], 2);
            // All-null batch: monitor does not run and counts 0 rows.
            let out = g_null
                .process(
                    rows(json!([{"wait": true}, {"wait": true}])),
                    &cancel,
                    &direct,
                )
                .await
                .unwrap();
            assert_eq!(g_null.confirm(&out), BTreeMap::new());
            assert_eq!(g_null.monitor_report()["watch"]["rows"], 2);
        }
    }

    #[cfg(feature = "serve-http")]
    #[test]
    fn monitor_check_runs_on_a_blocking_thread() {
        use std::task::{Context, Poll, Waker};
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt.block_on(async {
            let profile: crate::monitor::profile::Profile =
                serde_json::from_slice(&profile_json(10, 1, &[("x", 0.0, 100.0)])).unwrap();
            let g = graph(vec![node(
                "watch",
                &[(DATA, "http")],
                Work::Monitor(Arc::new(Drift::new(profile, None, Some("watch")))),
            )]);
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            let gate = tokio::task::spawn_blocking(move || rx.recv());
            let mut fut: BoxFuture<'_, _> = Box::pin(process(&g, json!([{"x": 1.0}])));
            let first = fut.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            assert!(
                matches!(first, Poll::Pending),
                "monitor check ran on the caller task"
            );
            tx.send(()).unwrap();
            gate.await.unwrap().unwrap();
            fut.await.unwrap();
        });
    }

    #[cfg(feature = "validate")]
    fn rules(checks: Value) -> Work {
        let columns = [col("x", "int64"), col("t", "int64")];
        let file = json!({"v": 1, "config": {"checks": checks}, "columns": columns});
        Work::Rules(Arc::new(
            Rules::from_slice(file.to_string().as_bytes()).unwrap(),
        ))
    }

    #[cfg(feature = "validate")]
    #[tokio::test]
    async fn rules_refuse_the_request_and_name_node_and_row() {
        let mut f = Fixture::new().await;
        let config = json!({"min_rows": 9, "checks": {"x": {"min": 0, "unique": true}}});
        f.put_rules("step.validate", config).await;
        let reads = model(json!([col("x", "int64")]));
        f.put("step.m", reads, &[("m", b"m")]).await;
        let with = chain(&[
            ("validate", "std/validate.tabular", None),
            ("m", "t/model", None),
        ]);
        let g = load(&f, with, &predictors().0, false).await.unwrap();

        let e = process(&g, json!([{"x": 1}, {"x": -73}, {"x": -74}]))
            .await
            .unwrap_err();
        assert_eq!((e.kind, e.index), (FailureKind::Refused, Some(1)));
        assert_eq!(e.node, "validate");
        let why = "row 1 refused by `validate`: checks.x.min: check failed";
        assert_eq!(e.message, why);
        // The rules say nothing of a column that is not there: the model does.
        let e = process(&g, json!([{"x": 1}, {}])).await.unwrap_err();
        assert_eq!((&*e.node, e.index), ("m", Some(1)));

        let unchecked = Unchecked {
            node: "validate".into(),
            build_only: vec!["min_rows".into(), "checks.x.unique".into()],
            absent: vec![],
        };
        assert_eq!(g.unchecked, [unchecked]);
    }

    #[cfg(feature = "validate")]
    #[tokio::test]
    async fn rules_pass_the_same_rows_without_a_copy() {
        let work = rules(json!({"x": {"min": 0}}));
        let mut g = graph(vec![node("v", &[(DATA, "http")], work)]);
        g.sinks.insert("raw".into(), "http".into());
        let cancel = CancelSource::new().token();
        let input = rows(json!([{"x": 1, "extra": null}, {}]));
        let out = g.process(input, &cancel, &direct).await.unwrap();
        assert!(out.sinks["out"].ptr_eq(&out.sinks["raw"]));
    }

    #[cfg(feature = "preprocess-tabular")]
    mod tabular {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, StringArray};
        use mallops_core::{Block, BlockOutcome, DraftPayload, Inputs, PayloadSource};

        use super::*;
        use crate::ingest::{read_parquet_batch, write_parquet};
        use crate::preprocess::PreprocessTabular;

        const ROWS: i64 = 8;

        /// `(series, t, y)`: not in order, and the series are mixed.
        fn data() -> Vec<(&'static str, i64, i64)> {
            let t = [5, 0, 7, 2, 6, 1, 4, 3];
            let row = |t| [("a", t, t * t), ("b", 7 - t, 100 - t)];
            t.into_iter().flat_map(row).collect()
        }

        /// Runs `std/preprocess.tabular` on [`data`] and puts its transform (`features`) and a
        /// model that reads its columns (`model_a`) in the fixture. Returns what `build` computed
        /// for each `(series, t)`: the row that the model must receive.
        async fn build(f: &mut Fixture) -> BTreeMap<(String, i64), Value> {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("data.parquet");
            let data = data();
            let batch = RecordBatch::try_from_iter([
                (
                    "s",
                    Arc::new(StringArray::from_iter_values(data.iter().map(|r| r.0))) as ArrayRef,
                ),
                (
                    "t",
                    Arc::new(Int64Array::from_iter_values(data.iter().map(|r| r.1))) as _,
                ),
                (
                    "y",
                    Arc::new(Int64Array::from_iter_values(data.iter().map(|r| r.2))) as _,
                ),
            ])
            .unwrap();
            let cancel = CancelSource::new().token();
            let batches = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
            write_parquet(batches, &file, &file, &cancel).unwrap();
            let manifest = Manifest::new(ArtifactKind::Dataset, "parquet");
            let id = f.store.put(manifest.clone(), PayloadSource::File(&file));
            let input = Artifact::new(id.await.unwrap(), manifest);

            let series = json!({"column": "y", "order_by": "t", "group_by": ["s"]});
            let (mut lag, mut window) = (series.clone(), series);
            lag["lags"] = json!([1, 2]);
            window["size"] = json!(3);
            window["aggs"] = json!(["mean"]);
            let steps = json!([
                {"lag": lag}, {"window": window}, {"split": {"test": 0.25, "by": "t"}},
                {"impute": {"strategy": "mean", "columns": ["y_lag1", "y_lag2", "y_mean3"]}},
            ]);
            let ctx = f.ctx(dir.path(), json!({"target": "y", "steps": steps}));
            let inputs = Inputs::new().with("data", input);
            let out = PreprocessTabular::new().run(&ctx, inputs).await.unwrap();
            let BlockOutcome::Produced(drafts) = out else {
                panic!("skipped");
            };
            let file = |port| match &drafts.get(port).unwrap().payload {
                DraftPayload::File(path) => path.clone(),
                _ => panic!("not a file"),
            };

            let names = ["s", "t", "y_lag1", "y_lag2", "y_mean3"].map(String::from);
            let mut expected = BTreeMap::new();
            for port in ["train", "test"] {
                let batch = read_parquet_batch(&file(port), &cancel).unwrap();
                for row in crate::rows::rows(&batch, &names).unwrap() {
                    let series = row["s"].as_str().unwrap().to_owned();
                    expected.insert((series, row["t"].as_i64().unwrap()), row);
                }
            }
            let transform = std::fs::read(file("transform")).unwrap();
            let manifest = drafts.get("transform").unwrap().manifest.clone();
            let files: [(&str, &[u8]); 1] = [("transform.json", &transform)];
            f.put("step.features", manifest, &files).await;
            let reads = names.map(|n| {
                let ty = match &*n {
                    "s" => "string",
                    "t" => "int64",
                    _ => "float64",
                };
                col(&n, ty)
            });
            f.put("step.model_a", model(json!(reads)), &[("a", b"a")])
                .await;
            expected
        }

        /// All of [`data`]; the target of the last row of each series is what is asked.
        fn request() -> Value {
            let row = |(s, t, y)| {
                let y = if t == ROWS - 1 { Value::Null } else { json!(y) };
                json!({"s": s, "t": t, "y": y, "extra": true})
            };
            data().into_iter().map(row).collect()
        }

        fn features_and_model() -> Value {
            chain(&[
                ("features", "std/preprocess.tabular", None),
                ("model_a", "t/model", None),
            ])
        }

        #[tokio::test]
        async fn past_rows_in_the_request_give_the_values_of_build() {
            let mut f = Fixture::new().await;
            let expected = build(&mut f).await;
            assert_eq!(expected.len(), data().len());
            let g = load(&f, features_and_model(), &predictors().0, false).await;
            let g = g.unwrap();
            let expected: Vec<_> = data()
                .into_iter()
                .map(|(s, t, _)| {
                    json!({"prediction": format!("a:{}", expected[&(s.to_owned(), t)])})
                })
                .collect();
            assert_eq!(process(&g, request()).await.unwrap(), json!(expected));

            // Without the history nothing can be computed, whatever the row.
            let e = process(&g, json!([{"s": "a", "t": 8}])).await.unwrap_err();
            assert_eq!((e.kind, e.index), (FailureKind::Refused, None));
            assert_eq!(e.node, "features");
            let start = "refused by `features`: lag on target `y` needs history rows";
            assert!(e.message.starts_with(start), "{e:?}");

            let e = process(
                &g,
                json!([{"s": "a", "t": 8, "y": 1}, {"s": "a", "t": "secret"}]),
            );
            let e = e.await.unwrap_err();
            assert_eq!((e.kind, e.index), (FailureKind::Refused, Some(1)));
            assert_eq!(
                e.message,
                "row 1 refused by `features`: column 't': expected int64"
            );
        }

        #[tokio::test]
        async fn preprocessing_answers_every_column_but_the_target() {
            let mut f = Fixture::new().await;
            build(&mut f).await;
            let with = chain(&[("features", "std/preprocess.tabular", None)]);
            let g = load(&f, with, &predictors().0, false).await;
            let out = process(&g.unwrap(), request()).await.unwrap();
            let columns: Vec<_> = out[0].as_object().unwrap().keys().collect();
            assert_eq!(columns, ["s", "t", "y_lag1", "y_lag2", "y_mean3"]);
        }

        /// With the only blocking thread busy, no node can finish on the calling task.
        #[test]
        fn rows_are_converted_off_the_runtime() {
            use std::task::{Context, Poll, Waker};
            let rt = tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .build()
                .unwrap();
            rt.block_on(async {
                let mut f = Fixture::new().await;
                build(&mut f).await;
                let with = chain(&[("features", "std/preprocess.tabular", None)]);
                let features = load(&f, with, &predictors().0, false).await;
                let model = mock_model("m", &["t"]);
                let model = graph(vec![node("m", &[(DATA, "http")], model)]);
                let graphs = [
                    features.unwrap(),
                    model,
                    #[cfg(feature = "validate")]
                    graph(vec![node(
                        "v",
                        &[(DATA, "http")],
                        rules(json!({"t": {"min": 0}})),
                    )]),
                ];
                for g in graphs {
                    let (tx, rx) = std::sync::mpsc::channel::<()>();
                    let gate = tokio::task::spawn_blocking(move || rx.recv());
                    let mut fut: BoxFuture<'_, _> = Box::pin(process(&g, request()));
                    let first = fut.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                    let node = &g.nodes[0].id;
                    assert!(matches!(first, Poll::Pending), "{node}: ran on the caller");
                    tx.send(()).unwrap();
                    gate.await.unwrap().unwrap();
                    fut.await.unwrap();
                }
            });
        }

        /// The same transform and model in a package of 0.2, behind the real server.
        #[cfg(feature = "serve-http")]
        #[tokio::test]
        async fn same_predictions_as_the_package_of_0_2() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            use crate::package::PackageBlock;
            use crate::serve::{ServeOptions, Server};

            let mut f = Fixture::new().await;
            build(&mut f).await;
            let predictors = predictors().0;
            let g = load(&f, features_and_model(), &predictors, false).await;

            let wd = tempfile::tempdir().unwrap();
            let step = |id| f.inputs.get(id).unwrap().clone();
            let inputs = Inputs::new()
                .with("model", step("step.model_a"))
                .with("preprocess", step("step.features"));
            let ctx = f.ctx(wd.path(), Value::Null);
            let out = PackageBlock::new().run(&ctx, inputs).await.unwrap();
            let BlockOutcome::Produced(drafts) = out else {
                panic!("skipped");
            };
            let draft = drafts.get("package").unwrap();
            let id = f
                .store
                .put(draft.manifest.clone(), draft.payload.as_source());
            let id = id.await.unwrap();
            let server = Server::load(&*f.store, &id, &predictors, ServeOptions::default());
            let server = server.await.unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let server = tokio::spawn(server.run(listener, std::future::pending()));
            let body = request().to_string();
            let http = format!(
                "POST /predict HTTP/1.1\r\nHost: test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            client.write_all(http.as_bytes()).await.unwrap();
            let mut answer = String::new();
            client.read_to_string(&mut answer).await.unwrap();
            server.abort();
            let (head, body) = answer.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with("HTTP/1.1 200"));
            let old: Value = serde_json::from_str(body).unwrap();
            assert_eq!(old.as_array().unwrap().len(), data().len());
            assert_eq!(process(&g.unwrap(), request()).await.unwrap(), old);
        }
    }
}
