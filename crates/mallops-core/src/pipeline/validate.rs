//! The single-pass pipeline validator behind [`PipelineConfig::validate`].

use std::collections::{BTreeMap, BTreeSet};

use super::sections::{self, Expanded};
use super::{ValidatedNode, ValidatedPipeline};
use crate::config::{BlockConfig, PipelineConfig, Transport};
use crate::{
    ArtifactKind, Block, BlockRegistry, Error, Port, ResolvedPorts, Stage, ValidationError,
};
use std::sync::Arc;

/// A node whose block is known, is not a serve block, and whose config and ports validated.
pub(super) struct Resolved {
    pub block: Arc<dyn Block>,
    pub ports: ResolvedPorts,
}

/// The errors in `e`, returned by `validate_config`/`resolve_ports`: paths are relative to `with`.
///
/// An empty `Error::Validation` still yields one error: a failing block never passes.
pub(super) fn block_errors(e: Error) -> Vec<ValidationError> {
    match e {
        Error::Validation(v) if !v.is_empty() => v,
        Error::Validation(_) => vec![ValidationError::new(
            "",
            "block reported a validation failure without details",
        )],
        other => vec![ValidationError::new("", other.to_string())],
    }
}

/// `blocks.<id>.with`, or `blocks.<id>.with.<path>` if `path` is not empty.
pub(super) fn with_path(id: &str, path: &str) -> String {
    let dot = if path.is_empty() { "" } else { "." };
    format!("blocks.{id}.with{dot}{path}")
}

/// Maps an error from `validate_config`/`resolve_ports` to paths under `blocks.<id>.with`.
fn with_errors(id: &str, e: Error) -> impl Iterator<Item = ValidationError> {
    block_errors(e)
        .into_iter()
        .map(move |e| ValidationError::new(with_path(id, &e.path), e.message))
}

/// Whether `id` is a valid node id; reports it if not.
pub(super) fn check_id(id: &str, errs: &mut Vec<ValidationError>) -> bool {
    let valid = is_valid_id(id);
    if !valid {
        errs.push(ValidationError::new(
            format!("blocks.{id}"),
            format!("invalid node id `{id}`: use only letters, digits, `_` and `-`"),
        ));
    }
    valid
}

/// The block of the definition `id`; reports it if the file cannot use it.
pub(super) fn lookup(
    id: &str,
    cfg: &BlockConfig,
    registry: &BlockRegistry,
    errs: &mut Vec<ValidationError>,
) -> Option<Arc<dyn Block>> {
    let name = cfg.r#use.to_string();
    let message = if name == sections::BLOCK {
        format!("`{name}` cannot be used directly: write the section `inference`")
    } else if let Some(block) = registry.get(&cfg.r#use) {
        return Some(block);
    } else {
        format!("unknown block `{name}`")
    };
    errs.push(ValidationError::new(format!("blocks.{id}.use"), message));
    None
}

/// Checks the configuration of the node `id` and resolves its ports.
pub(super) fn resolve(
    id: &str,
    with: &serde_json::Value,
    block: Arc<dyn Block>,
    errs: &mut Vec<ValidationError>,
) -> Option<Resolved> {
    let ports = block
        .validate_config(with)
        .and_then(|()| block.resolve_ports(with));
    match ports {
        Ok(ports) => Some(Resolved { block, ports }),
        Err(e) => {
            errs.extend(with_errors(id, e));
            None
        }
    }
}

/// Splits `<node>.<output>` at the first dot; both parts must be non-empty.
pub(super) fn split_ref(r: &str) -> Option<(&str, &str)> {
    r.split_once('.')
        .filter(|(n, p)| !n.is_empty() && !p.is_empty())
}

/// Node ids are `[A-Za-z0-9_-]+`: no `.` (it separates `<node>.<output>`), no spaces.
fn is_valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn describe(p: &Port) -> String {
    format!(
        "kind `{}`, formats {:?}, flavors {:?}",
        p.kind.as_str(),
        p.formats,
        p.flavors
    )
}

type Adjacency<'a> = BTreeMap<&'a str, BTreeSet<&'a str>>;

/// The edges of a graph of nodes, in both directions.
#[derive(Default)]
pub(super) struct Edges<'a> {
    pub fwd: Adjacency<'a>,
    pub bwd: Adjacency<'a>,
}

impl<'a> Edges<'a> {
    pub fn add(&mut self, up: &'a str, down: &'a str) {
        self.fwd.entry(up).or_default().insert(down);
        self.bwd.entry(down).or_default().insert(up);
    }
}

/// `n` and the nodes reachable from it in `adj`.
pub(super) fn reach<'a>(n: &'a str, adj: &Adjacency<'a>) -> BTreeSet<&'a str> {
    let mut seen = BTreeSet::from([n]);
    let mut stack = vec![n];
    while let Some(x) = stack.pop() {
        for &y in adj.get(x).into_iter().flatten() {
            if seen.insert(y) {
                stack.push(y);
            }
        }
    }
    seen
}

/// Returns the strongly connected component of `n` (reachable both ways).
fn scc<'a>(n: &'a str, edges: &Edges<'a>) -> BTreeSet<&'a str> {
    reach(n, &edges.fwd)
        .intersection(&reach(n, &edges.bwd))
        .copied()
        .collect()
}

/// Topological order of `ids` (Kahn, ties by id) and the cycles that keep nodes out of it. Every
/// node of `edges` must be in `ids`.
pub(super) fn sort<'a>(
    ids: impl Iterator<Item = &'a str>,
    edges: &Edges<'a>,
) -> (Vec<&'a str>, Vec<BTreeSet<&'a str>>) {
    let Edges { fwd, bwd } = edges;
    let mut indeg: BTreeMap<&str, usize> = ids
        .map(|k| (k, bwd.get(k).map_or(0, BTreeSet::len)))
        .collect();
    let mut ready: BTreeSet<&str> = indeg
        .iter()
        .filter(|(_, d)| **d == 0)
        .map(|(k, _)| *k)
        .collect();
    let mut order: Vec<&str> = Vec::new();
    while let Some(n) = ready.pop_first() {
        order.push(n);
        for &m in fwd.get(n).into_iter().flatten() {
            if let Some(d) = indeg.get_mut(m) {
                *d -= 1;
                if *d == 0 {
                    ready.insert(m);
                }
            }
        }
    }
    let mut cycles = Vec::new();
    let mut seen: BTreeSet<&str> = order.iter().copied().collect();
    for &n in indeg.keys() {
        if seen.contains(n) {
            continue;
        }
        let comp = scc(n, edges);
        seen.extend(&comp);
        let self_loop = fwd.get(n).is_some_and(|s| s.contains(n));
        if comp.len() > 1 || self_loop {
            cycles.push(comp);
        }
    }
    (order, cycles)
}

fn cycle_message(cycle: &BTreeSet<&str>) -> String {
    let list: Vec<_> = cycle.iter().map(|c| format!("`{c}`")).collect();
    if let [n] = &list[..] {
        format!("dependency cycle: node {n} depends on itself")
    } else {
        format!("dependency cycle between nodes {}", list.join(", "))
    }
}

/// The error for `cycle`, at the first connection of `section` that is part of it. `ins` gives
/// the connections that the user wrote for a node.
pub(super) fn cycle_error<'c>(
    section: &str,
    cycle: &BTreeSet<&str>,
    ins: impl Fn(&str) -> Option<&'c BTreeMap<String, String>>,
) -> ValidationError {
    let path = cycle.iter().find_map(|id| {
        let (port, _) = ins(id)?
            .iter()
            .find(|(_, r)| split_ref(r).is_some_and(|(up, _)| cycle.contains(up)))?;
        Some(format!("{section}.{id}.{port}"))
    });
    ValidationError::new(
        path.unwrap_or_else(|| section.to_owned()),
        cycle_message(cycle),
    )
}

impl PipelineConfig {
    /// Validates this pipeline against `registry` without running any block.
    ///
    /// One pass, all errors aggregated; nodes of the result are in topological order
    /// (Kahn, ties broken by node id). With the section `inference` they include the automatic
    /// node `inference`, which makes the package.
    ///
    /// # Errors
    ///
    /// [`Error::Validation`] with every problem found, each with a dotted path
    /// (e.g. `build.eval.test`, `blocks.eval.with.gate.min`, `inference.model.data`; with
    /// `version: 1`, `blocks.eval.in.test` and `serve.package`).
    pub fn validate(&self, registry: &BlockRegistry) -> Result<ValidatedPipeline, Error> {
        let mut errs: Vec<ValidationError> = Vec::new();

        if let Err(m) = self.check_version() {
            return Err(Error::validation("version", m));
        }
        let v1 = self.version == 1;
        if v1 {
            for (section, set) in [
                ("build", self.build.is_some()),
                (sections::NODE, self.inference.is_some()),
            ] {
                if set {
                    errs.push(ValidationError::new(section, "needs `version: 2`"));
                }
            }
            // The rest would be about connections that are in the wrong place.
            if !errs.is_empty() {
                return Err(Error::Validation(errs));
            }
        }

        // 1. blocks, `with:` config and ports.
        let Expanded {
            nodes,
            mut ok,
            warnings,
        } = if v1 {
            self.blocks_as_nodes(registry, &mut errs)
        } else {
            sections::expand(self, registry, &mut errs)?
        };
        let wire_path = |id: &str, port: &str| {
            if v1 {
                format!("blocks.{id}.in.{port}")
            } else {
                format!("build.{id}.{port}")
            }
        };

        // 2. wiring.
        let mut edges = Edges::default();
        for (id, cfg) in &nodes {
            for (port, r) in &cfg.r#in {
                let path = wire_path(id, port);
                let Some((up, out)) = split_ref(r) else {
                    errs.push(ValidationError::new(
                        path,
                        format!("invalid reference `{r}`: expected `<node>.<output>`"),
                    ));
                    continue;
                };
                if !nodes.contains_key(up) {
                    if self.build.as_ref().is_some_and(|s| s.contains_key(up)) {
                        continue; // reported at `build.<up>`
                    }
                    errs.push(ValidationError::new(
                        path,
                        format!("unknown upstream node `{up}`"),
                    ));
                    continue;
                }
                edges.add(up, id);
                // no cascading errors: nodes absent from `ok` (unknown block, serve block, failed
                // `validate_config`/`resolve_ports`) skip every check that needs their ports.
                let input = ok
                    .get(id.as_str())
                    .map(|n| (n, n.ports.inputs.iter().find(|p| p.name == port.as_str())));
                if let Some((_, None)) = input {
                    errs.push(ValidationError::new(
                        path.clone(),
                        format!("input port `{port}` is not declared by the block"),
                    ));
                }
                let Some(up_node) = ok.get(up) else { continue };
                let Some(output) = up_node.ports.outputs.iter().find(|p| p.name == out) else {
                    errs.push(ValidationError::new(
                        path,
                        format!("unknown output port `{out}` on node `{up}`"),
                    ));
                    continue;
                };
                if let Some((_, Some(inp))) = input {
                    let dims = inp.mismatches(output);
                    if !dims.is_empty() {
                        errs.push(ValidationError::new(
                            path,
                            format!(
                                "{} mismatch: `{r}` produces {}, input `{port}` accepts {}",
                                dims.join("+"),
                                describe(output),
                                describe(inp)
                            ),
                        ));
                    }
                }
            }
            if let Some(n) = ok.get(id.as_str()) {
                for p in n.ports.inputs.iter().filter(|p| p.required) {
                    if !cfg.r#in.contains_key(&*p.name) {
                        errs.push(ValidationError::new(
                            wire_path(id, &p.name),
                            "required input is not connected",
                        ));
                    }
                }
            }
        }

        // 3. topological order (Kahn, ties by id) and cycles.
        let (order, cycles) = sort(nodes.keys().map(String::as_str), &edges);
        for cycle in &cycles {
            errs.push(if v1 {
                let first = cycle.first().copied().unwrap_or_default();
                ValidationError::new(format!("blocks.{first}"), cycle_message(cycle))
            } else {
                // Never at the automatic node, which is not in the file.
                let automatic = |id: &str| self.inference.is_some() && id == sections::NODE;
                cycle_error("build", cycle, |id| {
                    nodes.get(id).filter(|_| !automatic(id)).map(|n| &n.r#in)
                })
            });
        }

        // 4. serve.package.
        if let Some(serve) = self.serve.as_ref().filter(|_| v1) {
            let path = "serve.package";
            match split_ref(&serve.package) {
                None => errs.push(ValidationError::new(
                    path,
                    format!(
                        "invalid reference `{}`: expected `<node>.<output>`",
                        serve.package
                    ),
                )),
                Some((node, _)) if !self.blocks.contains_key(node) => {
                    errs.push(ValidationError::new(path, format!("unknown node `{node}`")))
                }
                Some((node, out)) => {
                    if let Some(n) = ok.get(node) {
                        match n.ports.outputs.iter().find(|p| p.name == out) {
                            None => errs.push(ValidationError::new(
                                path,
                                format!("unknown output port `{out}` on node `{node}`"),
                            )),
                            Some(p) if p.kind != ArtifactKind::Package => {
                                errs.push(ValidationError::new(
                                    path,
                                    format!(
                                        "`{}` has kind `{}`, expected `package`",
                                        serve.package,
                                        p.kind.as_str()
                                    ),
                                ));
                            }
                            Some(_) => {}
                        }
                    }
                }
            }
            if serve.transport == Transport::Mqtt && serve.mqtt.is_none() {
                errs.push(ValidationError::new(
                    "serve.mqtt",
                    "`serve.transport: mqtt` requires a `serve.mqtt` section",
                ));
            }
        }

        // 5. register.
        if let Some(reg) = &self.register {
            if v1 && self.serve.is_none() {
                errs.push(ValidationError::new(
                    "register",
                    "needs a `serve:` section (its package is the one registered)",
                ));
            }
            if !v1 && self.inference.is_none() {
                errs.push(ValidationError::new(
                    "register",
                    "needs the section `inference` (its package is the one registered)",
                ));
            }
            if let Err(e) = crate::models::validate_name(&reg.model) {
                errs.push(ValidationError::new("register.model", e.to_string()));
            }
        }

        if !errs.is_empty() {
            return Err(Error::Validation(errs));
        }
        // No errors: every node resolved and `order` covers all of them.
        let nodes = order
            .into_iter()
            .filter_map(|id| {
                let r = ok.remove(id)?;
                Some(ValidatedNode {
                    id: id.to_owned(),
                    block: r.block,
                    config: nodes.get(id)?.clone(),
                    ports: r.ports,
                })
            })
            .collect();
        Ok(ValidatedPipeline {
            config: self.clone(),
            nodes,
            warnings,
        })
    }

    /// The nodes of a `version: 1` file: every block is one, with its connections.
    fn blocks_as_nodes(
        &self,
        registry: &BlockRegistry,
        errs: &mut Vec<ValidationError>,
    ) -> Expanded {
        let mut out = Expanded {
            nodes: self.blocks.clone(),
            ..Expanded::default()
        };
        for (id, cfg) in &self.blocks {
            if !check_id(id, errs) {
                continue;
            }
            let Some(block) = lookup(id, cfg, registry, errs) else {
                continue;
            };
            if block.spec().stage == Stage::Serve {
                errs.push(ValidationError::new(
                    format!("blocks.{id}.use"),
                    format!(
                        "`{}` is a serve block: serve is not a DAG node, use the top-level `serve:`",
                        cfg.r#use
                    ),
                ));
                continue;
            }
            if let Some(r) = resolve(id, &cfg.with, block, errs) {
                out.ok.insert(id.clone(), r);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{BlockConfig, ServeConfig};
    use crate::{BlockOutcome, BoxFuture, Context, Inputs};

    /// Block whose `run` panics: validation must never call it.
    struct T {
        spec: crate::BlockSpec,
        cfg_err: Option<fn() -> Error>,
        ports_err: Option<fn() -> Error>,
        /// Output flavor taken from `with.flavor` when set.
        dynamic: bool,
    }

    impl Block for T {
        fn spec(&self) -> &crate::BlockSpec {
            &self.spec
        }
        fn validate_config(&self, _: &serde_json::Value) -> Result<(), Error> {
            self.cfg_err.map_or(Ok(()), |f| Err(f()))
        }
        fn resolve_ports(&self, c: &serde_json::Value) -> Result<ResolvedPorts, Error> {
            if let Some(f) = self.ports_err {
                return Err(f());
            }
            let mut r = ResolvedPorts::from(&self.spec);
            if self.dynamic {
                let f = c["flavor"].as_str().unwrap_or("none").to_owned();
                r.outputs = vec![Port::new("out", ArtifactKind::Model).with_flavor(f)];
            }
            Ok(r)
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            panic!("validate must never run a block")
        }
    }

    fn t(id: &'static str, stage: Stage, ins: Vec<Port>, outs: Vec<Port>) -> T {
        let mut spec = crate::BlockSpec::new(id, "1", stage);
        spec.inputs = ins;
        spec.outputs = outs;
        T {
            spec,
            cfg_err: None,
            ports_err: None,
            dynamic: false,
        }
    }

    fn ds(n: &'static str) -> Port {
        Port::new(n, ArtifactKind::Dataset)
    }

    fn registry() -> BlockRegistry {
        let mut r = BlockRegistry::new();
        let blocks = [
            t("t/src", Stage::Ingest, vec![], vec![ds("out")]),
            t("t/mid", Stage::Preprocess, vec![ds("in")], vec![ds("out")]),
            t(
                "t/two",
                Stage::Preprocess,
                vec![ds("a"), ds("b")],
                vec![ds("out")],
            ),
            t(
                "t/opt",
                Stage::Preprocess,
                vec![ds("in").optional()],
                vec![ds("out")],
            ),
            t(
                "t/model",
                Stage::Train,
                vec![],
                vec![
                    Port::new("out", ArtifactKind::Model)
                        .with_format("onnx")
                        .with_flavor("tabular"),
                ],
            ),
            t(
                "t/wantonnx",
                Stage::Evaluate,
                vec![Port::new("in", ArtifactKind::Model).with_format("onnx")],
                vec![],
            ),
            t(
                "t/wantpt",
                Stage::Evaluate,
                vec![Port::new("in", ArtifactKind::Model).with_format("pt")],
                vec![],
            ),
            t(
                "t/wantvision",
                Stage::Evaluate,
                vec![Port::new("in", ArtifactKind::Model).with_flavor("vision")],
                vec![],
            ),
            t(
                "t/wantptvision",
                Stage::Evaluate,
                vec![
                    Port::new("in", ArtifactKind::Model)
                        .with_format("pt")
                        .with_flavor("vision"),
                ],
                vec![],
            ),
            t(
                "t/rawmodel",
                Stage::Train,
                vec![],
                vec![Port::new("out", ArtifactKind::Model)],
            ),
            t(
                "t/pkg",
                Stage::Package,
                vec![],
                vec![Port::new("out", ArtifactKind::Package)],
            ),
            t("t/serve", Stage::Serve, vec![], vec![]),
        ];
        for b in blocks {
            r.register(Arc::new(b)).unwrap();
        }
        let mut d = t(
            "t/dyn",
            Stage::Train,
            vec![],
            vec![Port::new("out", ArtifactKind::Model)],
        );
        d.dynamic = true;
        r.register(Arc::new(d)).unwrap();
        let mut c = t("t/badcfg", Stage::Evaluate, vec![], vec![]);
        c.cfg_err = Some(|| Error::validation("gate.min", "must be >= 0"));
        r.register(Arc::new(c)).unwrap();
        let mut c = t("t/rootcfg", Stage::Evaluate, vec![], vec![]);
        c.cfg_err = Some(|| Error::validation("", "bad"));
        r.register(Arc::new(c)).unwrap();
        let mut c = t("t/other", Stage::Evaluate, vec![], vec![]);
        c.cfg_err = Some(|| Error::Config("boom".into()));
        r.register(Arc::new(c)).unwrap();
        let mut c = t("t/portsfail", Stage::Evaluate, vec![ds("in")], vec![]);
        c.ports_err = Some(|| Error::Config("bad ports".into()));
        r.register(Arc::new(c)).unwrap();
        let mut c = t("t/emptycfg", Stage::Evaluate, vec![], vec![]);
        c.cfg_err = Some(|| Error::Validation(vec![]));
        r.register(Arc::new(c)).unwrap();
        let mut c = t("t/emptyports", Stage::Evaluate, vec![], vec![]);
        c.ports_err = Some(|| Error::Validation(vec![]));
        r.register(Arc::new(c)).unwrap();
        let mut c = t(
            "t/bothfail",
            Stage::Evaluate,
            vec![ds("in")],
            vec![ds("out")],
        );
        c.cfg_err = Some(|| Error::validation("x", "bad"));
        c.ports_err = Some(|| Error::Config("bad ports".into()));
        r.register(Arc::new(c)).unwrap();
        r
    }

    fn node(use_: &str, ins: &[(&str, &str)]) -> BlockConfig {
        BlockConfig {
            r#use: use_.parse().unwrap(),
            r#in: ins
                .iter()
                .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
                .collect(),
            with: serde_json::Value::Null,
            cache: None,
            seed: None,
        }
    }

    fn pipe(nodes: Vec<(&str, BlockConfig)>, serve: Option<&str>) -> PipelineConfig {
        PipelineConfig {
            version: 1,
            name: "p".into(),
            store: Default::default(),
            lineage: Default::default(),
            blocks: nodes.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            serve: serve.map(|p| ServeConfig {
                package: p.into(),
                host: "h".into(),
                port: 1,
                transport: Default::default(),
                mqtt: None,
            }),
            build: None,
            inference: None,
            resolved_with: Default::default(),
            register: None,
            triggers: None,
        }
    }

    fn errors(p: &PipelineConfig) -> Vec<ValidationError> {
        match p.validate(&registry()) {
            Err(Error::Validation(v)) => v,
            other => panic!("expected validation errors, got {other:?}"),
        }
    }

    fn paths(p: &PipelineConfig) -> Vec<String> {
        errors(p).into_iter().map(|e| e.path).collect()
    }

    fn msg(p: &PipelineConfig, path: &str) -> String {
        errors(p)
            .into_iter()
            .find(|e| e.path == path)
            .unwrap()
            .message
    }

    #[test]
    fn validate_rejects_invalid_node_ids() {
        for bad in ["prep.v2", "a b", ""] {
            let p = pipe(vec![(bad, node("t/src", &[]))], None);
            let path = format!("blocks.{bad}");
            assert_eq!(paths(&p), std::slice::from_ref(&path), "id `{bad}`");
            assert!(msg(&p, &path).contains("invalid node id"), "id `{bad}`");
        }
        let p = pipe(vec![("Prep_1-b", node("t/src", &[]))], None);
        assert!(p.validate(&registry()).is_ok());
    }

    #[test]
    fn validate_ok_topological_order_with_id_tiebreak() {
        let p = pipe(
            vec![
                ("z", node("t/src", &[])),
                ("a", node("t/mid", &[("in", "z.out")])),
                ("m", node("t/src", &[])),
                ("b", node("t/mid", &[("in", "a.out")])),
            ],
            None,
        );
        let v = p.validate(&registry()).unwrap();
        let ids: Vec<_> = v.nodes().iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, ["m", "z", "a", "b"]);
        assert!(v.config().serve.is_none());
    }

    #[test]
    fn validate_ok_with_serve_and_optional_input_unconnected() {
        let p = pipe(
            vec![("o", node("t/opt", &[])), ("pkg", node("t/pkg", &[]))],
            Some("pkg.out"),
        );
        assert_eq!(
            p.validate(&registry())
                .unwrap()
                .config()
                .serve
                .as_ref()
                .unwrap()
                .package,
            "pkg.out"
        );
    }

    #[test]
    fn validate_self_loop() {
        let p = pipe(vec![("a", node("t/mid", &[("in", "a.out")]))], None);
        let e = errors(&p);
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].path, "blocks.a");
        assert!(e[0].message.contains("itself"));
    }

    #[test]
    fn validate_two_node_cycle_one_error_on_first_node() {
        let p = pipe(
            vec![
                ("b", node("t/mid", &[("in", "a.out")])),
                ("a", node("t/mid", &[("in", "b.out")])),
            ],
            None,
        );
        let e = errors(&p);
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].path, "blocks.a");
        assert!(e[0].message.contains("`a`") && e[0].message.contains("`b`"));
    }

    #[test]
    fn validate_three_node_cycle_with_tail_and_second_cycle() {
        let p = pipe(
            vec![
                ("a", node("t/mid", &[("in", "c.out")])),
                ("b", node("t/mid", &[("in", "a.out")])),
                ("c", node("t/mid", &[("in", "b.out")])),
                ("0_tail", node("t/mid", &[("in", "c.out")])),
                ("x", node("t/mid", &[("in", "y.out")])),
                ("y", node("t/mid", &[("in", "x.out")])),
            ],
            None,
        );
        let e = errors(&p);
        assert_eq!(paths(&p), ["blocks.a", "blocks.x"]);
        assert!(
            ["`a`", "`b`", "`c`"]
                .iter()
                .all(|n| e[0].message.contains(n))
        );
        assert!(!e[0].message.contains("tail"));
    }

    #[test]
    fn validate_unknown_block_and_unknown_namespace() {
        let p = pipe(
            vec![("a", node("t/nope", &[])), ("b", node("zz/src", &[]))],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.use", "blocks.b.use"]);
        assert!(msg(&p, "blocks.a.use").contains("t/nope"));
    }

    #[test]
    fn validate_serve_stage_block_in_blocks() {
        let p = pipe(vec![("s", node("t/serve", &[]))], None);
        assert_eq!(paths(&p), ["blocks.s.use"]);
    }

    #[test]
    fn validate_unknown_upstream_node_and_output_port() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("a", node("t/mid", &[("in", "ghost.out")])),
                ("b", node("t/mid", &[("in", "src.nope")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in", "blocks.b.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").contains("ghost"));
        assert!(msg(&p, "blocks.b.in.in").contains("nope"));
    }

    #[test]
    fn validate_reference_without_dot_or_empty_parts() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("a", node("t/mid", &[("in", "src")])),
                ("b", node("t/mid", &[("in", ".out")])),
                ("c", node("t/mid", &[("in", "src.")])),
            ],
            None,
        );
        assert_eq!(
            paths(&p),
            ["blocks.a.in.in", "blocks.b.in.in", "blocks.c.in.in"]
        );
        assert!(msg(&p, "blocks.a.in.in").contains("<node>.<output>"));
    }

    #[test]
    fn validate_reference_splits_at_first_dot() {
        // node `src` exists, output port named `out.x` does not.
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("a", node("t/mid", &[("in", "src.out.x")])),
            ],
            None,
        );
        assert!(msg(&p, "blocks.a.in.in").contains("`out.x`"));
    }

    #[test]
    fn validate_unknown_input_port() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                (
                    "a",
                    node("t/mid", &[("in", "src.out"), ("extra", "src.out")]),
                ),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.extra"]);
    }

    #[test]
    fn validate_missing_required_input() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("a", node("t/two", &[("a", "src.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.b"]);
    }

    #[test]
    fn validate_port_mismatch_kind() {
        let p = pipe(
            vec![
                ("m", node("t/model", &[])),
                ("a", node("t/mid", &[("in", "m.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").starts_with("kind mismatch"));
    }

    #[test]
    fn validate_port_mismatch_format() {
        let p = pipe(
            vec![
                ("m", node("t/model", &[])),
                ("a", node("t/wantpt", &[("in", "m.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").starts_with("format mismatch"));
        let ok = pipe(
            vec![
                ("m", node("t/model", &[])),
                ("a", node("t/wantonnx", &[("in", "m.out")])),
            ],
            None,
        );
        assert!(ok.validate(&registry()).is_ok());
    }

    #[test]
    fn validate_port_mismatch_flavor() {
        let p = pipe(
            vec![
                ("m", node("t/model", &[])),
                ("a", node("t/wantvision", &[("in", "m.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").starts_with("flavor mismatch"));
    }

    #[test]
    fn validate_port_mismatch_format_and_flavor_together() {
        let p = pipe(
            vec![
                ("m", node("t/model", &[])),
                ("a", node("t/wantptvision", &[("in", "m.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").starts_with("format+flavor mismatch"));
    }

    #[test]
    fn validate_unconstrained_output_does_not_satisfy_constrained_input() {
        let p = pipe(
            vec![
                ("m", node("t/rawmodel", &[])),
                ("a", node("t/wantonnx", &[("in", "m.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").starts_with("format mismatch"));
    }

    #[test]
    fn validate_dynamic_flavor_from_resolve_ports() {
        let mut d = node("t/dyn", &[]);
        d.with = serde_json::json!({"flavor": "tabular"});
        let p = pipe(
            vec![
                ("d", d.clone()),
                ("a", node("t/wantvision", &[("in", "d.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.a.in.in"]);
        assert!(msg(&p, "blocks.a.in.in").starts_with("flavor mismatch"));
        d.with = serde_json::json!({"flavor": "vision"});
        let p = pipe(
            vec![("d", d), ("a", node("t/wantvision", &[("in", "d.out")]))],
            None,
        );
        assert!(p.validate(&registry()).is_ok());
    }

    #[test]
    fn validate_config_error_paths_are_prefixed() {
        let p = pipe(
            vec![
                ("e", node("t/badcfg", &[])),
                ("r", node("t/rootcfg", &[])),
                ("o", node("t/other", &[])),
            ],
            None,
        );
        assert_eq!(
            paths(&p),
            ["blocks.e.with.gate.min", "blocks.o.with", "blocks.r.with"]
        );
        assert!(msg(&p, "blocks.o.with").contains("boom"));
    }

    #[test]
    fn validate_resolve_ports_failure_and_no_cascade() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                // ports unresolved: no input-port/required errors, only the with error.
                ("f", node("t/portsfail", &[("whatever", "src.out")])),
                // downstream of an unresolved node: its own checks are skipped too.
                ("n", node("t/nope", &[("in", "src.out")])),
                ("a", node("t/mid", &[("in", "n.out")])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.f.with", "blocks.n.use"]);
    }

    #[test]
    fn validate_register_needs_serve_and_valid_name() {
        use crate::config::RegisterConfig;
        let nodes = || vec![("pkg", node("t/pkg", &[]))];
        let reg = |m: &str| Some(RegisterConfig { model: m.into() });
        let mut p = pipe(nodes(), None);
        p.register = reg("churn");
        let e = errors(&p);
        assert!(e.iter().any(|e| e.path == "register"), "{e:?}");
        let mut p = pipe(nodes(), Some("pkg.out"));
        p.register = reg("Bad Name");
        let e = errors(&p);
        assert!(e.iter().any(|e| e.path == "register.model"), "{e:?}");
        p.register = reg("churn");
        assert!(p.validate(&registry()).is_ok());
    }

    #[test]
    fn validate_serve_package_errors() {
        let base = |s| {
            pipe(
                vec![("src", node("t/src", &[])), ("pkg", node("t/pkg", &[]))],
                Some(s),
            )
        };
        assert_eq!(paths(&base("ghost.out")), ["serve.package"]);
        assert!(msg(&base("ghost.out"), "serve.package").contains("ghost"));
        assert!(msg(&base("pkg.nope"), "serve.package").contains("nope"));
        assert!(msg(&base("src.out"), "serve.package").contains("expected `package`"));
        assert!(msg(&base("nodot"), "serve.package").contains("<node>.<output>"));
        assert!(base("pkg.out").validate(&registry()).is_ok());
    }

    #[test]
    fn validate_serve_mqtt_requires_mqtt_section() {
        let mut p = pipe(vec![("pkg", node("t/pkg", &[]))], Some("pkg.out"));
        p.serve.as_mut().unwrap().transport = Transport::Mqtt;
        assert_eq!(paths(&p), ["serve.mqtt"]);
        assert!(msg(&p, "serve.mqtt").contains("serve.mqtt"));

        let mqtt = serde_json::from_value(serde_json::json!({
            "connection": { "url": "mqtt://127.0.0.1", "client_id": "edge-01" },
            "request_topic": "sensors/+",
        }))
        .unwrap();
        p.serve.as_mut().unwrap().mqtt = Some(mqtt);
        assert!(p.validate(&registry()).is_ok());
    }

    #[test]
    fn validate_aggregates_three_distinct_errors_without_running() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("a", node("t/nope", &[])),
                ("b", node("t/two", &[("a", "src.out")])),
                ("c", node("t/mid", &[("in", "ghost.out")])),
            ],
            None,
        );
        assert_eq!(
            paths(&p),
            ["blocks.a.use", "blocks.b.in.b", "blocks.c.in.in"]
        );
        match p.validate(&registry()) {
            Err(Error::Validation(v)) => assert_eq!(v.len(), 3),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn validate_never_runs_block_even_on_success() {
        // every registry block panics in `run`; a successful validation must not reach it.
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("a", node("t/mid", &[("in", "src.out")])),
            ],
            None,
        );
        assert!(p.validate(&registry()).is_ok());
    }

    #[test]
    fn validate_empty_validation_error_still_fails() {
        let p = pipe(
            vec![
                ("c", node("t/emptycfg", &[])),
                ("p", node("t/emptyports", &[])),
            ],
            None,
        );
        assert_eq!(paths(&p), ["blocks.c.with", "blocks.p.with"]);
        assert!(msg(&p, "blocks.c.with").contains("without details"));
    }

    #[test]
    fn validate_config_failure_skips_ports_and_does_not_cascade() {
        // both validate_config and resolve_ports fail: one error, and nothing downstream.
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("f", node("t/bothfail", &[("in", "src.out")])),
                ("a", node("t/mid", &[("in", "f.out")])),
            ],
            Some("f.out"),
        );
        assert_eq!(paths(&p), ["blocks.f.with.x"]);
    }

    #[test]
    fn validate_serve_block_with_edges_does_not_cascade() {
        let p = pipe(
            vec![
                ("src", node("t/src", &[])),
                ("s", node("t/serve", &[("in", "src.out")])),
                ("a", node("t/mid", &[("in", "s.out")])),
            ],
            Some("s.out"),
        );
        assert_eq!(paths(&p), ["blocks.s.use"]);
    }
}
