//! `ai.onnx.ml` tree-ensemble ops registered over tract's own (#78): a `TreeEnsembleRegressor`
//! (missing in tract-onnx 0.23) and a `TreeEnsembleClassifier` that also handles binary models.
//! Every ensemble is validated before tract evaluates it (tract indexes the trees unchecked).
//!
//! The parser is adapted from tract-onnx 0.23.11 `src/ops/ml/tree_ensemble_classifier.rs`
//! (<https://github.com/sonos/tract>, Copyright Sonos, MIT OR Apache-2.0).
//
// ponytail: this whole module is a local patch of tract. It exists because tract-onnx 0.23.11 has no
// TreeEnsembleRegressor, rejects binary GradientBoostingClassifier (`base_values` of length 1),
// labels binary RandomForestClassifier always as class 0, decodes BRANCH_GTE as a leaf, and walks
// trees with unchecked indexing (malformed ids = UB or an endless loop). Remove it, and the
// `tract-onnx-opl` dependency, once a sonos/tract release fixes all of these upstream.

use tract_onnx::model::ParsingContext;
use tract_onnx::pb::NodeProto;
use tract_onnx::pb_helpers::AttrTVecType;
use tract_onnx::tract_core::ops::binary::TypedBinOp;
use tract_onnx::tract_core::ops::change_axes::AxisOp;
use tract_onnx::tract_core::ops::logic::comp_gt;
use tract_onnx::tract_core::ops::nn::{Reduce, Reducer};
use tract_onnx::tract_hir::internal::*;
use tract_onnx::tract_hir::ops::array::{Slice, TypedConcat};
use tract_onnx_opl::ml::DirectLookup;
use tract_onnx_opl::ml::tree::{Aggregate, Cmp, TreeEnsemble, TreeEnsembleData};
use tract_onnx_opl::ml::tree_ensemble_classifier::TreeEnsembleClassifier as EvalTrees;

type ParsedOp = (Box<dyn InferenceOp>, Vec<String>);

/// Registers the local tree-ensemble ops into `onnx`, replacing tract's.
pub(super) fn register(onnx: &mut tract_onnx::Onnx) {
    onnx.op_register
        .insert("TreeEnsembleClassifier", classifier);
    onnx.op_register.insert("TreeEnsembleRegressor", regressor);
}

fn classifier(_ctx: &ParsingContext, node: &NodeProto) -> TractResult<ParsedOp> {
    let class_labels = parse_class_labels(node)?;
    let n_classes = class_labels.len();
    let ensemble = parse_ensemble(node, "class", n_classes, Aggregate::Sum)?;
    // Binary layout (as skl2onnx writes it): every leaf adds to class 0, the score of the positive class.
    let binary = n_classes == 2
        && node
            .get_attr_slice::<i64>("class_ids")?
            .iter()
            .all(|&c| c == 0);
    let positive_weights = node
        .get_attr_slice::<f32>("class_weights")?
        .iter()
        .all(|&w| w >= 0.0);
    let base = node.get_attr_opt_vec::<f32>("base_values")?;
    if let Some(base) = &base {
        finite(node, "base_values", base)?;
        let ok = base.len() == n_classes || (binary && base.len() == 1);
        node.expect_attr(
            "base_values",
            ok,
            "one value per class (or one, for a binary model)",
        )?;
    }
    // A binary model has one score: onnxruntime only adds the first base value to it.
    let base = base.map(|b| rctensor1(if binary { &b[..1] } else { &b[..] }));
    let post_transform = match node
        .get_attr_opt::<&str>("post_transform")?
        .unwrap_or("NONE")
    {
        "NONE" => None,
        "SOFTMAX" => Some(PostTransform::Softmax),
        "LOGISTIC" => Some(PostTransform::Logistic),
        other => bail!("TreeEnsembleClassifier: unsupported post_transform {other}"),
    };
    // onnxruntime 1.32 skips SOFTMAX on a single score, and labels LOGISTIC over non-negative weights
    // by raw > 0.5 against the sigmoid: its labels and probabilities disagree, so these are refused.
    if binary {
        match (post_transform, positive_weights) {
            (Some(PostTransform::Softmax), _) => {
                bail!(
                    "TreeEnsembleClassifier: unsupported post_transform SOFTMAX on a binary model"
                )
            }
            (Some(PostTransform::Logistic), true) => bail!(
                "TreeEnsembleClassifier: unsupported post_transform LOGISTIC on a binary model \
                 with non-negative class_weights"
            ),
            _ => {}
        }
    }
    Ok((
        expand(Classifier {
            ensemble,
            class_labels,
            base,
            post_transform,
            binary,
            positive_weights,
        }),
        vec![],
    ))
}

fn regressor(_ctx: &ParsingContext, node: &NodeProto) -> TractResult<ParsedOp> {
    let n_targets: i64 = node.get_attr("n_targets")?;
    node.expect_attr(
        "n_targets",
        n_targets == 1,
        "1 (multi-target regressors are not supported)",
    )?;
    let post_transform = node
        .get_attr_opt::<&str>("post_transform")?
        .unwrap_or("NONE");
    node.expect_attr(
        "post_transform",
        post_transform == "NONE",
        "NONE on a regressor",
    )?;
    // ONNX names it `aggregate_function` (tract 0.23 reads `aggregate`). tract-opl 0.23 starts MIN
    // and MAX from 0.0 instead of the first score, so only SUM and AVERAGE are taken.
    let aggregate = match node
        .get_attr_opt::<&str>("aggregate_function")?
        .unwrap_or("SUM")
    {
        "SUM" => Aggregate::Sum,
        "AVERAGE" => Aggregate::Avg,
        other => bail!("TreeEnsembleRegressor: unsupported aggregate_function {other}"),
    };
    let ensemble = parse_ensemble(node, "target", 1, aggregate)?;
    let base = node.get_attr_opt_vec::<f32>("base_values")?;
    if let Some(base) = &base {
        finite(node, "base_values", base)?;
        node.expect_attr("base_values", base.len() == 1, "one value per target")?;
    }
    Ok((
        expand(Regressor {
            ensemble,
            base: base.map(|b| rctensor1(&b)),
        }),
        vec![],
    ))
}

fn parse_class_labels(node: &NodeProto) -> TractResult<Arc<Tensor>> {
    let ints = node.get_attr_opt_slice::<i64>("classlabels_int64s")?;
    let strs = node.get_attr_opt_tvec::<&str>("classlabels_strings")?;
    match (ints, strs) {
        (Some(ints), None) if !ints.is_empty() => Ok(rctensor1(ints)),
        (None, Some(strs)) if !strs.is_empty() => Ok(rctensor1(
            &strs.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        )),
        _ => bail!(
            "TreeEnsembleClassifier: exactly one non-empty classlabels_int64s or classlabels_strings \
             is needed"
        ),
    }
}

// ponytail: copy of tract's private `parse_nodes_data` plus the B1 checks; drop it when a sonos/tract
// release validates ensembles itself (see the module note).
/// Reads and validates the trees, then packs them in tract-opl's layout. tract-opl evaluates them with
/// unchecked indexing, so nothing reaches [`TreeEnsemble::build`] unless, in every tree, node ids are
/// `0..k`, children point forward inside the tree (no cycles), thresholds and weights are finite and
/// every leaf entry hits a LEAF node and an output `< n_outputs`.
fn parse_ensemble(
    node: &NodeProto,
    leaf: &str,
    n_outputs: usize,
    aggregate: Aggregate,
) -> TractResult<TreeEnsemble> {
    let n_nodes = node.get_attr_slice::<i64>("nodes_featureids")?.len();
    node.expect_attr("nodes_featureids", n_nodes != 0, "at least one node")?;
    let node_ids = ids(node, "nodes_nodeids", n_nodes)?;
    let tree_ids = ids(node, "nodes_treeids", n_nodes)?;
    let feature_ids = ids(node, "nodes_featureids", n_nodes)?;
    let true_ids = ids(node, "nodes_truenodeids", n_nodes)?;
    let false_ids = ids(node, "nodes_falsenodeids", n_nodes)?;
    let values = vec_attr::<f32>(node, "nodes_values", n_nodes)?;
    let nan_is_true = match node.get_attr_opt_vec::<bool>("nodes_missing_value_tracks_true")? {
        Some(v) => {
            node.expect_attr(
                "nodes_missing_value_tracks_true",
                v.len() == n_nodes,
                "one per node",
            )?;
            v
        }
        None => vec![false; n_nodes],
    };
    let modes = vec_attr::<&str>(node, "nodes_modes", n_nodes)?
        .into_iter()
        .map(node_mode)
        .collect::<TractResult<Vec<_>>>()?;

    let attr = |name: &str| format!("{leaf}_{name}");
    let n_leaves = node.get_attr_slice::<i64>(&attr("ids"))?.len();
    node.expect_attr(&attr("ids"), n_leaves != 0, "at least one leaf")?;
    let leaf_node_ids = ids(node, &attr("nodeids"), n_leaves)?;
    let leaf_tree_ids = ids(node, &attr("treeids"), n_leaves)?;
    let leaf_out_ids = ids(node, &attr("ids"), n_leaves)?;
    let leaf_weights = vec_attr::<f32>(node, &attr("weights"), n_leaves)?;
    finite(node, &attr("weights"), &leaf_weights)?;
    node.expect_attr(
        &attr("ids"),
        leaf_out_ids.iter().all(|&c| c < n_outputs),
        "ids below the output count",
    )?;

    // Tree ids run 0, 0, 1, 1, 1, 2…: sorted and contiguous, for nodes and leaves alike.
    let contiguous = |x: &[usize]| {
        x.first() == Some(&0) && x.windows(2).all(|w| w[1] == w[0] || w[1] == w[0] + 1)
    };
    node.expect_attr(
        "nodes_treeids",
        contiguous(&tree_ids),
        "sorted contiguous ids from 0",
    )?;
    node.expect_attr(
        &attr("treeids"),
        contiguous(&leaf_tree_ids),
        "sorted contiguous ids from 0",
    )?;
    node.expect(
        tree_ids.last() == leaf_tree_ids.last(),
        "same trees for nodes and leaves",
    )?;
    let mut tree_sizes = vec![0usize; tree_ids.last().map_or(0, |&t| t + 1)];
    for &t in &tree_ids {
        tree_sizes[t] += 1;
    }

    let mut node_order: Vec<usize> = (0..n_nodes).collect();
    node_order.sort_by_key(|&ix| (tree_ids[ix], node_ids[ix]));
    let mut leaf_order: Vec<usize> = (0..n_leaves).collect();
    leaf_order.sort_by_key(|&ix| (leaf_tree_ids[ix], leaf_node_ids[ix]));

    let mut trees: Vec<u32> = vec![];
    let mut nodes: Vec<u32> = vec![];
    let mut leaves: Vec<u32> = vec![];
    let mut current_tree = None;
    let (mut root, mut next_id, mut in_leaf_ix, mut max_feature) = (0u32, 0usize, 0usize, 0usize);
    for n in node_order {
        let (tree_id, node_id) = (tree_ids[n], node_ids[n]);
        if current_tree != Some(tree_id) {
            current_tree = Some(tree_id);
            root = u32::try_from(nodes.len() / 5)?;
            trees.push(root);
            next_id = 0;
        }
        node.expect_attr("nodes_nodeids", node_id == next_id, "ids 0..k in each tree")?;
        next_id += 1;
        let row = if let Some(mode) = modes[n] {
            let k = tree_sizes[tree_id];
            for (name, child) in [
                ("nodes_truenodeids", true_ids[n]),
                ("nodes_falsenodeids", false_ids[n]),
            ] {
                node.expect_attr(
                    name,
                    node_id < child && child < k,
                    "a later node of the same tree",
                )?;
            }
            node.expect_attr("nodes_values", values[n].is_finite(), "finite thresholds")?;
            max_feature = max_feature.max(feature_ids[n]);
            [
                u32::try_from(feature_ids[n])?,
                child_row(root, true_ids[n])?,
                child_row(root, false_ids[n])?,
                values[n].to_bits(),
                (0x0100 * u32::from(nan_is_true[n])) | mode as u32,
            ]
        } else {
            let start = u32::try_from(leaves.len() / 2)?;
            while let Some(&ix) = leaf_order.get(in_leaf_ix)
                && (leaf_tree_ids[ix], leaf_node_ids[ix]) == (tree_id, node_id)
            {
                leaves.extend([u32::try_from(leaf_out_ids[ix])?, leaf_weights[ix].to_bits()]);
                in_leaf_ix += 1;
            }
            [start, u32::try_from(leaves.len() / 2)?, 0, 0, 0]
        };
        nodes.extend(row);
    }
    node.expect_attr(
        &attr("nodeids"),
        in_leaf_ix == n_leaves,
        "every entry on a LEAF node",
    )?;

    let n_rows = nodes.len() / 5;
    let n_leaf_rows = leaves.len() / 2;
    let data = TreeEnsembleData {
        trees: rctensor1(&trees),
        nodes: tensor1(&nodes).into_shape(&[n_rows, 5])?.into_arc_tensor(),
        leaves: tensor1(&leaves)
            .into_shape(&[n_leaf_rows, 2])?
            .into_arc_tensor(),
    };
    TreeEnsemble::build(data, max_feature, n_outputs, aggregate)
}

fn node_mode(mode: &str) -> TractResult<Option<Cmp>> {
    Ok(Some(match mode {
        "BRANCH_LEQ" => Cmp::LessEqual,
        "BRANCH_LT" => Cmp::Less,
        "BRANCH_GT" => Cmp::Greater,
        "BRANCH_EQ" => Cmp::Equal,
        "BRANCH_NEQ" => Cmp::NotEqual,
        "LEAF" => return Ok(None),
        // tract-opl 0.23 decodes Cmp::GreaterEqual (6) as a leaf (`Cmp::try_from` takes 1..=5).
        _ => bail!("tree ensemble: unsupported node mode {mode}"),
    }))
}

fn vec_attr<'a, T: AttrTVecType<'a>>(
    node: &'a NodeProto,
    attr: &str,
    n: usize,
) -> TractResult<Vec<T>> {
    let v: Vec<T> = node.get_attr_vec(attr)?;
    node.expect_attr(attr, v.len() == n, || {
        format!("length {n}, got {}", v.len())
    })?;
    Ok(v)
}

/// Reads ids as `i64` (tract's `usize` reader truncates on 32-bit targets), refusing negatives.
fn ids(node: &NodeProto, attr: &str, n: usize) -> TractResult<Vec<usize>> {
    vec_attr::<i64>(node, attr, n)?
        .into_iter()
        .map(|i| {
            usize::try_from(i).map_err(|_| format_err!("{attr}: negative or too large id {i}"))
        })
        .collect()
}

fn child_row(root: u32, child: usize) -> TractResult<u32> {
    root.checked_add(u32::try_from(child)?)
        .ok_or_else(|| format_err!("tree ensemble: too many nodes"))
}

fn finite(node: &NodeProto, attr: &str, v: &[f32]) -> TractResult<()> {
    node.expect_attr(attr, v.iter().all(|x| x.is_finite()), "finite values")
}

/// Wires the raw scores `[N, n_outputs]` (trees, plus base values), after checking that the
/// ensemble's feature ids fit the input (tract-opl only checks it when evaluating).
fn wire_scores(
    ensemble: &TreeEnsemble,
    base: Option<&Arc<Tensor>>,
    prefix: &str,
    model: &mut TypedModel,
    input: OutletId,
) -> TractResult<OutletId> {
    if let Some(Ok(n_features)) = model.outlet_fact(input)?.shape.last().map(TDim::to_usize) {
        ensemble.check_n_features(n_features)?;
    }
    let mut scores = model.wire_node(
        format!("{prefix}.trees"),
        EvalTrees {
            ensemble: ensemble.clone(),
        },
        &[input],
    )?[0];
    if let Some(base) = base {
        let base = model.add_const(
            format!("{prefix}.base"),
            (**base).clone().broadcast_into_rank(2)?,
        )?;
        scores = model.wire_node(
            format!("{prefix}.base_values"),
            tract_onnx::tract_core::ops::math::add(),
            &[scores, base],
        )?[0];
    }
    Ok(scores)
}

#[derive(Clone, Copy, Debug)]
enum PostTransform {
    Softmax,
    Logistic,
}

#[derive(Clone, Debug)]
struct Regressor {
    ensemble: TreeEnsemble,
    base: Option<Arc<Tensor>>,
}

impl Expansion for Regressor {
    fn name(&self) -> StaticName {
        "TreeEnsembleRegressor".into()
    }

    fn rules<'r, 'p: 'r, 's: 'r>(
        &'s self,
        s: &mut Solver<'r>,
        inputs: &'p [TensorProxy],
        outputs: &'p [TensorProxy],
    ) -> InferenceResult {
        check_input_arity(inputs, 1)?;
        check_output_arity(outputs, 1)?;
        s.equals(&inputs[0].rank, 2)?;
        s.equals(&outputs[0].datum_type, DatumType::F32)?;
        s.equals(&outputs[0].rank, 2)?;
        s.equals(&outputs[0].shape[0], &inputs[0].shape[0])?;
        s.equals(&outputs[0].shape[1], self.ensemble.n_classes().to_dim())?;
        Ok(())
    }

    fn wire(
        &self,
        prefix: &str,
        model: &mut TypedModel,
        inputs: &[OutletId],
    ) -> TractResult<TVec<OutletId>> {
        Ok(tvec!(wire_scores(
            &self.ensemble,
            self.base.as_ref(),
            prefix,
            model,
            inputs[0]
        )?))
    }
}

// ponytail: tract's `TreeEnsembleClassifier` expansion with the binary path rewritten; drop it when a
// sonos/tract release labels binary forests like onnxruntime and accepts one base value (module note).
#[derive(Clone, Debug)]
struct Classifier {
    ensemble: TreeEnsemble,
    class_labels: Arc<Tensor>,
    base: Option<Arc<Tensor>>,
    post_transform: Option<PostTransform>,
    /// One score per row (the positive class), see [`classifier`].
    binary: bool,
    /// All leaf weights are `>= 0`: with `NONE`, a binary score is a probability, not a margin.
    positive_weights: bool,
}

impl Classifier {
    fn post_transform(
        &self,
        prefix: &str,
        model: &mut TypedModel,
        x: OutletId,
    ) -> TractResult<OutletId> {
        Ok(match self.post_transform {
            None => x,
            Some(PostTransform::Softmax) => tract_onnx::tract_hir::ops::nn::LayerSoftmax::new(
                1, false,
            )
            .wire(&format!("{prefix}.softmax"), model, &[x])?[0],
            Some(PostTransform::Logistic) => model.wire_node(
                format!("{prefix}.logistic"),
                tract_onnx::tract_core::ops::nn::sigmoid(),
                &[x],
            )?[0],
        })
    }

    /// Maps winning class indices `[N, 1]` to the labels `[N]`.
    fn labels(
        &self,
        prefix: &str,
        model: &mut TypedModel,
        winners: OutletId,
    ) -> TractResult<OutletId> {
        let ix = model.wire_node(format!("{prefix}.rm_axis"), AxisOp::Rm(1), &[winners])?;
        let ix = model.wire_node(
            format!("{prefix}.casted"),
            tract_onnx::tract_core::ops::cast::cast(DatumType::I32),
            &ix,
        )?;
        // Indices are always in range; the fallback is the first label (`zero_dt` fails on strings).
        let fallback = self.class_labels.nth(0)?.into_arc_tensor();
        let lookup = DirectLookup::new(self.class_labels.clone(), fallback)?;
        Ok(model.wire_node(format!("{prefix}.labels"), lookup, &ix)?[0])
    }
}

impl Expansion for Classifier {
    fn name(&self) -> StaticName {
        "TreeEnsembleClassifier".into()
    }

    fn nboutputs(&self) -> TractResult<usize> {
        Ok(2)
    }

    fn rules<'r, 'p: 'r, 's: 'r>(
        &'s self,
        s: &mut Solver<'r>,
        inputs: &'p [TensorProxy],
        outputs: &'p [TensorProxy],
    ) -> InferenceResult {
        check_input_arity(inputs, 1)?;
        check_output_arity(outputs, 2)?;
        s.equals(&inputs[0].rank, 2)?;
        s.equals(&outputs[0].datum_type, self.class_labels.datum_type())?;
        s.equals(&outputs[1].datum_type, DatumType::F32)?;
        s.equals(&outputs[0].rank, 1)?;
        s.equals(&outputs[1].rank, 2)?;
        s.equals(&outputs[0].shape[0], &inputs[0].shape[0])?;
        s.equals(&outputs[1].shape[0], &inputs[0].shape[0])?;
        s.equals(&outputs[1].shape[1], self.class_labels.len().to_dim())?;
        Ok(())
    }

    fn wire(
        &self,
        prefix: &str,
        model: &mut TypedModel,
        inputs: &[OutletId],
    ) -> TractResult<TVec<OutletId>> {
        let scores = wire_scores(&self.ensemble, self.base.as_ref(), prefix, model, inputs[0])?;
        if !self.binary {
            let probs = self.post_transform(prefix, model, scores)?;
            let argmax = Reduce::new(tvec!(1), Reducer::ArgMax(false));
            let winners = model.wire_node(format!("{prefix}.argmax"), argmax, &[probs])?[0];
            return Ok(tvec!(self.labels(prefix, model, winners)?, probs));
        }
        // Binary, as onnxruntime: label 1 iff the raw score is > 0.5 when it is a probability (NONE,
        // all weights >= 0, e.g. random forest), > 0 when it is a log-odds (LOGISTIC, e.g. GBC) or a
        // margin (NONE with negative weights). The negative class gets 1 - p, or -raw for a margin.
        let raw = model.wire_node(format!("{prefix}.raw"), Slice::new(1, 0, 1), &[scores])?[0];
        let threshold = if self.positive_weights { 0.5f32 } else { 0.0 };
        let threshold =
            model.add_const(format!("{prefix}.threshold"), rctensor2(&[[threshold]]))?;
        let winners = model.wire_node(
            format!("{prefix}.gt"),
            TypedBinOp(comp_gt(), None),
            &[raw, threshold],
        )?[0];
        let labels = self.labels(prefix, model, winners)?;
        let p = self.post_transform(prefix, model, raw)?;
        let q = if self.post_transform.is_none() && !self.positive_weights {
            model.wire_node(
                format!("{prefix}.negated"),
                tract_onnx::tract_core::ops::math::neg(),
                &[p],
            )?[0]
        } else {
            let one = model.add_const(format!("{prefix}.one"), rctensor2(&[[1f32]]))?;
            model.wire_node(
                format!("{prefix}.complement"),
                tract_onnx::tract_core::ops::math::sub(),
                &[one, p],
            )?[0]
        };
        let probs = model.wire_node(
            format!("{prefix}.probabilities"),
            TypedConcat::new(1),
            &[q, p],
        )?[0];
        Ok(tvec!(labels, probs))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use tract_onnx::pb::{ModelProto, NodeProto};
    use tract_onnx::prelude::*;
    use tract_onnx::tract_hir::infer::Factoid;

    const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/onnx");

    fn onnx() -> tract_onnx::Onnx {
        let mut onnx = tract_onnx::onnx();
        super::register(&mut onnx);
        onnx
    }

    fn proto(name: &str) -> ModelProto {
        onnx()
            .proto_model_for_path(format!("{FIXTURES}/{name}.onnx"))
            .unwrap()
    }

    /// Parses `proto` and optimizes it with a symbolic batch `[N, 4]`, as the predictor does.
    fn optimize(proto: &ModelProto) -> TractResult<TypedModel> {
        let model = onnx().model_for_proto_model(proto)?;
        let dt = model.input_fact(0)?.datum_type.concretize().unwrap();
        let n = model.symbols.sym("N");
        model
            .with_input_fact(
                0,
                InferenceFact::dt_shape(dt, tvec!(n.to_dim(), 4.to_dim())),
            )?
            .into_optimized()
    }

    fn flat(v: &Value) -> Vec<Value> {
        match v {
            Value::Array(items) => items.iter().flat_map(flat).collect(),
            other => vec![other.clone()],
        }
    }

    fn values(t: &TValue) -> Vec<Value> {
        match t.datum_type() {
            DatumType::I64 => t
                .to_plain_array_view::<i64>()
                .unwrap()
                .iter()
                .map(|&v| v.into())
                .collect(),
            DatumType::String => t
                .to_plain_array_view::<String>()
                .unwrap()
                .iter()
                .map(|v| v.as_str().into())
                .collect(),
            _ => {
                let t = t.cast_to::<f64>().unwrap();
                t.to_plain_array_view::<f64>()
                    .unwrap()
                    .iter()
                    .map(|&v| v.into())
                    .collect()
            }
        }
    }

    #[test]
    fn tree_models_match_onnxruntime() {
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(format!("{FIXTURES}/expected.json")).unwrap(),
        )
        .unwrap();
        for name in [
            "gbr",
            "gbr_f64",
            "rf_reg",
            "rf_avg",
            "gbc",
            "rf_bin",
            "bin_none_neg",
            "rf_multi",
            "rf_str",
        ] {
            let case = &expected["models"][name];
            let model = optimize(&proto(name)).unwrap();
            let dt = model.input_fact(0).unwrap().datum_type;
            let rows: Vec<f64> = flat(&case["rows"])
                .iter()
                .map(|v| v.as_f64().unwrap())
                .collect();
            let input = tract_ndarray::Array2::from_shape_vec((rows.len() / 4, 4), rows)
                .unwrap()
                .into_tensor();
            let outputs = model
                .into_runnable()
                .unwrap()
                .run(tvec!(input.cast_to_dt(dt).unwrap().into_owned().into()))
                .unwrap();
            let names = case["outputs"].as_array().unwrap();
            assert_eq!(outputs.len(), names.len(), "{name}");
            for (out, spec) in outputs.iter().zip(names) {
                let (got, want) = (
                    values(out),
                    flat(&case["outputs_ort"][spec["name"].as_str().unwrap()]),
                );
                assert_eq!(got.len(), want.len(), "{name}");
                for (g, w) in got.iter().zip(&want) {
                    match (g.as_f64(), w.as_f64()) {
                        (Some(g), Some(w)) => assert!((g - w).abs() <= 1e-6, "{name}: {g} vs {w}"),
                        _ => assert_eq!(g, w, "{name}"),
                    }
                }
            }
        }
    }

    #[test]
    fn incoherent_binary_post_transforms_are_errors() {
        // onnxruntime's labels disagree with its probabilities on these (see gen.py).
        for (name, needle) in [("bin_softmax", "SOFTMAX"), ("bin_logistic_pos", "LOGISTIC")] {
            let err = format!("{:?}", optimize(&proto(name)).expect_err(name));
            assert!(err.contains(needle), "{name}: {err}");
        }
    }

    fn tree_node(proto: &mut ModelProto) -> &mut NodeProto {
        let graph = proto.graph.as_mut().unwrap();
        graph
            .node
            .iter_mut()
            .find(|n| n.op_type.starts_with("TreeEnsemble"))
            .unwrap()
    }

    /// Error (debug chain) from loading fixture `name` after `edit` on its tree-ensemble node.
    fn broken(name: &str, edit: impl FnOnce(&mut NodeProto)) -> String {
        let mut proto = proto(name);
        edit(tree_node(&mut proto));
        format!(
            "{:?}",
            optimize(&proto).expect_err("malformed ensemble must not load")
        )
    }

    fn attr<'a>(node: &'a mut NodeProto, name: &str) -> &'a mut tract_onnx::pb::AttributeProto {
        node.attribute.iter_mut().find(|a| a.name == name).unwrap()
    }

    /// Sets string attribute `name`, adding it when the fixture leaves it at its default.
    fn set_s(node: &mut NodeProto, name: &str, value: &str) {
        if !node.attribute.iter().any(|a| a.name == name) {
            let r#type = tract_onnx::pb::attribute_proto::AttributeType::String as i32;
            node.attribute.push(tract_onnx::pb::AttributeProto {
                name: name.into(),
                r#type,
                ..Default::default()
            });
        }
        attr(node, name).s = value.as_bytes().to_vec();
    }

    /// Sets float list attribute `name`, adding it when the fixture leaves it at its default.
    fn set_f(node: &mut NodeProto, name: &str, values: &[f32]) {
        if !node.attribute.iter().any(|a| a.name == name) {
            let r#type = tract_onnx::pb::attribute_proto::AttributeType::Floats as i32;
            node.attribute.push(tract_onnx::pb::AttributeProto {
                name: name.into(),
                r#type,
                ..Default::default()
            });
        }
        attr(node, name).floats = values.to_vec();
    }

    /// Drops the leaf entries (`target_*` attributes) of the last tree.
    fn drop_last_tree_leaves(n: &mut NodeProto) {
        let trees = attr(n, "target_treeids").ints.clone();
        let last = *trees.iter().max().unwrap();
        let keep: Vec<bool> = trees.iter().map(|&t| t != last).collect();
        for a in n
            .attribute
            .iter_mut()
            .filter(|a| a.name.starts_with("target_"))
        {
            let mut k = keep.iter();
            if a.floats.is_empty() {
                a.ints.retain(|_| *k.next().unwrap());
            } else {
                a.floats.retain(|_| *k.next().unwrap());
            }
        }
    }

    /// Index of the first branch node whose id is not 0 (0: the first root).
    fn branch(node: &NodeProto, non_root: bool) -> usize {
        let modes = &node
            .attribute
            .iter()
            .find(|a| a.name == "nodes_modes")
            .unwrap()
            .strings;
        let ids = &node
            .attribute
            .iter()
            .find(|a| a.name == "nodes_nodeids")
            .unwrap()
            .ints;
        (0..ids.len())
            .find(|&i| modes[i] != b"LEAF" && (ids[i] != 0) == non_root)
            .unwrap()
    }

    #[test]
    fn malformed_ensembles_are_errors() {
        type Edit = fn(&mut NodeProto);
        let cases: [(&str, &str, Edit); 31] = [
            ("rf_reg", "nodes_truenodeids", |n| {
                let i = branch(n, false);
                attr(n, "nodes_truenodeids").ints[i] = 10_000;
            }),
            ("rf_reg", "nodes_falsenodeids", |n| {
                let i = branch(n, true);
                attr(n, "nodes_falsenodeids").ints[i] = 0; // back to the root: a cycle
            }),
            ("rf_reg", "BRANCH_GTE", |n| {
                let i = branch(n, false);
                attr(n, "nodes_modes").strings[i] = b"BRANCH_GTE".to_vec();
            }),
            ("rf_reg", "nodes_nodeids", |n| {
                attr(n, "nodes_nodeids").ints[1] = 0
            }),
            ("rf_reg", "nodes_values", |n| {
                let i = branch(n, false);
                attr(n, "nodes_values").floats[i] = f32::NAN;
            }),
            ("rf_reg", "Invalid input shape", |n| {
                let i = branch(n, false);
                attr(n, "nodes_featureids").ints[i] = 4;
            }),
            ("rf_reg", "aggregate_function", |n| {
                set_s(n, "aggregate_function", "MEDIAN")
            }),
            ("rf_reg", "aggregate_function", |n| {
                set_s(n, "aggregate_function", "MIN")
            }),
            ("rf_reg", "aggregate_function", |n| {
                set_s(n, "aggregate_function", "MAX")
            }),
            ("rf_reg", "post_transform", |n| {
                set_s(n, "post_transform", "LOGISTIC")
            }),
            ("rf_multi", "class_ids", |n| {
                attr(n, "class_ids").ints[0] = 3
            }),
            ("gbc", "class_weights", |n| {
                attr(n, "class_weights").floats[0] = f32::INFINITY
            }),
            // Class labels: missing, both kinds, empty.
            ("rf_multi", "classlabels", |n| {
                n.attribute.retain(|a| a.name != "classlabels_int64s")
            }),
            ("rf_multi", "classlabels", |n| {
                n.attribute.push(tract_onnx::pb::AttributeProto {
                    name: "classlabels_strings".into(),
                    r#type: tract_onnx::pb::attribute_proto::AttributeType::Strings as i32,
                    strings: vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
                    ..Default::default()
                });
            }),
            ("rf_multi", "classlabels", |n| {
                attr(n, "classlabels_int64s").ints.clear()
            }),
            ("rf_str", "classlabels", |n| {
                attr(n, "classlabels_strings").strings.clear()
            }),
            // Classifier base_values and post_transform.
            ("gbc", "base_values", |n| {
                attr(n, "base_values").floats[0] = f32::NAN
            }),
            ("gbc", "base_values", |n| set_f(n, "base_values", &[0.0; 3])),
            ("rf_multi", "post_transform", |n| {
                set_s(n, "post_transform", "PROBIT")
            }),
            // Regressor n_targets and base_values.
            ("rf_reg", "n_targets", |n| attr(n, "n_targets").i = 2),
            ("rf_reg", "base_values", |n| {
                set_f(n, "base_values", &[f32::NAN])
            }),
            ("rf_reg", "base_values", |n| {
                set_f(n, "base_values", &[0.0, 0.0])
            }),
            // Structure.
            ("rf_reg", "at least one node", |n| {
                attr(n, "nodes_featureids").ints.clear()
            }),
            ("rf_reg", "length", |n| {
                attr(n, "nodes_values").floats.pop();
            }),
            ("rf_reg", "one per node", |n| {
                attr(n, "nodes_missing_value_tracks_true").ints.pop();
            }),
            ("rf_reg", "at least one leaf", |n| {
                attr(n, "target_ids").ints.clear()
            }),
            ("rf_reg", "nodes_treeids", |n| {
                attr(n, "nodes_treeids").ints[0] = 1
            }),
            ("rf_reg", "target_treeids", |n| {
                attr(n, "target_treeids").ints[0] = 1
            }),
            ("rf_reg", "same trees", drop_last_tree_leaves),
            ("rf_reg", "negative or too large id", |n| {
                let i = branch(n, false);
                attr(n, "nodes_featureids").ints[i] = -1;
            }),
            ("rf_reg", "every entry on a LEAF", |n| {
                attr(n, "target_nodeids").ints[0] = 0 // the root, a branch
            }),
        ];
        for (name, needle, edit) in cases {
            let err = broken(name, edit);
            assert!(err.contains(needle), "{name}: expected `{needle}` in {err}");
        }
    }
}
