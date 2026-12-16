//! `std/join`: combine two Parquet datasets on one or more key columns (inner or left hash join).
//!
//! Both inputs are read into memory (like the other Arrow v0.1 blocks). Null keys never match (SQL
//! semantics) and are ignored by `validate`. Output row order is deterministic (`left` order, then
//! `right` order for many-to-many matches; many-to-many output rows are uncapped, use `validate` to
//! guard against duplicate keys), so the output `ArtifactId` is stable and cacheable.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Int64Type, TimestampMillisecondType};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchIterator, UInt32Array};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::take::take;
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CancelToken, Context, Error, Inputs,
    Port, Stage,
};
use serde::Deserialize;
use serde_json::Value;

use crate::has_secret_ref;
use crate::ingest::{
    DATA_FILE, blocking, dataset_outcome, parse_config, read_parquet_batch, write_parquet,
};

const LEFT: &str = "left";
const RIGHT: &str = "right";
const DATA: &str = "data";
/// Check cancellation every 64Ki rows in the build/probe loops.
const CANCEL_MASK: usize = 0xFFFF;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum How {
    #[default]
    Inner,
    Left,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Validate {
    OneToOne,
    ManyToOne,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    left: String,
    right: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum OnKey {
    Name(String),
    Pair(Pair),
}

fn default_suffix() -> Option<String> {
    Some("_right".to_owned())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    on: Vec<Value>,
    #[serde(default)]
    how: How,
    #[serde(default = "default_suffix")]
    suffix: Option<String>,
    validate: Option<Validate>,
}

/// Validated `with:` configuration for `std/join`.
#[derive(Debug, Clone)]
struct Config {
    on: Vec<Pair>,
    how: How,
    suffix: Option<String>,
    validate: Option<Validate>,
}

impl Config {
    fn parse(config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in `std/join` config".into(),
            ));
        }
        let raw: RawConfig = parse_config(config)?;
        if raw.on.is_empty() {
            return Err(Error::Config("`on` must not be empty".into()));
        }
        let mut seen_left = HashSet::with_capacity(raw.on.len());
        let mut seen_right = HashSet::with_capacity(raw.on.len());
        let mut on = Vec::with_capacity(raw.on.len());
        for (i, item) in raw.on.into_iter().enumerate() {
            let parsed = OnKey::deserialize(item).map_err(|_| {
                Error::Config(format!(
                    "`on[{i}]`: expected a column name or {{left, right}}"
                ))
            })?;
            let pair = match parsed {
                OnKey::Name(name) => Pair {
                    left: name.clone(),
                    right: name,
                },
                OnKey::Pair(Pair { left, right }) => Pair { left, right },
            };
            if pair.left.is_empty() || pair.right.is_empty() {
                return Err(Error::Config(format!(
                    "`on[{i}]`: column name must not be empty"
                )));
            }
            if !seen_left.insert(pair.left.clone()) {
                return Err(Error::Config(format!(
                    "duplicate left key column `{}` in `on`",
                    pair.left
                )));
            }
            if !seen_right.insert(pair.right.clone()) {
                return Err(Error::Config(format!(
                    "duplicate right key column `{}` in `on`",
                    pair.right
                )));
            }
            on.push(pair);
        }
        let suffix = raw.suffix.filter(|s| !s.is_empty());
        Ok(Self {
            on,
            how: raw.how,
            suffix,
            validate: raw.validate,
        })
    }
}

/// Hashable key value borrowed from an Arrow key column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Key<'a> {
    I64(i64),
    Str(&'a str),
    Bool(bool),
}

impl fmt::Display for Key<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::I64(v) => write!(f, "{v}"),
            Self::Str(s) => write!(f, "{s:?}"),
            Self::Bool(b) => write!(f, "{b}"),
        }
    }
}

/// Composite join key for one row: stored inline for the common single-key case.
#[derive(Debug)]
enum RowKey<'a> {
    One(Key<'a>),
    Many(Box<[Key<'a>]>),
}

impl<'a> RowKey<'a> {
    fn from_slice(keys: &[Key<'a>]) -> Self {
        match keys {
            [k] => Self::One(*k),
            ks => Self::Many(ks.into()),
        }
    }

    fn as_slice(&self) -> &[Key<'a>] {
        match self {
            Self::One(k) => std::slice::from_ref(k),
            Self::Many(ks) => ks,
        }
    }
}

impl PartialEq for RowKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for RowKey<'_> {}

impl Hash for RowKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl<'a> Borrow<[Key<'a>]> for RowKey<'a> {
    fn borrow(&self) -> &[Key<'a>] {
        self.as_slice()
    }
}

fn is_supported_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int64 | DataType::Utf8 | DataType::Boolean | DataType::Date32
    ) || matches!(dt, DataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if &**tz == "UTC")
}

/// Fills `out` with the key tuple for `row`; returns `false` if any key column is null.
fn fill_key<'a>(cols: &[&'a ArrayRef], row: usize, out: &mut Vec<Key<'a>>) -> bool {
    out.clear();
    for col in cols {
        if col.is_null(row) {
            return false;
        }
        let value = match col.data_type() {
            DataType::Int64 => Key::I64(col.as_primitive::<Int64Type>().value(row)),
            DataType::Utf8 => Key::Str(col.as_string::<i32>().value(row)),
            DataType::Boolean => Key::Bool(col.as_boolean().value(row)),
            DataType::Date32 => Key::I64(i64::from(col.as_primitive::<Date32Type>().value(row))),
            DataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if &**tz == "UTC" => {
                Key::I64(col.as_primitive::<TimestampMillisecondType>().value(row))
            }
            _ => {
                debug_assert!(false, "key type checked by is_supported_key_type");
                return false;
            }
        };
        out.push(value);
    }
    true
}

fn format_key(names: &[&str], values: &[Key<'_>]) -> String {
    names
        .iter()
        .zip(values)
        .map(|(name, val)| format!("{name}={val}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Performs an in-memory inner or left hash join of `left` and `right`.
fn join_batches(
    left: &RecordBatch,
    right: &RecordBatch,
    cfg: &Config,
    cancel: &CancelToken,
) -> Result<RecordBatch, Error> {
    let left_schema = left.schema();
    let right_schema = right.schema();

    let mut left_key_indices = Vec::new();
    let mut right_key_indices = Vec::new();
    for kp in &cfg.on {
        let l_idx = left_schema
            .index_of(&kp.left)
            .map_err(|_| Error::Runtime(format!("missing key column `{}` in `left`", kp.left)))?;
        let r_idx = right_schema
            .index_of(&kp.right)
            .map_err(|_| Error::Runtime(format!("missing key column `{}` in `right`", kp.right)))?;
        let l_dt = left_schema.field(l_idx).data_type();
        let r_dt = right_schema.field(r_idx).data_type();
        if l_dt != r_dt {
            return Err(Error::Runtime(format!(
                "key column type mismatch for `{}` ({l_dt}) and `{}` ({r_dt})",
                kp.left, kp.right
            )));
        }
        if !is_supported_key_type(l_dt) {
            return Err(Error::Runtime(format!(
                "unsupported key column type `{l_dt}` for `{}`",
                kp.left
            )));
        }
        left_key_indices.push(l_idx);
        right_key_indices.push(r_idx);
    }

    // Build output schema: all left columns, then non-key right columns (nullable).
    let right_key_set: HashSet<usize> = right_key_indices.iter().copied().collect();
    let left_names: HashSet<String> = left_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut out_names = left_names.clone();
    let mut out_fields: Vec<Arc<Field>> = left_schema.fields().iter().cloned().collect();

    let mut right_keep_indices = Vec::new();
    for (idx, field) in right_schema.fields().iter().enumerate() {
        if right_key_set.contains(&idx) {
            continue;
        }
        let name = field.name();
        let out_name = if left_names.contains(name) {
            match &cfg.suffix {
                Some(suffix) => format!("{name}{suffix}"),
                None => {
                    return Err(Error::Config(format!(
                        "column `{name}` exists in both `left` and `right` and no `suffix` is set"
                    )));
                }
            }
        } else {
            name.clone()
        };
        if !out_names.insert(out_name.clone()) {
            return Err(Error::Config(format!(
                "output column name `{out_name}` collides with another column"
            )));
        }
        out_fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(out_name)
                .with_nullable(true),
        ));
        right_keep_indices.push(idx);
    }

    // Build phase: index right rows in order.
    let right_key_cols: Vec<&ArrayRef> =
        right_key_indices.iter().map(|&i| right.column(i)).collect();
    let right_key_names: Vec<&str> = cfg.on.iter().map(|kp| kp.right.as_str()).collect();
    let mut map: HashMap<RowKey<'_>, Vec<u32>> = HashMap::new();
    let mut key_buf: Vec<Key<'_>> = Vec::with_capacity(cfg.on.len());
    for r in 0..right.num_rows() {
        if r & CANCEL_MASK == 0 && cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let r_idx = u32::try_from(r)
            .map_err(|_| Error::Runtime("right input exceeds u32::MAX rows".into()))?;
        if !fill_key(&right_key_cols, r, &mut key_buf) {
            continue;
        }
        if let Some(rows) = map.get_mut(key_buf.as_slice()) {
            if cfg.validate.is_some() {
                return Err(Error::Runtime(format!(
                    "duplicate key in `right` on {}",
                    format_key(&right_key_names, &key_buf)
                )));
            }
            rows.push(r_idx);
        } else {
            map.insert(RowKey::from_slice(&key_buf), vec![r_idx]);
        }
    }

    // Probe phase: preserve left row order, then right row order for matches.
    let left_key_cols: Vec<&ArrayRef> = left_key_indices.iter().map(|&i| left.column(i)).collect();
    let left_key_names: Vec<&str> = cfg.on.iter().map(|kp| kp.left.as_str()).collect();
    let mut seen_left: HashSet<RowKey<'_>> = HashSet::new();
    let mut left_indices: Vec<u32> = Vec::new();
    let mut right_indices: Vec<Option<u32>> = Vec::new();

    for l in 0..left.num_rows() {
        if l & CANCEL_MASK == 0 && cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let l_idx = u32::try_from(l)
            .map_err(|_| Error::Runtime("left input exceeds u32::MAX rows".into()))?;
        if fill_key(&left_key_cols, l, &mut key_buf) {
            if cfg.validate == Some(Validate::OneToOne) {
                if seen_left.contains(key_buf.as_slice()) {
                    return Err(Error::Runtime(format!(
                        "duplicate key in `left` on {}",
                        format_key(&left_key_names, &key_buf)
                    )));
                }
                seen_left.insert(RowKey::from_slice(&key_buf));
            }
            if let Some(matches) = map.get(key_buf.as_slice()) {
                // Many-to-many matches have no cap on output rows: each left row emits every
                // matching right row (use `validate: many_to_one` or `one_to_one` to prevent explosions).
                for &r_idx in matches {
                    left_indices.push(l_idx);
                    right_indices.push(Some(r_idx));
                }
                continue;
            }
        }
        if cfg.how == How::Left {
            left_indices.push(l_idx);
            right_indices.push(None);
        }
    }

    // Materialize output columns via arrow_select::take.
    let left_idx_arr = UInt32Array::from(left_indices);
    let right_idx_arr = UInt32Array::from(right_indices);
    let take_err = |e| Error::Runtime(format!("join take failed: {e}"));
    let out_cols = left
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &left_idx_arr, None).map_err(take_err))
        .chain(
            right_keep_indices
                .iter()
                .map(|&i| take(right.column(i).as_ref(), &right_idx_arr, None).map_err(take_err)),
        )
        .collect::<Result<Vec<_>, _>>()?;

    RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_cols)
        .map_err(|e| Error::Runtime(format!("failed to build joined batch: {e}")))
}

/// The `std/join` block.
pub(crate) struct Join {
    spec: BlockSpec,
}

impl Join {
    /// Creates `std/join`.
    ///
    /// Note: bump `BlockSpec.version` when the join semantics change.
    pub(crate) fn new() -> Self {
        let dataset = |name| Port::new(name, ArtifactKind::Dataset).with_format("parquet");
        let spec = BlockSpec::new("std/join", "0.1.0", Stage::Preprocess)
            .with_input(dataset(LEFT))
            .with_input(dataset(RIGHT))
            .with_output(dataset(DATA));
        Self { spec }
    }
}

impl Block for Join {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        Config::parse(config).map(|_| ())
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
            let cfg = Config::parse(ctx.config())?;
            let left_in = inputs.get(LEFT)?;
            let right_in = inputs.get(RIGHT)?;

            let left_dir = ctx
                .store()
                .fetch(&left_in.id(), &ctx.workdir().join(LEFT))
                .await?;
            let right_dir = ctx
                .store()
                .fetch(&right_in.id(), &ctx.workdir().join(RIGHT))
                .await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }

            let left_file = left_dir.join(DATA_FILE);
            let right_file = right_dir.join(DATA_FILE);
            let out_path = ctx.workdir().join(DATA_FILE);
            let out_for_task = out_path.clone();
            let cancel = ctx.cancel().clone();

            blocking(move || {
                let left = read_parquet_batch(&left_file, &cancel)?;
                let right = read_parquet_batch(&right_file, &cancel)?;
                let out = join_batches(&left, &right, &cfg, &cancel)?;
                let schema = out.schema();
                write_parquet(
                    RecordBatchIterator::new([Ok(out)], schema),
                    &out_for_task,
                    &left_file,
                    &cancel,
                )?;
                Ok(())
            })
            .await?;

            Ok(dataset_outcome(out_path, DATA))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use arrow_array::types::Float64Type;
    use arrow_array::{
        BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatchIterator, StringArray,
        TimestampMillisecondArray,
    };
    use mallops_core::{
        ArtifactStore, BlockRegistry, CancelSource, DraftPayload, Manifest, MemoryStore,
        OutputDraft, OutputDrafts, PipelineBuilder, RunSummary, Runtime, RuntimeConfig, Status,
    };
    use serde_json::json;

    use super::*;
    use crate::ingest::write_parquet;

    fn run_join(left: &RecordBatch, right: &RecordBatch, cfg: Value) -> Result<RecordBatch, Error> {
        let parsed = Config::parse(&cfg)?;
        let cancel = CancelSource::new().token();
        join_batches(left, right, &parsed, &cancel)
    }

    fn i64_col(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
        batch
            .column_by_name(name)
            .unwrap()
            .as_primitive::<Int64Type>()
            .iter()
            .collect()
    }

    fn str_col<'a>(batch: &'a RecordBatch, name: &str) -> Vec<Option<&'a str>> {
        batch
            .column_by_name(name)
            .unwrap()
            .as_string::<i32>()
            .iter()
            .collect()
    }

    fn f64_col(batch: &RecordBatch, name: &str) -> Vec<Option<f64>> {
        batch
            .column_by_name(name)
            .unwrap()
            .as_primitive::<Float64Type>()
            .iter()
            .collect()
    }

    fn col_names(batch: &RecordBatch) -> Vec<&str> {
        batch
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect()
    }

    // Test 1: inner and left joins on 1 and 2 keys, unmatched left rows with nulls,
    // many-to-many in deterministic order, null keys never match, 0-row output.
    #[test]
    fn join_inner_and_left_one_and_two_keys_nulls_and_many_to_many() {
        let left = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(2),
                    None,
                    Some(2),
                    Some(3),
                ])) as ArrayRef,
            ),
            (
                "lv",
                Arc::new(StringArray::from(vec!["l0", "l1", "l2", "l3", "l4"])) as _,
            ),
        ])
        .unwrap();
        let right = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(2), None, Some(2), Some(1)])) as ArrayRef,
            ),
            (
                "rv",
                Arc::new(StringArray::from(vec!["r0", "r1", "r2", "r3"])) as _,
            ),
        ])
        .unwrap();

        // 1-key inner join: left order, then right order for many-to-many; null never matches.
        let inner = run_join(&left, &right, json!({ "on": ["id"] })).unwrap();
        assert_eq!(col_names(&inner), ["id", "lv", "rv"]);
        assert_eq!(
            i64_col(&inner, "id"),
            vec![Some(1), Some(2), Some(2), Some(2), Some(2)]
        );
        assert_eq!(
            str_col(&inner, "lv"),
            vec![Some("l0"), Some("l1"), Some("l1"), Some("l3"), Some("l3")]
        );
        assert_eq!(
            str_col(&inner, "rv"),
            vec![Some("r3"), Some("r0"), Some("r2"), Some("r0"), Some("r2")]
        );

        // 1-key left join: preserves unmatched left rows (including null key) with null right cols.
        let left_out = run_join(&left, &right, json!({ "on": ["id"], "how": "left" })).unwrap();
        assert_eq!(
            i64_col(&left_out, "id"),
            vec![Some(1), Some(2), Some(2), None, Some(2), Some(2), Some(3)]
        );
        assert_eq!(
            str_col(&left_out, "lv"),
            vec![
                Some("l0"),
                Some("l1"),
                Some("l1"),
                Some("l2"),
                Some("l3"),
                Some("l3"),
                Some("l4"),
            ]
        );
        assert_eq!(
            str_col(&left_out, "rv"),
            vec![
                Some("r3"),
                Some("r0"),
                Some("r2"),
                None,
                Some("r0"),
                Some("r2"),
                None,
            ]
        );

        // 2-key inner and left join (string + bool), including partial null key.
        let l2 = RecordBatch::try_from_iter([
            (
                "site",
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    None,
                ])) as ArrayRef,
            ),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                ])) as _,
            ),
            ("v", Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as _),
        ])
        .unwrap();
        let r2 = RecordBatch::try_from_iter([
            (
                "site",
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    None,
                ])) as ArrayRef,
            ),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(true),
                    None,
                    Some(true),
                ])) as _,
            ),
            (
                "w",
                Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5, 4.5])) as _,
            ),
        ])
        .unwrap();

        let inner2 = run_join(&l2, &r2, json!({ "on": ["site", "flag"] })).unwrap();
        assert_eq!(col_names(&inner2), ["site", "flag", "v", "w"]);
        assert_eq!(i64_col(&inner2, "v"), vec![Some(10), Some(10)]);
        assert_eq!(f64_col(&inner2, "w"), vec![Some(1.5), Some(2.5)]);

        let left2 = run_join(&l2, &r2, json!({ "on": ["site", "flag"], "how": "left" })).unwrap();
        assert_eq!(
            i64_col(&left2, "v"),
            vec![Some(10), Some(10), Some(20), Some(30), Some(40)]
        );
        assert_eq!(
            f64_col(&left2, "w"),
            vec![Some(1.5), Some(2.5), None, None, None]
        );

        // 0-row output preserves the output schema without error.
        let empty_right = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
            ),
            ("rv", Arc::new(StringArray::from(Vec::<&str>::new())) as _),
        ])
        .unwrap();
        let zero = run_join(&left, &empty_right, json!({ "on": ["id"] })).unwrap();
        assert_eq!(zero.num_rows(), 0);
        assert_eq!(col_names(&zero), ["id", "lv", "rv"]);
    }

    // Test 2: {left, right} pairs, default suffix, empty/null suffix + clash, suffixed collision,
    // mismatched key types, float key, missing key column.
    #[test]
    fn join_pairs_suffix_clashes_and_key_type_errors() {
        let left = RecordBatch::try_from_iter([
            (
                "device_id",
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ),
            ("site", Arc::new(StringArray::from(vec!["s1", "s2"])) as _),
            ("val", Arc::new(Int64Array::from(vec![10, 20])) as _),
        ])
        .unwrap();
        let right = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![2, 1])) as ArrayRef),
            ("site", Arc::new(StringArray::from(vec!["s2", "s1"])) as _),
            ("val", Arc::new(Int64Array::from(vec![200, 100])) as _),
        ])
        .unwrap();

        // Mixed style: pair + name, default suffix `_right`, right key columns dropped.
        let out = run_join(
            &left,
            &right,
            json!({ "on": [{ "left": "device_id", "right": "id" }, "site"] }),
        )
        .unwrap();
        assert_eq!(col_names(&out), ["device_id", "site", "val", "val_right"]);
        assert_eq!(i64_col(&out, "val"), vec![Some(10), Some(20)]);
        assert_eq!(i64_col(&out, "val_right"), vec![Some(100), Some(200)]);

        // Empty or null suffix with a clash -> Error::Config naming the column.
        for suffix in [json!(""), json!(null)] {
            let err = run_join(
                &left,
                &right,
                json!({
                    "on": [{ "left": "device_id", "right": "id" }, "site"],
                    "suffix": suffix,
                }),
            )
            .unwrap_err();
            assert!(
                matches!(err, Error::Config(ref m) if m.contains("val")),
                "{err:?}"
            );
        }

        // Suffixed name collides with an existing left column -> Error::Config (M4).
        let left_clash = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("val", Arc::new(Int64Array::from(vec![10])) as _),
            ("val_right", Arc::new(Int64Array::from(vec![99])) as _),
        ])
        .unwrap();
        let right_clash = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("val", Arc::new(Int64Array::from(vec![20])) as _),
        ])
        .unwrap();
        let err = run_join(&left_clash, &right_clash, json!({ "on": ["id"] })).unwrap_err();
        assert!(
            matches!(err, Error::Config(ref m) if m.contains("val_right")),
            "{err:?}"
        );

        // Suffixed right column collides with another right column -> Error::Config (M4).
        let left_simple = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("val", Arc::new(Int64Array::from(vec![10])) as _),
        ])
        .unwrap();
        let right_double = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("val", Arc::new(Int64Array::from(vec![20])) as _),
            ("val_right", Arc::new(Int64Array::from(vec![30])) as _),
        ])
        .unwrap();
        let err = run_join(&left_simple, &right_double, json!({ "on": ["id"] })).unwrap_err();
        assert!(
            matches!(err, Error::Config(ref m) if m.contains("val_right")),
            "{err:?}"
        );

        // Mismatched key types -> Error::Runtime naming the column.
        let right_str_id = RecordBatch::try_from_iter([(
            "id",
            Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
        )])
        .unwrap();
        let err = run_join(&left_simple, &right_str_id, json!({ "on": ["id"] })).unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("id")),
            "{err:?}"
        );

        // Float64 key -> Error::Runtime naming the column.
        let float_batch = RecordBatch::try_from_iter([(
            "k",
            Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
        )])
        .unwrap();
        let err = run_join(&float_batch, &float_batch, json!({ "on": ["k"] })).unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains('k')),
            "{err:?}"
        );

        // Missing key column -> Error::Runtime naming side and column.
        let err = run_join(&left_simple, &right_clash, json!({ "on": ["missing"] })).unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("left") && m.contains("missing")),
            "{err:?}"
        );
        let err = run_join(
            &left_simple,
            &right_clash,
            json!({ "on": [{ "left": "id", "right": "nope" }] }),
        )
        .unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("right") && m.contains("nope")),
            "{err:?}"
        );
    }

    // Test 3: validate many_to_one & one_to_one (duplicate reported in row order, exact message).
    #[test]
    fn join_validate_many_to_one_and_one_to_one() {
        let left_dup = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    None,
                    Some(2),
                    Some(2),
                    Some(1),
                ])) as ArrayRef,
            ),
            (
                "lv",
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])) as _,
            ),
        ])
        .unwrap();
        let right_unique = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(1), None, None, Some(2)])) as ArrayRef,
            ),
            (
                "rv",
                Arc::new(Int64Array::from(vec![100, 200, 300, 400])) as _,
            ),
        ])
        .unwrap();
        let right_dup = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(1), Some(3), Some(3), Some(1)])) as ArrayRef,
            ),
            ("rv", Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as _),
        ])
        .unwrap();

        // many_to_one passes with duplicate left keys and multiple null right keys.
        let ok = run_join(
            &left_dup,
            &right_unique,
            json!({ "on": ["id"], "validate": "many_to_one" }),
        )
        .unwrap();
        assert_eq!(ok.num_rows(), 4);

        // many_to_one fails on the first duplicate in row order (3 before 1).
        let err = run_join(
            &left_dup,
            &right_dup,
            json!({ "on": ["id"], "validate": "many_to_one" }),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "runtime error: duplicate key in `right` on id=3"
        );

        // one_to_one fails on the first duplicate in left row order (2 before 1).
        let err = run_join(
            &left_dup,
            &right_unique,
            json!({ "on": ["id"], "validate": "one_to_one" }),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "runtime error: duplicate key in `left` on id=2"
        );

        // one_to_one passes when both sides have unique non-null keys.
        let left_unique = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(1), None, None, Some(2)])) as ArrayRef,
            ),
            ("lv", Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as _),
        ])
        .unwrap();
        let ok = run_join(
            &left_unique,
            &right_unique,
            json!({ "on": ["id"], "validate": "one_to_one" }),
        )
        .unwrap();
        assert_eq!(ok.num_rows(), 2);
    }

    // Test 6b: date32 and timestamp (ms UTC) as join keys.
    #[test]
    fn join_date32_and_timestamp_keys() {
        let left = RecordBatch::try_from_iter([
            (
                "d",
                Arc::new(Date32Array::from(vec![Some(19723), Some(19724), None])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        Some(1_704_067_200_000),
                        Some(1_704_153_600_000),
                        Some(1_704_240_000_000),
                    ])
                    .with_timezone("UTC"),
                ) as _,
            ),
            ("lv", Arc::new(Int64Array::from(vec![1, 2, 3])) as _),
        ])
        .unwrap();
        let right = RecordBatch::try_from_iter([
            (
                "d",
                Arc::new(Date32Array::from(vec![Some(19724), Some(19723)])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        Some(1_704_153_600_000),
                        Some(1_704_067_200_000),
                    ])
                    .with_timezone("UTC"),
                ) as _,
            ),
            ("rv", Arc::new(Int64Array::from(vec![20, 10])) as _),
        ])
        .unwrap();

        let out = run_join(&left, &right, json!({ "on": ["d", "ts"] })).unwrap();
        assert_eq!(col_names(&out), ["d", "ts", "lv", "rv"]);
        assert_eq!(i64_col(&out, "lv"), vec![Some(1), Some(2)]);
        assert_eq!(i64_col(&out, "rv"), vec![Some(10), Some(20)]);

        // Non-UTC timestamp is rejected as unsupported key type.
        let naive = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![Some(
                1_704_067_200_000,
            )])) as ArrayRef,
        )])
        .unwrap();
        let err = run_join(&naive, &naive, json!({ "on": ["ts"] })).unwrap_err();
        assert!(
            matches!(err, Error::Runtime(ref m) if m.contains("ts")),
            "{err:?}"
        );
    }

    // Test 5: validate_config rejects unknown keys, missing/empty `on`, bad `on[i]`, duplicates,
    // secret refs, invalid enum values.
    #[test]
    fn join_validate_config_errors() {
        let block = Join::new();
        assert!(block.validate_config(&json!({ "on": ["id"] })).is_ok());
        assert!(
            block
                .validate_config(&json!({
                    "on": [{ "left": "device_id", "right": "id" }, "site"],
                    "how": "left",
                    "suffix": null,
                    "validate": "many_to_one"
                }))
                .is_ok()
        );

        for bad in [
            json!({}),
            json!({ "on": [] }),
            json!({ "on": ["id"], "unknown": 1 }),
            json!({ "on": ["id", "id"] }),
            json!({ "on": [{ "left": "a", "right": "x" }, { "left": "a", "right": "y" }] }),
            json!({ "on": [{ "left": "a", "right": "x" }, { "left": "b", "right": "x" }] }),
            json!({ "on": [""] }),
            json!({ "on": ["id"], "how": "outer" }),
            json!({ "on": ["id"], "validate": "many_to_many" }),
            json!({ "on": ["${secret:K}"] }),
        ] {
            assert!(
                matches!(block.validate_config(&bad), Err(Error::Config(_))),
                "{bad}"
            );
        }

        // M3: exact message for malformed `on[i]` (wrong type or unknown field in pair).
        for bad in [
            json!({ "on": ["id", 123] }),
            json!({ "on": ["id", { "left": "a", "right": "b", "extra": 1 }] }),
        ] {
            let err = block.validate_config(&bad).unwrap_err();
            assert_eq!(
                err.to_string(),
                "config error: `on[1]`: expected a column name or {left, right}",
                "{bad}"
            );
        }
    }

    // ---- Test 4 (M6): Runtime + MemoryStore caching & determinism ----

    fn write_test_parquet(batch: &RecordBatch, path: &Path) {
        let cancel = CancelSource::new().token();
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, path, path, &cancel).unwrap();
    }

    struct Src(BlockSpec, RecordBatch);

    impl Block for Src {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move {
                let path = ctx.workdir().join(DATA_FILE);
                write_test_parquet(&self.1, &path);
                let draft = OutputDraft::new(
                    Manifest::new(ArtifactKind::Dataset, "parquet"),
                    DraftPayload::File(path),
                );
                Ok(BlockOutcome::Produced(
                    OutputDrafts::new().with("out", draft),
                ))
            })
        }
    }

    async fn run_pipeline(
        store: &Arc<MemoryStore>,
        left: RecordBatch,
        right: RecordBatch,
        cfg: Value,
    ) -> RunSummary {
        let dataset = |n| Port::new(n, ArtifactKind::Dataset).with_format("parquet");
        let mut reg = BlockRegistry::new();
        reg.register(Arc::new(Src(
            BlockSpec::new("t/left", "1", Stage::Ingest).with_output(dataset("out")),
            left,
        )))
        .unwrap();
        reg.register(Arc::new(Src(
            BlockSpec::new("t/right", "1", Stage::Ingest).with_output(dataset("out")),
            right,
        )))
        .unwrap();
        reg.register(Arc::new(Join::new())).unwrap();

        let mut b = PipelineBuilder::new("join-test");
        b.block("l", "t/left".parse().unwrap());
        b.block("r", "t/right".parse().unwrap());
        b.block("j", "std/join".parse().unwrap())
            .input(LEFT, "l.out")
            .input(RIGHT, "r.out")
            .with(cfg);
        let pipeline = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&pipeline).await.unwrap()
    }

    #[tokio::test]
    async fn join_runtime_cache_hit_and_deterministic_artifact_id() {
        let left = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            ("lv", Arc::new(StringArray::from(vec!["a", "b", "c"])) as _),
        ])
        .unwrap();
        let right = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![2, 1])) as ArrayRef),
            ("rv", Arc::new(Int64Array::from(vec![20, 10])) as _),
        ])
        .unwrap();
        let cfg = json!({ "on": ["id"], "how": "left", "validate": "many_to_one" });

        let store = Arc::new(MemoryStore::new());
        let first = run_pipeline(&store, left.clone(), right.clone(), cfg.clone()).await;
        assert!(first.is_success(), "{first:?}");
        assert_eq!(first.nodes["j"].status, Status::Succeeded);
        assert!(!first.nodes["j"].cached);

        // Second run on the same store: cache hit with the same ArtifactId.
        let second = run_pipeline(&store, left.clone(), right.clone(), cfg.clone()).await;
        assert!(second.is_success(), "{second:?}");
        assert_eq!(second.nodes["j"].status, Status::Succeeded);
        assert!(second.nodes["j"].cached);
        assert_eq!(
            first.nodes["j"].outputs[DATA],
            second.nodes["j"].outputs[DATA]
        );

        // Third run on a fresh store: recomputed, identical ArtifactId (deterministic output).
        let fresh_store = Arc::new(MemoryStore::new());
        let third = run_pipeline(&fresh_store, left, right, cfg).await;
        assert!(third.is_success(), "{third:?}");
        assert!(!third.nodes["j"].cached);
        assert_eq!(
            first.nodes["j"].outputs[DATA],
            third.nodes["j"].outputs[DATA]
        );

        // Verify the committed Parquet output reads back as expected.
        let dir = tempfile::tempdir().unwrap();
        let out_dir = fresh_store
            .fetch(&third.nodes["j"].outputs[DATA], &dir.path().join("out"))
            .await
            .unwrap();
        let batch =
            read_parquet_batch(&out_dir.join(DATA_FILE), &CancelSource::new().token()).unwrap();
        assert_eq!(col_names(&batch), ["id", "lv", "rv"]);
        assert_eq!(i64_col(&batch, "id"), vec![Some(1), Some(2), Some(3)]);
        assert_eq!(str_col(&batch, "lv"), vec![Some("a"), Some("b"), Some("c")]);
        assert_eq!(i64_col(&batch, "rv"), vec![Some(10), Some(20), None]);
    }
}
