//! `std/validate.tabular`: check a Parquet dataset against declared expectations (schema, row
//! count, per-column null fraction / range / allowed values / uniqueness) and gate the pipeline.
//!
//! The `data` input passes through unchanged (same payload and manifest; the runtime gives it a
//! new `ArtifactId` because `parents` = the input, ADR-0007 D3); the `report` output is a
//! `report.json` listing, for every check, `passed`, `observed` and `expected`.
//!
//! Every problem *in the data* is a failed check, never an error; only a bad `with:` or an
//! unreadable input is an error. The gate (`on_fail`) is `fail` (default, [`Error::Validation`]
//! with one entry per failed check) or `skip` (downstream nodes are skipped, report kept).
//!
//! When every check passes, the `step` output (`transform`, flavor `mallops-rules`) carries
//! `rules.json`: the `with:` and the columns seen, so that the same rules check live rows
//! (ADR-0024 D2, D4).
//!
//! Limits (v0.1): the whole dataset is read into memory; the report has no row-level detail
//! beyond up to 5 sorted example values for `allowed` / `unique`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
#[cfg(any(test, feature = "package"))]
use std::path::Path;
#[cfg(any(test, feature = "package"))]
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int64Type, TimestampMillisecondType};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, Context, DraftPayload, Error, Inputs,
    Manifest, OutputDraft, OutputDrafts, Port, Stage, ValidationError,
};
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "package"))]
use serde_json::Map;
use serde_json::{Number, Value, json};

use crate::has_secret_ref;
use crate::ingest::{
    Column, ColumnType, DATA_FILE, blocking, ms_to_rfc3339, parse_config, parse_rfc3339_ms,
    read_parquet_batch,
};
#[cfg(any(test, feature = "package"))]
use crate::ingest::{Refusal, build_column, json_as_exact_i64};

const DATA: &str = "data";
const REPORT: &str = "report";
const STEP: &str = "step";
/// File name of the `report` payload.
const REPORT_FILE: &str = "report.json";
/// File name of the `step` payload.
pub(crate) const RULES_FILE: &str = "rules.json";
/// Flavor of the `step` output.
pub(crate) const RULES_FLAVOR: &str = "mallops-rules";
/// Format version of [`RULES_FILE`].
const RULES_VERSION: u32 = 1;
/// Max example values listed per `allowed` / `unique` check.
const EXAMPLES: usize = 5;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
enum OnFail {
    #[default]
    Fail,
    Skip,
}

/// Number or RFC 3339 timestamp.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
enum Bound {
    Num(Number),
    Ts(TsBound),
}

/// RFC 3339 timestamp.
// `raw` is echoed in the report, `ms` is parsed once.
#[derive(Debug, Clone, Deserialize)]
#[serde(from = "String")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
struct TsBound {
    raw: String,
    /// Milliseconds since the epoch; `0` until [`Config::parse`] fills it in (or rejects the config).
    ms: i64,
}

impl From<String> for TsBound {
    fn from(raw: String) -> Self {
        Self { raw, ms: 0 }
    }
}

impl Bound {
    fn to_value(&self) -> Value {
        match self {
            Self::Num(n) => Value::Number(n.clone()),
            Self::Ts(t) => Value::String(t.raw.clone()),
        }
    }
}

/// Checks of one column; at least one must be active.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
struct ColumnChecks {
    /// Largest accepted fraction of null values.
    #[cfg_attr(feature = "schema", schemars(range(min = 0.0, max = 1.0)))]
    max_null_fraction: Option<f64>,
    /// Smallest accepted value: a number or an RFC 3339 timestamp.
    min: Option<Bound>,
    /// Largest accepted value: a number or an RFC 3339 timestamp.
    max: Option<Bound>,
    /// Accepted values (strings, integers or booleans).
    allowed: Option<Vec<Value>>,
    /// Require every non-null value to be distinct.
    #[serde(default)]
    unique: bool,
}

const fn yes() -> bool {
    true
}

/// Validated `with:` configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
struct Config {
    /// Expected columns and their types.
    schema: Option<Vec<Column>>,
    /// Accept columns not listed in `schema`.
    #[serde(default = "yes")]
    allow_extra_columns: bool,
    /// Minimum number of rows.
    min_rows: Option<u64>,
    /// Checks by column name.
    #[serde(default)]
    checks: BTreeMap<String, ColumnChecks>,
    /// What a failed check does: `fail` the run, or `skip` the downstream nodes.
    #[serde(default)]
    on_fail: OnFail,
}

impl Config {
    fn parse(config: &Value) -> Result<Self, Error> {
        if has_secret_ref(config) {
            return Err(Error::Config(
                "`${secret:...}` is not supported in `std/validate.tabular` config".into(),
            ));
        }
        let mut cfg: Self = parse_config(config)?;
        let err = |m: String| Err(Error::Config(m));
        if cfg.schema.is_none() && !cfg.allow_extra_columns {
            return err("`allow_extra_columns: false` needs a `schema`".into());
        }
        for (col, c) in &mut cfg.checks {
            if c.max_null_fraction.is_none()
                && c.min.is_none()
                && c.max.is_none()
                && c.allowed.is_none()
                && !c.unique
            {
                return err(format!("`checks.{col}` has no active check"));
            }
            if c.max_null_fraction
                .is_some_and(|f| !(0.0..=1.0).contains(&f))
            {
                return err(format!(
                    "`checks.{col}.max_null_fraction` must be in [0, 1]"
                ));
            }
            for (field, b) in [("min", &mut c.min), ("max", &mut c.max)] {
                if let Some(Bound::Ts(t)) = b {
                    t.ms = parse_rfc3339_ms(&t.raw).ok_or_else(|| {
                        Error::Config(format!(
                            "`checks.{col}.{field}` is not a valid RFC 3339 timestamp: {:?}",
                            t.raw
                        ))
                    })?;
                }
            }
            match (&c.min, &c.max) {
                (Some(Bound::Num(lo)), Some(Bound::Num(hi))) => {
                    if cmp_num(lo, hi).is_none_or(Ordering::is_gt) {
                        return err(format!("`checks.{col}.min` must not exceed `max`"));
                    }
                }
                (Some(Bound::Ts(lo)), Some(Bound::Ts(hi))) => {
                    if lo.ms > hi.ms {
                        return err(format!("`checks.{col}.min` must not exceed `max`"));
                    }
                }
                (Some(_), Some(_)) => {
                    return err(format!(
                        "`checks.{col}.min` and `max` must both be numbers or both be timestamps"
                    ));
                }
                _ => {}
            }
            if let Some(al) = &c.allowed
                && (al.is_empty()
                    || !al
                        .iter()
                        .all(|v| v.is_string() || v.is_i64() || v.is_boolean()))
            {
                return err(format!(
                    "`checks.{col}.allowed` must be a non-empty list of strings, integers or booleans"
                ));
            }
        }
        Ok(cfg)
    }
}

/// The `rules.json` payload of the `step` output.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RulesFile {
    v: u32,
    /// The `with:` of the block.
    config: Value,
    /// The columns seen in `build` with a supported type.
    columns: Vec<Column>,
}

/// Whether some rule of `c` applies to live rows: `min`, `max`, `allowed`, `max_null_fraction: 0`.
#[cfg(any(test, feature = "package"))]
fn is_live(c: &ColumnChecks) -> bool {
    c.min.is_some() || c.max.is_some() || c.allowed.is_some() || c.max_null_fraction == Some(0.0)
}

/// The rules of `std/validate.tabular` on live rows, read from [`RULES_FILE`] (ADR-0024 D4).
#[cfg(any(test, feature = "package"))]
#[derive(Debug)]
pub(crate) struct Rules {
    config: Config,
    /// Every column of [`RULES_FILE`], with only its live rules (`None` if it has none).
    columns: Vec<(Column, Option<Config>)>,
}

#[cfg(any(test, feature = "package"))]
impl Rules {
    /// Reads [`RULES_FILE`] at `path` (the caller has checked it is a regular file).
    pub(crate) fn from_file(path: &Path) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("{RULES_FILE}: {e}"))?;
        Self::from_slice(&bytes).map_err(|e| format!("{RULES_FILE}: {e}"))
    }

    /// Parses and checks the bytes of [`RULES_FILE`].
    pub(crate) fn from_slice(bytes: &[u8]) -> Result<Self, String> {
        let file: RulesFile = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if file.v != RULES_VERSION {
            return Err(format!(
                "unsupported version {}, expected {RULES_VERSION}",
                file.v
            ));
        }
        let config = Config::parse(&file.config).map_err(|e| match e {
            Error::Config(m) => m,
            e => e.to_string(),
        })?;
        let mut seen = BTreeSet::new();
        if let Some(c) = file.columns.iter().find(|c| !seen.insert(&c.name)) {
            return Err(format!("column `{}` is repeated", c.name));
        }
        let ty = |name: &str| file.columns.iter().find(|c| c.name == name).map(|c| c.ty);
        for c in config.schema.iter().flatten() {
            if ty(&c.name) != Some(c.ty) {
                return Err(format!(
                    "`schema` column `{}` is not in `columns` with type `{}`",
                    c.name,
                    c.ty.name()
                ));
            }
        }
        for (name, c) in &config.checks {
            if is_live(c) && ty(name).is_none() {
                return Err(format!(
                    "column `{name}` has rules for live rows but is not in `columns`"
                ));
            }
        }
        let columns = file
            .columns
            .into_iter()
            .map(|col| {
                let live = config
                    .checks
                    .get(&col.name)
                    .filter(|c| is_live(c))
                    .map(|c| {
                        let checks = ColumnChecks {
                            max_null_fraction: c.max_null_fraction.filter(|f| *f == 0.0),
                            unique: false,
                            ..c.clone()
                        };
                        Config {
                            schema: None,
                            allow_extra_columns: true,
                            min_rows: None,
                            checks: BTreeMap::from([(col.name.clone(), checks)]),
                            on_fail: OnFail::Fail,
                        }
                    });
                (col, live)
            })
            .collect();
        Ok(Self { config, columns })
    }

    /// Checks live rows; the refusal names the lowest refused row.
    ///
    /// A column is checked only on the rows that have its key, so an absent key is never a null.
    /// The message has the path of the rule (`checks.<col>.<rule>: check failed`), never a value,
    /// and never the name of a key the rules do not know.
    pub(crate) fn check(&self, rows: &[Map<String, Value>]) -> Result<(), Refusal> {
        let mut found = None;
        if !self.config.allow_extra_columns {
            let schema = self.config.schema.as_deref().unwrap_or_default();
            let names: BTreeSet<&str> = schema.iter().map(|c| c.name.as_str()).collect();
            let known = |k: &String| names.contains(k.as_str());
            if let Some(i) = rows.iter().position(|r| !r.keys().all(known)) {
                found = Some((i, "schema: unexpected column".to_owned()));
            }
        }
        for (col, live) in &self.columns {
            // Only a lower row can change the answer.
            let before = found.as_ref().map_or(rows.len(), |(i, _)| *i);
            found = violation(col, live.as_ref(), &rows[..before]).or(found);
        }
        match found {
            None => Ok(()),
            Some((i, message)) => Err(Refusal {
                index: Some(i),
                message,
            }),
        }
    }

    /// The rules that apply only in `build`, as paths (`min_rows`, `checks.<col>.unique`, ...).
    pub(crate) fn build_only(&self) -> Vec<String> {
        let mut out = Vec::from_iter(self.config.min_rows.map(|_| "min_rows".to_owned()));
        for (name, c) in &self.config.checks {
            if c.max_null_fraction.is_some_and(|f| f > 0.0) {
                out.push(format!("checks.{name}.max_null_fraction"));
            }
            if c.unique {
                out.push(format!("checks.{name}.unique"));
            }
        }
        out
    }

    /// The columns in `schema` or with a rule on live rows, in the order of [`RULES_FILE`].
    pub(crate) fn checked_columns(&self) -> Vec<&str> {
        let schema = self.config.schema.as_deref().unwrap_or_default();
        self.columns
            .iter()
            .filter(|(c, live)| live.is_some() || schema.iter().any(|s| s.name == c.name))
            .map(|(c, _)| c.name.as_str())
            .collect()
    }
}

/// The lowest refused row of `col` among the `rows` that have its key: a value of another type,
/// or one that breaks a `live` rule.
#[cfg(any(test, feature = "package"))]
fn violation(
    col: &Column,
    live: Option<&Config>,
    rows: &[Map<String, Value>],
) -> Option<(usize, String)> {
    let (index, objs): (Vec<usize>, Vec<&Map<String, Value>>) = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r.contains_key(&col.name))
        .unzip();
    if objs.is_empty() {
        return None;
    }
    let build =
        |objs: &[&Map<String, Value>]| build_column(col, false, objs, json_as_exact_i64, "rules");
    // The rows before a value of another type may still break a rule.
    let (array, wrong_type) = match build(&objs) {
        Ok(a) => (a, None),
        Err(e) => match build(&objs[..e.row]) {
            Ok(a) => (a, Some((index[e.row], e.message))),
            Err(e) => return Some((index[e.row], e.message)),
        },
    };
    let failure = |a: ArrayRef| {
        let live = live?;
        let batch = match RecordBatch::try_from_iter([(col.name.as_str(), a)]) {
            Ok(b) => b,
            Err(e) => return Some(format!("rules: {e}")),
        };
        let mut errors = evaluate(&batch, live).into_iter().flat_map(|c| c.errors);
        errors.next().map(|e| format!("{}: {}", e.path, e.message))
    };
    // A live rule fails on some rows only if it fails on one of them: bisect to the first.
    let broken = failure(Arc::clone(&array)).map(|whole| {
        let (mut first, mut len) = (0, array.len());
        while len > 1 {
            let half = len / 2;
            if failure(array.slice(first, half)).is_some() {
                len = half;
            } else {
                first += half;
                len -= half;
            }
        }
        // Again on the row alone: with more rows, the count and the first rule may be others.
        let message = failure(array.slice(first, 1)).unwrap_or(whole);
        (index[first], message)
    });
    broken.or(wrong_type)
}

/// Result of one check, as serialized in `report.json`.
#[derive(Debug, Serialize)]
struct Check {
    check: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    column: Option<String>,
    passed: bool,
    observed: Value,
    expected: Value,
    /// Gate errors of a failed check; paths and counts only, never data values.
    #[serde(skip)]
    errors: Vec<ValidationError>,
}

impl Check {
    fn new(
        check: &'static str,
        column: Option<&str>,
        passed: bool,
        observed: Value,
        expected: Value,
    ) -> Self {
        let mut errors = Vec::new();
        if !passed {
            let path = column.map_or_else(|| check.to_owned(), |c| format!("checks.{c}.{check}"));
            let message = observed.get("count").and_then(Value::as_u64).map_or_else(
                || "check failed".to_owned(),
                |n| format!("{n} violating row(s)"),
            );
            errors.push(ValidationError::new(path, message));
        }
        Self {
            check,
            column: column.map(str::to_owned),
            passed,
            observed,
            expected,
            errors,
        }
    }
}

#[derive(Serialize)]
struct Report<'a> {
    v: u32,
    passed: bool,
    checks: &'a [Check],
}

/// Finite floats as JSON numbers; NaN / inf / -inf as strings (JSON has no such numbers).
fn fnum(x: f64) -> Value {
    if x.is_finite() {
        json!(x)
    } else {
        json!(x.to_string()) // "NaN" / "inf" / "-inf"
    }
}

/// `(passed, {count, examples})` of the values flagged by `bad`; examples are the first
/// [`EXAMPLES`] distinct flagged values in sorted order.
fn tally<T: Ord>(
    vals: impl Iterator<Item = Option<T>>,
    mut bad: impl FnMut(&T) -> bool,
    js: impl Fn(&T) -> Value,
) -> (bool, Value) {
    let (mut count, mut distinct) = (0u64, BTreeSet::new());
    for v in vals.flatten() {
        if bad(&v) {
            count += 1;
            distinct.insert(v);
        }
    }
    let examples: Vec<Value> = distinct.iter().take(EXAMPLES).map(js).collect();
    (count == 0, json!({ "count": count, "examples": examples }))
}

/// Total-order, involutive i64 key of a float (`-0.0` = `0.0`, one NaN), so floats sort and dedup
/// in a `BTreeSet`.
fn float_key(x: f64) -> i64 {
    let x = if x == 0.0 {
        0.0
    } else if x.is_nan() {
        f64::NAN
    } else {
        x
    };
    let b = x.to_bits() as i64;
    b ^ (((b >> 63) as u64) >> 1) as i64
}

fn float_from_key(k: i64) -> f64 {
    f64::from_bits((k ^ (((k >> 63) as u64) >> 1) as i64) as u64)
}

/// Exact mathematical comparison of an `i64` against an `f64` (`None` for `NaN`).
fn cmp_i64_f64(x: i64, y: f64) -> Option<Ordering> {
    if y.is_nan() {
        return None;
    }
    const MIN: f64 = -9_223_372_036_854_775_808.0; // -2^63 == i64::MIN (exact)
    const MAX_EXCL: f64 = 9_223_372_036_854_775_808.0; // +2^63 == i64::MAX + 1 (exact)
    if y < MIN {
        return Some(Ordering::Greater);
    }
    if y >= MAX_EXCL {
        return Some(Ordering::Less);
    }
    let floor = y.floor();
    // Safe: `MIN <= floor < MAX_EXCL`, and the largest `f64` below `2^63` is `2^63 - 1024 <= i64::MAX`.
    let lo = floor as i64;
    Some(if y == floor {
        x.cmp(&lo)
    } else if x <= lo {
        Ordering::Less
    } else {
        Ordering::Greater
    })
}

/// Exact mathematical comparison of two JSON numbers.
fn cmp_num(a: &Number, b: &Number) -> Option<Ordering> {
    const MAX_I64_EXCL: f64 = 9_223_372_036_854_775_808.0; // 2^63 (exact)
    const MAX_U64_EXCL: f64 = 18_446_744_073_709_551_616.0; // 2^64 (exact)
    let cmp_hi_u64_f64 = |u: u64, y: f64| -> Option<Ordering> {
        if y.is_nan() {
            None
        } else if y < MAX_I64_EXCL {
            Some(Ordering::Greater)
        } else if y >= MAX_U64_EXCL {
            Some(Ordering::Less)
        } else {
            // Every `f64` in `[2^63, 2^64)` is an exact integer multiple of 2048 <= u64::MAX.
            Some(u.cmp(&(y as u64)))
        }
    };
    match (a.as_i64(), b.as_i64()) {
        (Some(x), Some(y)) => Some(x.cmp(&y)),
        (Some(_), None) if b.is_u64() => Some(Ordering::Less),
        (None, Some(_)) if a.is_u64() => Some(Ordering::Greater),
        (Some(x), None) => cmp_i64_f64(x, b.as_f64()?),
        (None, Some(y)) => cmp_i64_f64(y, a.as_f64()?).map(Ordering::reverse),
        (None, None) => match (a.as_u64(), b.as_u64()) {
            (Some(x), Some(y)) => Some(x.cmp(&y)),
            (Some(x), None) => cmp_hi_u64_f64(x, b.as_f64()?),
            (None, Some(y)) => cmp_hi_u64_f64(y, a.as_f64()?).map(Ordering::reverse),
            (None, None) => a.as_f64()?.partial_cmp(&b.as_f64()?),
        },
    }
}

/// `min` / `max` check of one column: `(passed, observed extremum)`. NaN always fails; nulls are
/// ignored and an all-null column passes.
fn bound(a: &ArrayRef, b: &Bound, is_min: bool) -> (bool, Value) {
    match b {
        Bound::Num(n) => {
            let want = n.as_f64().unwrap_or(f64::NAN);
            let ok_f = |x: f64| if is_min { x >= want } else { x <= want };
            match a.data_type() {
                DataType::Int64 => {
                    let vals = a.as_primitive::<Int64Type>().iter().flatten();
                    let Some(x) = (if is_min { vals.min() } else { vals.max() }) else {
                        return (true, Value::Null);
                    };
                    let ord = match n.as_i64() {
                        Some(bi) => Some(x.cmp(&bi)),
                        None if n.is_u64() => Some(Ordering::Less), // bound above i64::MAX
                        None => cmp_i64_f64(x, want),
                    };
                    let passed = ord.is_some_and(|o| if is_min { o.is_ge() } else { o.is_le() });
                    (passed, json!(x))
                }
                DataType::Float64 => {
                    let ext = a.as_primitive::<Float64Type>().iter().flatten().try_fold(
                        None,
                        |acc: Option<f64>, v| {
                            if v.is_nan() {
                                return Err(());
                            }
                            Ok(Some(
                                acc.map_or(v, |p| if is_min == (v < p) { v } else { p }),
                            ))
                        },
                    );
                    match ext {
                        Err(()) => (false, json!("NaN")),
                        Ok(None) => (true, Value::Null),
                        Ok(Some(x)) => (ok_f(x), fnum(x)),
                    }
                }
                dt => (
                    false,
                    json!(format!("non-numeric column of type {}", type_name(dt))),
                ),
            }
        }
        Bound::Ts(TsBound { ms: want, .. }) => {
            let want = *want;
            match a.data_type() {
                DataType::Timestamp(TimeUnit::Millisecond, _) => {
                    let vals = a
                        .as_primitive::<TimestampMillisecondType>()
                        .iter()
                        .flatten();
                    let Some(x) = (if is_min { vals.min() } else { vals.max() }) else {
                        return (true, Value::Null);
                    };
                    let passed = if is_min { x >= want } else { x <= want };
                    (passed, json!(ms_to_rfc3339(x)))
                }
                dt => (
                    false,
                    json!(format!("non-timestamp column of type {}", type_name(dt))),
                ),
            }
        }
    }
}

/// `allowed` check: only string / int64 / bool columns.
fn allowed(a: &ArrayRef, list: &[Value]) -> (bool, Value) {
    match a.data_type() {
        DataType::Utf8 => {
            let ok: BTreeSet<&str> = list.iter().filter_map(Value::as_str).collect();
            tally(
                a.as_string::<i32>().iter(),
                |v| !ok.contains(v),
                |v| json!(v),
            )
        }
        DataType::Int64 => {
            let ok: BTreeSet<i64> = list.iter().filter_map(Value::as_i64).collect();
            tally(
                a.as_primitive::<Int64Type>().iter(),
                |v| !ok.contains(v),
                |v| json!(v),
            )
        }
        DataType::Boolean => {
            let ok: BTreeSet<bool> = list.iter().filter_map(Value::as_bool).collect();
            tally(a.as_boolean().iter(), |v| !ok.contains(v), |v| json!(v))
        }
        dt => (
            false,
            json!(format!("`allowed` is not supported on {}", type_name(dt))),
        ),
    }
}

/// `unique` check: `count` is the number of rows repeating an earlier value.
fn unique(a: &ArrayRef) -> (bool, Value) {
    fn dups<T: Ord + Copy>(
        it: impl Iterator<Item = Option<T>>,
        js: impl Fn(&T) -> Value,
    ) -> (bool, Value) {
        let mut seen = BTreeSet::new();
        tally(it, |v| !seen.insert(*v), js)
    }
    match a.data_type() {
        DataType::Utf8 => dups(a.as_string::<i32>().iter(), |v| json!(v)),
        DataType::Int64 => dups(a.as_primitive::<Int64Type>().iter(), |v| json!(v)),
        DataType::Date32 => dups(a.as_primitive::<Date32Type>().iter(), |v| json!(v)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            dups(a.as_primitive::<TimestampMillisecondType>().iter(), |v| {
                json!(ms_to_rfc3339(*v))
            })
        }
        DataType::Boolean => dups(a.as_boolean().iter(), |v| json!(v)),
        DataType::Float64 => dups(
            a.as_primitive::<Float64Type>()
                .iter()
                .map(|o| o.map(float_key)),
            |v| fnum(float_from_key(*v)),
        ),
        dt => (
            false,
            json!(format!("`unique` is not supported on {}", type_name(dt))),
        ),
    }
}

/// Column type name as in `with.schema` (`int64`, `string`, ...); Arrow's own name otherwise.
fn type_name(dt: &DataType) -> String {
    ColumnType::from_data_type(dt).map_or_else(|| dt.to_string(), |c| c.name().to_owned())
}

fn schema_check(batch: &RecordBatch, schema: &[Column], allow_extra: bool) -> Check {
    let bs = batch.schema();
    let (mut missing, mut mismatched) = (Vec::new(), Vec::new());
    for c in schema {
        match bs.field_with_name(&c.name) {
            Err(_) => missing.push(c.name.clone()),
            Ok(f) if *f.data_type() != c.ty.data_type() => {
                mismatched.push((c.name.clone(), type_name(f.data_type())));
            }
            Ok(_) => {}
        }
    }
    let extra: Vec<String> = if allow_extra {
        Vec::new()
    } else {
        bs.fields()
            .iter()
            .map(|f| f.name())
            .filter(|n| !schema.iter().any(|c| &c.name == *n))
            .cloned()
            .collect()
    };
    let passed = missing.is_empty() && mismatched.is_empty() && extra.is_empty();
    let observed = json!({
        "missing": missing,
        "mismatched": mismatched.iter().map(|(c, t)| json!({ "column": c, "found": t })).collect::<Vec<_>>(),
        "extra": extra,
    });
    let mut check = Check::new("schema", None, passed, observed, json!(schema));
    // one gate entry per offending column (names only, never values)
    check.errors = missing
        .iter()
        .map(|c| (c, "missing column".to_owned()))
        .chain(
            mismatched
                .iter()
                .map(|(c, t)| (c, format!("unexpected type {t}"))),
        )
        .chain(extra.iter().map(|c| (c, "unexpected column".to_owned())))
        .map(|(c, m)| ValidationError::new(format!("schema.{c}"), m))
        .collect();
    check
}

/// Runs every configured check, in fixed order: schema, min_rows, then columns alphabetically
/// with `max_null_fraction`, `min`, `max`, `allowed`, `unique`.
fn evaluate(batch: &RecordBatch, cfg: &Config) -> Vec<Check> {
    let mut out = Vec::new();
    if let Some(schema) = &cfg.schema {
        out.push(schema_check(batch, schema, cfg.allow_extra_columns));
    }
    if let Some(n) = cfg.min_rows {
        let rows = batch.num_rows() as u64;
        out.push(Check::new(
            "min_rows",
            None,
            rows >= n,
            json!(rows),
            json!(n),
        ));
    }
    for (name, c) in &cfg.checks {
        let col = batch.column_by_name(name);
        let mut push = |check, expected: Value, f: &dyn Fn(&ArrayRef) -> (bool, Value)| {
            let (passed, observed) = col.map_or((false, json!("missing column")), f);
            out.push(Check::new(check, Some(name), passed, observed, expected));
        };
        if let Some(max) = c.max_null_fraction {
            push("max_null_fraction", json!(max), &|a| {
                let f = if a.is_empty() {
                    0.0
                } else {
                    a.null_count() as f64 / a.len() as f64
                };
                (f <= max, json!(f))
            });
        }
        if let Some(b) = &c.min {
            push("min", b.to_value(), &|a| bound(a, b, true));
        }
        if let Some(b) = &c.max {
            push("max", b.to_value(), &|a| bound(a, b, false));
        }
        if let Some(list) = &c.allowed {
            push("allowed", json!(list), &|a| allowed(a, list));
        }
        if c.unique {
            push("unique", json!({ "count": 0 }), &unique);
        }
    }
    out
}

/// The `std/validate.tabular` block.
pub(crate) struct ValidateTabular {
    spec: BlockSpec,
}

impl ValidateTabular {
    /// Creates `std/validate.tabular`.
    ///
    /// Note: bump `BlockSpec.version` when the semantics of a check change.
    pub(crate) fn new() -> Self {
        let dataset = |name| Port::new(name, ArtifactKind::Dataset).with_format("parquet");
        let spec = BlockSpec::new("std/validate.tabular", "0.3.0", Stage::Preprocess)
            .with_input(dataset(DATA))
            .with_output(dataset(DATA))
            .with_output(Port::new(REPORT, ArtifactKind::Metrics).with_format("json"))
            .with_output(
                Port::new(STEP, ArtifactKind::Transform)
                    .with_format("json")
                    .with_flavor(RULES_FLAVOR),
            );
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<Config>());
        Self { spec }
    }
}

impl Block for ValidateTabular {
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
            let on_fail = cfg.on_fail;
            let input = inputs.get(DATA)?;
            let dir = ctx
                .store()
                .fetch(&input.id(), &ctx.workdir().join(DATA))
                .await?;
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (file, cancel) = (dir.join(DATA_FILE), ctx.cancel().clone());
            let (checks, columns) = blocking(move || {
                let batch = read_parquet_batch(&file, &cancel)?;
                // Columns of an unsupported type are left out of `rules.json`.
                let columns: Vec<Column> = batch
                    .schema()
                    .fields()
                    .iter()
                    .filter_map(|f| {
                        let ty = ColumnType::from_data_type(f.data_type())?;
                        Some(Column {
                            name: f.name().clone(),
                            ty,
                        })
                    })
                    .collect();
                Ok((evaluate(&batch, &cfg), columns))
            })
            .await?;
            let passed = checks.iter().all(|c| c.passed);

            let report = serde_json::to_vec(&Report {
                v: 1,
                passed,
                checks: &checks,
            })
            .map_err(|e| Error::Runtime(format!("failed to serialize report: {e}")))?;
            let report_path = ctx.workdir().join(REPORT_FILE);
            std::fs::write(&report_path, report)
                .map_err(|e| Error::Runtime(format!("{}: {e}", report_path.display())))?;
            let manifest = Manifest::new(ArtifactKind::Metrics, "json")
                .with_metadata_entry("passed", json!(passed));
            let drafts = OutputDrafts::new().with(
                REPORT,
                OutputDraft::new(manifest, DraftPayload::File(report_path)),
            );

            if passed {
                let rules = serde_json::to_vec(&RulesFile {
                    v: RULES_VERSION,
                    config: ctx.config().clone(),
                    columns,
                })
                .map_err(|e| Error::Runtime(format!("failed to serialize rules: {e}")))?;
                let rules_path = ctx.workdir().join(RULES_FILE);
                std::fs::write(&rules_path, rules)
                    .map_err(|e| Error::Runtime(format!("{}: {e}", rules_path.display())))?;
                let step = OutputDraft::new(
                    Manifest::new(ArtifactKind::Transform, "json").with_flavor(RULES_FLAVOR),
                    DraftPayload::File(rules_path),
                );
                let data = OutputDraft::new(input.manifest().clone(), DraftPayload::Dir(dir));
                return Ok(BlockOutcome::Produced(
                    drafts.with(DATA, data).with(STEP, step),
                ));
            }
            let errors: Vec<ValidationError> = checks.into_iter().flat_map(|c| c.errors).collect();
            match on_fail {
                OnFail::Fail => Err(Error::Validation(errors)),
                OnFail::Skip => Ok(BlockOutcome::Skipped {
                    reason: format!(
                        "validation failed: {}",
                        errors
                            .iter()
                            .map(|e| e.path.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    outputs: drafts,
                }),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatchIterator, StringArray,
        TimestampMillisecondArray,
    };
    use mallops_core::{
        ArtifactStore, BlockRegistry, CancelSource, MemorySecretProvider, MemoryStore,
        PipelineBuilder, RunId, RunSummary, Runtime, RuntimeConfig, Status,
    };

    use super::*;
    use crate::ingest::{hash_file, write_parquet};

    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "f",
                Arc::new(Float64Array::from(vec![
                    Some(0.5),
                    None,
                    Some(2.5),
                    Some(1.0),
                ])) as _,
            ),
            (
                "s",
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("a"),
                    None,
                ])) as _,
            ),
            (
                "b",
                Arc::new(BooleanArray::from(vec![true, false, true, true])) as _,
            ),
            ("d", Arc::new(Date32Array::from(vec![1, 2, 3, 3])) as _),
        ])
        .unwrap()
    }

    fn floats(v: Vec<Option<f64>>) -> RecordBatch {
        RecordBatch::try_from_iter([("f", Arc::new(Float64Array::from(v)) as ArrayRef)]).unwrap()
    }

    fn run_checks(batch: &RecordBatch, cfg: Value) -> Vec<Check> {
        evaluate(batch, &Config::parse(&cfg).unwrap())
    }

    /// The single check produced by `cfg`: `(passed, observed, expected)`.
    fn one(batch: &RecordBatch, cfg: Value) -> (bool, Value, Value) {
        let mut c = run_checks(batch, cfg);
        assert_eq!(c.len(), 1, "{c:?}");
        let c = c.remove(0);
        (c.passed, c.observed, c.expected)
    }

    fn col(name: &str, checks: Value) -> Value {
        json!({ "checks": { name: checks } })
    }

    #[test]
    fn validate_tabular_checks_schema_and_min_rows() {
        let b = batch();
        let (ok, ..) = one(
            &b,
            json!({ "schema": [{"name":"x","type":"int64"},{"name":"f","type":"float64"}] }),
        );
        assert!(ok);

        let (ok, obs, exp) = one(
            &b,
            json!({ "schema": [{"name":"x","type":"float64"},{"name":"zz","type":"string"}] }),
        );
        assert!(!ok);
        assert_eq!(obs["missing"], json!(["zz"]));
        assert_eq!(obs["mismatched"], json!([{"column":"x","found":"int64"}]));
        assert_eq!(obs["extra"], json!([]));
        assert_eq!(exp[0], json!({"name":"x","type":"float64"}));

        let only_x = json!([{"name":"x","type":"int64"}]);
        let (ok, obs, _) = one(
            &b,
            json!({ "schema": only_x, "allow_extra_columns": false }),
        );
        assert!(!ok);
        assert_eq!(obs["extra"], json!(["f", "s", "b", "d"]));

        assert!(one(&b, json!({ "min_rows": 4 })).0);
        let (ok, obs, exp) = one(&b, json!({ "min_rows": 5 }));
        assert!(!ok);
        assert_eq!((obs, exp), (json!(4), json!(5)));
    }

    #[test]
    fn validate_tabular_checks_null_fraction_and_range() {
        let b = batch();
        assert!(one(&b, col("f", json!({"max_null_fraction": 0.25}))).0);
        let (ok, obs, exp) = one(&b, col("f", json!({"max_null_fraction": 0.1})));
        assert!(!ok);
        assert_eq!((obs, exp), (json!(0.25), json!(0.1)));

        assert!(one(&b, col("x", json!({"min": 1}))).0);
        let (ok, obs, exp) = one(&b, col("x", json!({"min": 2})));
        assert!(!ok);
        assert_eq!((obs, exp), (json!(1), json!(2)));
        // bound above i64::MAX: every i64 is below it
        assert!(!one(&b, col("x", json!({"min": 9223372036854775808_u64}))).0);
        assert!(one(&b, col("x", json!({"max": 9223372036854775808_u64}))).0);
        // non-integer bound on an int column is compared as float
        assert!(one(&b, col("x", json!({"min": 0.5}))).0);
        assert!(!one(&b, col("x", json!({"min": 1.5}))).0);

        assert!(one(&b, col("x", json!({"max": 4}))).0);
        let (ok, obs, exp) = one(&b, col("x", json!({"max": 3})));
        assert!(!ok);
        assert_eq!((obs, exp), (json!(4), json!(3)));
        // float column, nulls ignored
        let c = run_checks(&b, col("f", json!({"min": 0.5, "max": 2.4})));
        assert!(c[0].passed && !c[1].passed);
        assert_eq!(c[1].observed, json!(2.5));

        // non-numeric column is a failed check, not an error
        let (ok, obs, _) = one(&b, col("s", json!({"min": 1})));
        assert!(!ok);
        assert!(obs.as_str().unwrap().contains("non-numeric"));
    }

    #[test]
    fn validate_tabular_checks_allowed_and_unique() {
        let b = batch();
        assert!(one(&b, col("s", json!({"allowed": ["a", "b"]}))).0);
        let (ok, obs, exp) = one(&b, col("s", json!({"allowed": ["a"]})));
        assert!(!ok);
        assert_eq!(obs, json!({"count": 1, "examples": ["b"]}));
        assert_eq!(exp, json!(["a"]));
        assert!(one(&b, col("x", json!({"allowed": [1, 2, 3, 4]}))).0);
        assert_eq!(
            one(&b, col("x", json!({"allowed": [1]}))).1,
            json!({"count": 3, "examples": [2, 3, 4]})
        );
        assert!(!one(&b, col("b", json!({"allowed": [true]}))).0);
        assert!(!one(&b, col("f", json!({"allowed": [1]}))).0);

        assert!(one(&b, col("x", json!({"unique": true}))).0);
        let (ok, obs, _) = one(&b, col("s", json!({"unique": true})));
        assert!(!ok); // null ignored, "a" repeats
        assert_eq!(obs, json!({"count": 1, "examples": ["a"]}));
        assert_eq!(
            one(&b, col("d", json!({"unique": true}))).1["examples"],
            json!([3])
        );
        assert!(!one(&b, col("b", json!({"unique": true}))).0);
        // -0.0 and 0.0 are the same value; NaNs too
        let z = floats(vec![
            Some(0.0),
            Some(-0.0),
            Some(f64::NAN),
            Some(f64::NAN),
            Some(1.0),
        ]);
        let (ok, obs, _) = one(&z, col("f", json!({"unique": true})));
        assert!(!ok);
        assert_eq!(obs["count"], 2);
        assert_eq!(obs["examples"], json!([0.0, "NaN"]));
    }

    #[test]
    fn validate_tabular_checks_examples_are_capped_and_sorted() {
        let vals = ["h", "c", "g", "a", "f", "b", "e", "d", "z"];
        let b = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vals.to_vec())) as ArrayRef,
        )])
        .unwrap();
        let (ok, obs, _) = one(&b, col("s", json!({"allowed": ["z"]})));
        assert!(!ok);
        assert_eq!(
            obs,
            json!({"count": 8, "examples": ["a", "b", "c", "d", "e"]})
        );

        let dup: Vec<i64> = (0..8).rev().chain(0..8).collect();
        let b = RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(dup)) as ArrayRef)])
            .unwrap();
        let (ok, obs, _) = one(&b, col("x", json!({"unique": true})));
        assert!(!ok);
        assert_eq!(obs, json!({"count": 8, "examples": [0, 1, 2, 3, 4]}));
    }

    #[test]
    fn validate_tabular_checks_missing_column_zero_rows_and_all_null() {
        let b = batch();
        let c = run_checks(
            &b,
            col(
                "nope",
                json!({"max_null_fraction": 0.5, "min": 0, "unique": true}),
            ),
        );
        assert_eq!(c.len(), 3);
        assert!(
            c.iter()
                .all(|c| !c.passed && c.observed == json!("missing column"))
        );

        let empty = floats(vec![]);
        assert!(one(&empty, col("f", json!({"max_null_fraction": 0.0}))).0);
        let nulls = floats(vec![None, None]);
        let c = run_checks(
            &nulls,
            col("f", json!({"min": 0, "max": 1, "unique": true})),
        );
        assert!(c.iter().all(|c| c.passed));
    }

    #[test]
    fn validate_tabular_checks_nan_fails_min_and_max() {
        let b = floats(vec![Some(1.0), Some(f64::NAN)]);
        for (cfg, name) in [(json!({"min": -10}), "min"), (json!({"max": 10}), "max")] {
            let (ok, obs, _) = one(&b, col("f", cfg));
            assert!(!ok, "NaN must fail {name}");
            assert_eq!(obs, json!("NaN"));
        }
        // NaN anywhere (not only last) fails both bounds
        for v in [
            vec![Some(f64::NAN), Some(1.0)],
            vec![Some(1.0), Some(f64::NAN), Some(2.0)],
            vec![None, Some(f64::NAN)],
        ] {
            let b = floats(v);
            for cfg in [json!({"min": -10}), json!({"max": 10})] {
                let (ok, obs, _) = one(&b, col("f", cfg));
                assert!(!ok);
                assert_eq!(obs, json!("NaN"));
            }
        }
        // infinities are ordinary out-of-range values, rendered as strings
        let b = floats(vec![Some(f64::INFINITY), Some(f64::NEG_INFINITY)]);
        assert_eq!(one(&b, col("f", json!({"max": 1}))).1, json!("inf"));
        assert_eq!(one(&b, col("f", json!({"min": 1}))).1, json!("-inf"));
    }

    #[test]
    fn validate_tabular_checks_report_layout_and_order() {
        let cfg = json!({
            "min_rows": 1,
            "schema": [{"name":"x","type":"int64"}],
            "checks": {
                "x": {"unique": true, "max": 9, "min": 0, "max_null_fraction": 0.0},
                "f": {"min": 0}
            }
        });
        let c = run_checks(&batch(), cfg);
        let order: Vec<_> = c.iter().map(|c| (c.check, c.column.as_deref())).collect();
        assert_eq!(
            order,
            [
                ("schema", None),
                ("min_rows", None),
                ("min", Some("f")),
                ("max_null_fraction", Some("x")),
                ("min", Some("x")),
                ("max", Some("x")),
                ("unique", Some("x")),
            ]
        );
        let raw = serde_json::to_string(&Report {
            v: 1,
            passed: true,
            checks: &c[1..2],
        })
        .unwrap();
        assert_eq!(
            raw,
            r#"{"v":1,"passed":true,"checks":[{"check":"min_rows","passed":true,"observed":4,"expected":1}]}"#
        );
    }

    #[test]
    fn validate_tabular_config_validation() {
        let ok = |v: Value| Config::parse(&v).is_ok();
        assert!(ok(json!({})));
        assert!(ok(json!({
            "schema": [{"name":"x","type":"date32"}], "allow_extra_columns": false,
            "min_rows": 3, "on_fail": "skip",
            "checks": {"x": {"min": 1, "max": 1.5, "allowed": ["a", 1, true], "unique": false}}
        })));
        assert!(!ok(json!({"bogus": 1})));
        assert!(!ok(json!({"on_fail": "nope"})));
        assert!(!ok(json!({"allow_extra_columns": false})));
        assert!(!ok(json!({"checks": {"x": {}}})));
        assert!(!ok(json!({"checks": {"x": {"unique": false}}})));
        assert!(!ok(json!({"checks": {"x": {"bogus": 1}}})));
        assert!(!ok(json!({"checks": {"x": {"min": 2, "max": 1}}})));
        assert!(!ok(
            json!({"checks": {"x": {"min": 9007199254740993_i64, "max": 9007199254740992_i64}}})
        ));
        assert!(ok(
            json!({"checks": {"x": {"min": 9007199254740992_i64, "max": 9007199254740993_i64}}})
        ));
        assert!(!ok(
            json!({"checks": {"x": {"min": 9007199254740993_i64, "max": 9007199254740992.0}}})
        ));
        assert!(ok(
            json!({"checks": {"x": {"min": 9007199254740992.0, "max": 9007199254740993_i64}}})
        ));
        assert!(!ok(
            json!({"checks": {"x": {"min": 9223372036854775808_u64, "max": 9223372036854775807_i64}}})
        ));
        assert!(ok(
            json!({"checks": {"x": {"min": 9223372036854775807_i64, "max": 9223372036854775808_u64}}})
        ));
        assert!(!ok(
            json!({"checks": {"x": {"min": 9223372036854775809_u64, "max": 9223372036854775808.0}}})
        ));
        assert!(ok(
            json!({"checks": {"x": {"min": 9223372036854775808.0, "max": 9223372036854775809_u64}}})
        ));
        assert!(!ok(json!({"checks": {"x": {"max_null_fraction": 1.5}}})));
        assert!(!ok(json!({"checks": {"x": {"max_null_fraction": -0.1}}})));
        assert!(!ok(json!({"checks": {"x": {"allowed": []}}})));
        assert!(!ok(json!({"checks": {"x": {"allowed": [1.5]}}})));
        assert!(!ok(json!({"checks": {"x": {"min": "1"}}})));
        assert!(!ok(json!({"schema": [{"name":"x","type":"int"}]})));
        assert!(!ok(json!({"checks": {"x": {"allowed": ["${secret:K}"]}}})));
        let e = Config::parse(&json!({"checks": {"x": {}}})).unwrap_err();
        assert!(matches!(e, Error::Config(_)));
    }

    fn timestamps(v: Vec<Option<i64>>) -> RecordBatch {
        let arr = TimestampMillisecondArray::from(v).with_timezone("UTC");
        RecordBatch::try_from_iter([("ts", Arc::new(arr) as ArrayRef)]).unwrap()
    }

    #[test]
    fn validate_tabular_checks_timestamp_schema_bounds_and_unique() {
        let t1 = parse_rfc3339_ms("2024-01-01T00:00:00Z").unwrap();
        let t2 = parse_rfc3339_ms("2024-06-15T12:30:00.500Z").unwrap();
        let t3 = parse_rfc3339_ms("2024-12-31T23:59:59Z").unwrap();
        let b = timestamps(vec![Some(t2), None, Some(t1), Some(t3)]);

        // schema accepts "timestamp" and reports "timestamp" on mismatch
        assert!(one(&b, json!({ "schema": [{"name":"ts","type":"timestamp"}] })).0);
        let (ok, obs, _) = one(&b, json!({ "schema": [{"name":"ts","type":"int64"}] }));
        assert!(!ok);
        assert_eq!(
            obs["mismatched"],
            json!([{"column":"ts","found":"timestamp"}])
        );

        // min: pass and fail (nulls ignored, expected = config string, observed = RFC 3339)
        assert!(one(&b, col("ts", json!({"min": "2024-01-01T00:00:00Z"}))).0);
        let (ok, obs, exp) = one(&b, col("ts", json!({"min": "2024-02-01T00:00:00+02:00"})));
        assert!(!ok);
        assert_eq!(obs, json!("2024-01-01T00:00:00.000Z"));
        assert_eq!(exp, json!("2024-02-01T00:00:00+02:00"));

        // max: pass and fail
        assert!(one(&b, col("ts", json!({"max": "2024-12-31T23:59:59Z"}))).0);
        let (ok, obs, exp) = one(&b, col("ts", json!({"max": "2024-06-30T00:00:00Z"})));
        assert!(!ok);
        assert_eq!(obs, json!("2024-12-31T23:59:59.000Z"));
        assert_eq!(exp, json!("2024-06-30T00:00:00Z"));

        // all-null and empty timestamp columns pass min/max with null observed
        let all_null = timestamps(vec![None, None]);
        let c = run_checks(
            &all_null,
            col(
                "ts",
                json!({"min": "2024-01-01T00:00:00Z", "max": "2024-12-31T00:00:00Z"}),
            ),
        );
        assert!(c.iter().all(|c| c.passed && c.observed.is_null()));

        let empty = timestamps(vec![]);
        let (ok, obs, _) = one(&empty, col("ts", json!({"min": "2024-01-01T00:00:00Z"})));
        assert!(ok);
        assert!(obs.is_null());

        // wrong column type for bound = failed check, not error
        let (ok, obs, _) = one(&b, col("ts", json!({"min": 0})));
        assert!(!ok);
        assert_eq!(obs, json!("non-numeric column of type timestamp"));

        let num_batch = batch();
        let (ok, obs, _) = one(&num_batch, col("x", json!({"min": "2024-01-01T00:00:00Z"})));
        assert!(!ok);
        assert_eq!(obs, json!("non-timestamp column of type int64"));

        // unique: pass without duplicates, fail with RFC 3339 duplicate examples
        assert!(one(&b, col("ts", json!({"unique": true}))).0);
        let dup = timestamps(vec![Some(t2), None, Some(t1), Some(t2), Some(t1), None]);
        let (ok, obs, _) = one(&dup, col("ts", json!({"unique": true})));
        assert!(!ok);
        assert_eq!(
            obs,
            json!({
                "count": 2,
                "examples": ["2024-01-01T00:00:00.000Z", "2024-06-15T12:30:00.500Z"]
            })
        );
    }

    #[test]
    fn validate_tabular_timestamp_config_validation() {
        let ok = |v: Value| Config::parse(&v).is_ok();
        let is_cfg_err = |v: Value| matches!(Config::parse(&v), Err(Error::Config(_)));

        // valid timestamp schema and bounds (including equal instant across offsets)
        assert!(ok(json!({
            "schema": [{"name": "ts", "type": "timestamp"}],
            "checks": {"ts": {
                "min": "2024-01-01T02:00:00+02:00",
                "max": "2024-01-01T00:00:00Z",
                "unique": true
            }}
        })));
        assert!(ok(
            json!({"checks": {"ts": {"min": "2024-01-01", "max": "2024-12-31T23:59:59Z"}}})
        ));

        // unparseable timestamp string in min or max
        assert!(is_cfg_err(
            json!({"checks": {"ts": {"min": "not-a-timestamp"}}})
        ));
        assert!(is_cfg_err(
            json!({"checks": {"ts": {"max": "not-a-timestamp"}}})
        ));

        // mixed numeric and timestamp bounds
        assert!(is_cfg_err(
            json!({"checks": {"ts": {"min": 0, "max": "2024-01-01T00:00:00Z"}}})
        ));
        assert!(is_cfg_err(
            json!({"checks": {"ts": {"min": "2024-01-01T00:00:00Z", "max": 100}}})
        ));

        // min > max in UTC milliseconds (including with timezone offsets)
        assert!(is_cfg_err(
            json!({"checks": {"ts": {"min": "2024-01-02T00:00:00Z", "max": "2024-01-01T00:00:00Z"}}})
        ));
        assert!(is_cfg_err(
            json!({"checks": {"ts": {"min": "2024-01-01T03:00:00+02:00", "max": "2024-01-01T00:00:00Z"}}})
        ));
    }

    #[test]
    fn validate_type_name_is_timestamp_only_for_ms_utc() {
        let ms = |tz: Option<&str>| DataType::Timestamp(TimeUnit::Millisecond, tz.map(Into::into));
        assert_eq!(type_name(&ms(Some("UTC"))), "timestamp");
        assert_ne!(type_name(&ms(None)), "timestamp");
        assert_ne!(type_name(&ms(Some("+00:00"))), "timestamp");
    }

    // ---- block + gate inside the runtime ----

    fn write_test_parquet(batch: &RecordBatch, path: &Path) {
        let cancel = CancelSource::new().token();
        let iter = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
        write_parquet(iter, path, path, &cancel).unwrap();
    }

    fn data_manifest() -> Manifest {
        Manifest::new(ArtifactKind::Dataset, "parquet").with_metadata_entry("target", json!("y"))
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
                let d = OutputDraft::new(data_manifest(), DraftPayload::File(path));
                Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", d)))
            })
        }
    }

    struct Down(BlockSpec);

    impl Block for Down {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async {
                let d = OutputDraft::new(
                    Manifest::new(ArtifactKind::Blob, "text"),
                    DraftPayload::Bytes(b"x".to_vec()),
                );
                Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", d)))
            })
        }
    }

    async fn gate_run(cfg: Value) -> (RunSummary, Arc<MemoryStore>) {
        gate_run_with(batch(), cfg).await
    }

    async fn gate_run_with(data: RecordBatch, cfg: Value) -> (RunSummary, Arc<MemoryStore>) {
        let store = Arc::new(MemoryStore::new());
        let s = gate_run_in(&store, Arc::new(ValidateTabular::new()), data, cfg).await;
        (s, store)
    }

    /// Runs `src -> val -> down` in `store`, with `validate` as the block of `val`.
    async fn gate_run_in(
        store: &Arc<MemoryStore>,
        validate: Arc<dyn Block>,
        data: RecordBatch,
        cfg: Value,
    ) -> RunSummary {
        let dataset = |n| Port::new(n, ArtifactKind::Dataset).with_format("parquet");
        let mut reg = BlockRegistry::new();
        let spec = BlockSpec::new("t/src", "1", Stage::Ingest).with_output(dataset("out"));
        reg.register(Arc::new(Src(spec, data))).unwrap();
        reg.register(validate).unwrap();
        reg.register(Arc::new(Down(
            BlockSpec::new("t/down", "1", Stage::Train)
                .with_input(dataset("in"))
                .with_output(Port::new("out", ArtifactKind::Blob)),
        )))
        .unwrap();
        let mut b = PipelineBuilder::new("validate");
        b.block("src", "t/src".parse().unwrap());
        b.block("val", "std/validate.tabular".parse().unwrap())
            .input("data", "src.out")
            .with(cfg);
        b.block("down", "t/down".parse().unwrap())
            .input("in", "val.data");
        let p = b.build(&reg).unwrap();
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(store) as Arc<dyn ArtifactStore>
        ));
        rt.run(&p).await.unwrap()
    }

    /// The JSON document `file` in the `port` output of `node`.
    async fn payload_json(
        store: &MemoryStore,
        s: &RunSummary,
        node: &str,
        port: &str,
        file: &str,
    ) -> Value {
        let dir = tempfile::tempdir().unwrap();
        let out = store
            .fetch(&s.nodes[node].outputs[port], &dir.path().join("p"))
            .await
            .unwrap();
        serde_json::from_slice(&std::fs::read(out.join(file)).unwrap()).unwrap()
    }

    async fn payload_digest(store: &MemoryStore, s: &RunSummary, node: &str, port: &str) -> String {
        let dir = tempfile::tempdir().unwrap();
        let out = store
            .fetch(&s.nodes[node].outputs[port], &dir.path().join("p"))
            .await
            .unwrap();
        hash_file(&out.join(DATA_FILE)).unwrap().to_string()
    }

    #[tokio::test]
    async fn validate_tabular_gate_pass_passes_data_through() {
        let cfg = json!({ "min_rows": 4, "checks": { "x": { "unique": true } } });
        let (s, store) = gate_run(cfg).await;
        assert!(s.is_success());
        assert_eq!(s.nodes["val"].status, Status::Succeeded);
        assert_eq!(s.nodes["down"].status, Status::Succeeded);

        let (src_id, out_id) = (
            s.nodes["src"].outputs["out"],
            s.nodes["val"].outputs["data"],
        );
        assert_ne!(src_id, out_id); // parents enter the id (ADR-0007 D3)
        let input = store.get(&src_id).await.unwrap().unwrap();
        let output = store.get(&out_id).await.unwrap().unwrap();
        assert_eq!(output.manifest().kind, input.manifest().kind);
        assert_eq!(output.manifest().format, input.manifest().format);
        assert_eq!(output.manifest().metadata, input.manifest().metadata);
        assert_eq!(output.manifest().parents, vec![src_id]);
        assert_eq!(
            payload_digest(&store, &s, "src", "out").await,
            payload_digest(&store, &s, "val", "data").await
        );

        let report = store
            .get(&s.nodes["val"].outputs["report"])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.manifest().kind, ArtifactKind::Metrics);
        assert_eq!(report.manifest().metadata["passed"], true);

        let step = store
            .get(&s.nodes["val"].outputs[STEP])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(step.manifest().kind, ArtifactKind::Transform);
        assert_eq!(step.manifest().format, "json");
        assert_eq!(step.manifest().flavor.as_deref(), Some(RULES_FLAVOR));
        assert_eq!(
            payload_json(&store, &s, "val", STEP, RULES_FILE).await,
            json!({
                "v": 1,
                "config": { "min_rows": 4, "checks": { "x": { "unique": true } } },
                "columns": [
                    { "name": "x", "type": "int64" },
                    { "name": "f", "type": "float64" },
                    { "name": "s", "type": "string" },
                    { "name": "b", "type": "bool" },
                    { "name": "d", "type": "date32" }
                ]
            })
        );
    }

    #[tokio::test]
    async fn validate_tabular_step_leaves_out_unsupported_types_and_reloads() {
        let data = RecordBatch::try_from_iter([
            (
                "small",
                Arc::new(arrow_array::Int32Array::from(vec![1, 2])) as ArrayRef,
            ),
            ("x", Arc::new(Int64Array::from(vec![1, 2])) as _),
        ])
        .unwrap();
        let cfg = json!({ "checks": { "x": { "min": 0 }, "small": { "max_null_fraction": 0.5 } } });
        let (s, store) = gate_run_with(data, cfg).await;
        assert!(s.is_success());
        let doc = payload_json(&store, &s, "val", STEP, RULES_FILE).await;
        assert_eq!(doc["columns"], json!([{ "name": "x", "type": "int64" }]));

        let dir = tempfile::tempdir().unwrap();
        let out = store
            .fetch(&s.nodes["val"].outputs[STEP], &dir.path().join("p"))
            .await
            .unwrap();
        let r = Rules::from_file(&out.join(RULES_FILE)).unwrap();
        assert_eq!(r.build_only(), ["checks.small.max_null_fraction"]);
        assert!(r.check(&live_rows(json!([{ "x": 3, "small": 1 }]))).is_ok());
        assert_eq!(refused(&r, json!([{ "x": -3 }])).0, Some(0));
    }

    /// `std/validate.tabular` 0.2.0: no `step` output.
    struct OldValidate(BlockSpec);

    impl Block for OldValidate {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async {
                let draft = |kind, format, bytes: &[u8]| {
                    OutputDraft::new(
                        Manifest::new(kind, format),
                        DraftPayload::Bytes(bytes.to_vec()),
                    )
                };
                Ok(BlockOutcome::Produced(
                    OutputDrafts::new()
                        .with(DATA, draft(ArtifactKind::Dataset, "parquet", b"x"))
                        .with(REPORT, draft(ArtifactKind::Metrics, "json", b"{}")),
                ))
            })
        }
    }

    #[tokio::test]
    async fn validate_tabular_reruns_over_a_cache_entry_of_0_2_0() {
        let dataset = |n| Port::new(n, ArtifactKind::Dataset).with_format("parquet");
        let old = || {
            let spec = BlockSpec::new("std/validate.tabular", "0.2.0", Stage::Preprocess)
                .with_input(dataset(DATA))
                .with_output(dataset(DATA))
                .with_output(Port::new(REPORT, ArtifactKind::Metrics).with_format("json"));
            Arc::new(OldValidate(spec))
        };
        let store = Arc::new(MemoryStore::new());
        let cfg = json!({ "min_rows": 1 });
        let s = gate_run_in(&store, old(), batch(), cfg.clone()).await;
        assert!(s.is_success() && !s.nodes["val"].outputs.contains_key(STEP));
        let s = gate_run_in(&store, old(), batch(), cfg.clone()).await;
        assert!(s.nodes["val"].cached, "the entry of 0.2.0 is in the cache");

        let new = || Arc::new(ValidateTabular::new());
        let s = gate_run_in(&store, new(), batch(), cfg.clone()).await;
        assert!(s.is_success());
        assert!(s.nodes["src"].cached, "same input as the entry of 0.2.0");
        assert!(!s.nodes["val"].cached);
        assert!(s.nodes["val"].outputs.contains_key(STEP));
        let s = gate_run_in(&store, new(), batch(), cfg).await;
        assert!(s.nodes["val"].cached && s.nodes["val"].outputs.contains_key(STEP));
    }

    #[tokio::test]
    async fn validate_tabular_gate_reads_timestamp_parquet() {
        let t = parse_rfc3339_ms("2024-01-01T00:00:00Z").unwrap();
        let cfg = |min: &str| {
            json!({
                "schema": [{"name": "ts", "type": "timestamp"}],
                "checks": { "ts": { "min": min, "unique": true } }
            })
        };
        let data = timestamps(vec![Some(t), None, Some(t + 1000)]);
        let (s, store) = gate_run_with(data.clone(), cfg("2024-01-01T00:00:00Z")).await;
        assert!(s.is_success());
        let report = store
            .get(&s.nodes["val"].outputs["report"])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.manifest().metadata["passed"], true);

        let (s, _) = gate_run_with(data, cfg("2024-01-01T00:00:01Z")).await;
        assert_eq!(s.nodes["val"].status, Status::Failed);
    }

    #[tokio::test]
    async fn validate_tabular_gate_fail_names_failed_checks() {
        let cfg = json!({
            "schema": [{"name":"x","type":"string"}, {"name":"zz","type":"int64"}],
            "min_rows": 99,
            "checks": { "s": { "allowed": ["a"] }, "x": { "min": 0 } }
        });
        let (s, _) = gate_run(cfg).await;
        assert!(!s.is_success());
        assert_eq!(s.nodes["val"].status, Status::Failed);
        assert!(s.nodes["val"].outputs.is_empty());
        assert_eq!(s.nodes["down"].status, Status::Cancelled);
        let Some(Error::Validation(errs)) = &s.nodes["val"].error else {
            panic!("expected a validation error: {:?}", s.nodes["val"].error);
        };
        let got: Vec<(&str, &str)> = errs
            .iter()
            .map(|e| (e.path.as_str(), e.message.as_str()))
            .collect();
        assert_eq!(
            got,
            [
                ("schema.zz", "missing column"),
                ("schema.x", "unexpected type int64"),
                ("min_rows", "check failed"),
                ("checks.s.allowed", "1 violating row(s)"),
            ]
        );
    }

    #[tokio::test]
    async fn validate_tabular_gate_skip_skips_downstream_keeps_report() {
        let cfg = json!({ "on_fail": "skip", "min_rows": 99 });
        let (s, store) = gate_run(cfg).await;
        assert!(s.is_success());
        assert_eq!(s.nodes["val"].status, Status::Skipped);
        assert_eq!(
            s.nodes["val"].reason.as_deref(),
            Some("validation failed: min_rows")
        );
        assert_eq!(s.nodes["down"].status, Status::Skipped);
        assert!(!s.nodes["val"].outputs.contains_key("data"));
        assert!(!s.nodes["val"].outputs.contains_key(STEP));
        let report = store
            .get(&s.nodes["val"].outputs["report"])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.manifest().metadata["passed"], false);

        let dir = tempfile::tempdir().unwrap();
        let p = store
            .fetch(&s.nodes["val"].outputs["report"], &dir.path().join("r"))
            .await
            .unwrap();
        let doc: Value =
            serde_json::from_slice(&std::fs::read(p.join(REPORT_FILE)).unwrap()).unwrap();
        assert_eq!(doc["v"], 1);
        assert_eq!(doc["passed"], false);
        assert_eq!(doc["checks"][0]["observed"], 4);
        assert_eq!(doc["checks"][0]["expected"], 99);
    }

    #[tokio::test]
    async fn validate_tabular_gate_missing_payload_is_runtime_error() {
        let store = Arc::new(MemoryStore::new());
        let m = Manifest::new(ArtifactKind::Dataset, "parquet");
        let id = store
            .put(m.clone(), mallops_core::PayloadSource::Bytes(b"x"))
            .await
            .unwrap();
        let wd = tempfile::tempdir().unwrap();
        let ctx = Context::new(
            RunId::new(),
            wd.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn ArtifactStore>,
            json!({}),
            CancelSource::new().token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let inputs = Inputs::new().with(DATA, mallops_core::Artifact::new(id, m));
        let e = ValidateTabular::new().run(&ctx, inputs).await;
        assert!(matches!(e, Err(Error::Runtime(_))), "{:?}", e.err());
    }

    #[tokio::test]
    async fn validate_tabular_cancelled_before_run() {
        let store = Arc::new(MemoryStore::new());
        let m = Manifest::new(ArtifactKind::Dataset, "parquet");
        let id = store
            .put(m.clone(), mallops_core::PayloadSource::Bytes(b"x"))
            .await
            .unwrap();
        let wd = tempfile::tempdir().unwrap();
        let cancel = CancelSource::new();
        cancel.cancel();
        let ctx = Context::new(
            RunId::new(),
            wd.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn ArtifactStore>,
            json!({}),
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        let inputs = Inputs::new().with(DATA, mallops_core::Artifact::new(id, m));
        let e = ValidateTabular::new().run(&ctx, inputs).await;
        assert!(matches!(e, Err(Error::Cancelled)), "{:?}", e.err());
    }

    #[test]
    fn validate_int64_bound_float_precision_above_2_pow_53() {
        let int_batch = |vals: Vec<i64>| {
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vals)) as ArrayRef)])
                .unwrap()
        };

        // 2^53 + 1 rounds down to 2^53 in f64: must fail `max: 2^53` (as float) and pass `min: 2^53`.
        let above = int_batch(vec![(1_i64 << 53) + 1]);
        assert!(!one(&above, col("x", json!({ "max": 9_007_199_254_740_992.0 }))).0);
        assert!(one(&above, col("x", json!({ "min": 9_007_199_254_740_992.0 }))).0);

        // 2^53 + 3 rounds up to 2^53 + 4 in f64: must fail `min: 2^53 + 4` (as float).
        let below = int_batch(vec![(1_i64 << 53) + 3]);
        assert!(!one(&below, col("x", json!({ "min": 9_007_199_254_740_996.0 }))).0);
        assert!(one(&below, col("x", json!({ "max": 9_007_199_254_740_996.0 }))).0);

        // i64::MAX == 2^63 - 1 rounds up to 2^63 in f64: must fail `min: 2^63`, pass `max: 2^63`.
        let hi = int_batch(vec![i64::MAX]);
        assert!(!one(&hi, col("x", json!({ "min": 9_223_372_036_854_775_808.0 }))).0);
        assert!(one(&hi, col("x", json!({ "max": 9_223_372_036_854_775_808.0 }))).0);
        assert!(!one(&hi, col("x", json!({ "max": 9_223_372_036_854_774_784.0 }))).0);

        // i64::MIN == -2^63 (exact in f64); i64::MIN + 1 rounds to -2^63 and must fail `max: -2^63`.
        let lo = int_batch(vec![i64::MIN]);
        assert!(
            one(
                &lo,
                col("x", json!({ "max": -9_223_372_036_854_775_808.0 }))
            )
            .0
        );
        assert!(
            one(
                &lo,
                col("x", json!({ "min": -9_223_372_036_854_775_808.0 }))
            )
            .0
        );
        assert!(one(&lo, col("x", json!({ "min": -1e20 }))).0);
        assert!(!one(&lo, col("x", json!({ "max": -1e20 }))).0);
        let lo_plus_one = int_batch(vec![i64::MIN + 1]);
        assert!(
            !one(
                &lo_plus_one,
                col("x", json!({ "max": -9_223_372_036_854_775_808.0 }))
            )
            .0
        );

        // Fractional bounds near 0 and near 2^52 (the largest range where f64 has fractions).
        let neg = int_batch(vec![-1]);
        assert!(!one(&neg, col("x", json!({ "min": -0.5 }))).0);
        assert!(one(&neg, col("x", json!({ "max": -0.5 }))).0);
        let zero = int_batch(vec![0]);
        assert!(one(&zero, col("x", json!({ "min": -0.5 }))).0);
        assert!(!one(&zero, col("x", json!({ "max": -0.5 }))).0);
        let near_52 = int_batch(vec![(1_i64 << 52) - 1]);
        assert!(
            !one(
                &near_52,
                col("x", json!({ "min": 4_503_599_627_370_495.5 }))
            )
            .0
        );
        assert!(
            one(
                &near_52,
                col("x", json!({ "max": 4_503_599_627_370_495.5 }))
            )
            .0
        );
        let at_52 = int_batch(vec![1_i64 << 52]);
        assert!(one(&at_52, col("x", json!({ "min": 4_503_599_627_370_495.5 }))).0);
        assert!(!one(&at_52, col("x", json!({ "max": 4_503_599_627_370_495.5 }))).0);
    }

    // ---- rules on live rows ----

    fn rules_bytes(cfg: Value, columns: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({ "v": 1, "config": cfg, "columns": columns })).unwrap()
    }

    fn rules(cfg: Value, columns: Value) -> Rules {
        Rules::from_slice(&rules_bytes(cfg, columns)).unwrap()
    }

    fn live_rows(v: Value) -> Vec<Map<String, Value>> {
        serde_json::from_value(v).unwrap()
    }

    fn refused(r: &Rules, rows: Value) -> (Option<usize>, String) {
        let e = r.check(&live_rows(rows)).unwrap_err();
        (e.index, e.message)
    }

    fn accepted(r: &Rules, rows: Value) -> bool {
        r.check(&live_rows(rows)).is_ok()
    }

    fn tenure() -> Rules {
        rules(
            json!({ "checks": { "tenure": { "min": 0, "max": 100, "max_null_fraction": 0.0 } } }),
            json!([{ "name": "tenure", "type": "int64" }, { "name": "y", "type": "string" }]),
        )
    }

    #[test]
    fn rules_refuse_out_of_range_without_the_value() {
        let r = tenure();
        assert!(accepted(&r, json!([{ "tenure": 0 }, { "tenure": 100.0 }])));
        let (i, m) = refused(&r, json!([{ "tenure": 5 }, { "tenure": -500 }]));
        assert_eq!(
            (i, m.as_str()),
            (Some(1), "checks.tenure.min: check failed")
        );
        let (i, m) = refused(&r, json!([{ "tenure": 777 }]));
        assert_eq!(
            (i, m.as_str()),
            (Some(0), "checks.tenure.max: check failed")
        );
        assert!(!m.contains("777"));
        // `allowed` counts its violating rows, as in `build`
        let r = rules(
            json!({ "checks": { "s": { "allowed": ["a"] } } }),
            json!([{ "name": "s", "type": "string" }]),
        );
        let (i, m) = refused(&r, json!([{ "s": "a" }, { "s": "zz-secret" }]));
        assert_eq!(
            (i, m.as_str()),
            (Some(1), "checks.s.allowed: 1 violating row(s)")
        );
        // timestamps are converted with the type of `columns`
        let r = rules(
            json!({ "checks": { "ts": { "min": "2024-01-01T00:00:00Z" } } }),
            json!([{ "name": "ts", "type": "timestamp" }]),
        );
        assert!(accepted(&r, json!([{ "ts": "2024-06-01T00:00:00Z" }])));
        let (i, m) = refused(&r, json!([{ "ts": "2023-06-01T00:00:00Z" }]));
        assert_eq!((i, m.as_str()), (Some(0), "checks.ts.min: check failed"));
    }

    #[test]
    fn rules_refuse_null_only_with_max_null_fraction_zero() {
        let (i, m) = refused(&tenure(), json!([{ "tenure": 1 }, { "tenure": null }]));
        assert_eq!(
            (i, m.as_str()),
            (Some(1), "checks.tenure.max_null_fraction: check failed")
        );
        // no null rule, or one that applies only in `build`: null is accepted
        for checks in [
            json!({ "min": 0 }),
            json!({ "min": 0, "max_null_fraction": 0.5 }),
        ] {
            let r = rules(
                json!({ "checks": { "t": checks } }),
                json!([{ "name": "t", "type": "int64" }]),
            );
            assert!(accepted(&r, json!([{ "t": null }, { "t": 3 }])));
            assert!(accepted(&r, json!([{ "t": null }])));
        }
    }

    #[test]
    fn rules_accept_repeated_values_of_a_unique_column() {
        let r = rules(
            json!({ "checks": { "t": { "min": 0, "unique": true } } }),
            json!([{ "name": "t", "type": "int64" }]),
        );
        assert!(accepted(&r, json!([{ "t": 1 }, { "t": 1 }])));
    }

    #[test]
    fn rules_find_the_first_broken_row_wherever_it_is() {
        let r = rules(
            json!({ "checks": { "t": { "min": 0, "allowed": [1, -1] } } }),
            json!([{ "name": "t", "type": "int64" }]),
        );
        for n in 1..=9 {
            for bad in 0..n {
                // every row from `bad` on breaks a rule, the first one only `min`
                let value = |i| {
                    if i < bad {
                        1
                    } else if i == bad {
                        -1
                    } else {
                        7
                    }
                };
                let rows: Vec<Value> = (0..n).map(|i| json!({ "t": value(i) })).collect();
                let expected = (Some(bad), "checks.t.min: check failed".into());
                assert_eq!(refused(&r, json!(rows)), expected, "{bad} of {n}");
            }
        }
    }

    #[test]
    fn rules_refuse_a_value_of_another_type() {
        let (i, m) = refused(&tenure(), json!([{ "tenure": 1 }, { "tenure": "abc" }]));
        assert_eq!(
            (i, m.as_str()),
            (Some(1), "column 'tenure': expected int64")
        );
        // also a column with no rule: the rows have the types of `rules.json`
        let (i, m) = refused(&tenure(), json!([{ "y": 1 }]));
        assert_eq!((i, m.as_str()), (Some(0), "column 'y': expected string"));
    }

    #[test]
    fn rules_refuse_an_extra_key_only_without_allow_extra_columns() {
        let cols = json!([{ "name": "a", "type": "int64" }]);
        let schema = json!([{ "name": "a", "type": "int64" }]);
        let rows = json!([{ "a": 1 }, { "a": 2, "private_key_name": "private-value" }]);
        let open = rules(json!({ "schema": schema }), cols.clone());
        assert!(accepted(&open, rows.clone()));
        let closed = rules(
            json!({ "schema": schema, "allow_extra_columns": false }),
            cols,
        );
        let (i, m) = refused(&closed, rows);
        assert_eq!((i, m.as_str()), (Some(1), "schema: unexpected column"));
        assert!(!m.contains("private"));
    }

    #[test]
    fn rules_accept_absent_keys() {
        let r = rules(
            json!({
                "schema": [{ "name": "a", "type": "int64" }],
                "checks": { "y": { "min": 0, "max_null_fraction": 0.0 } }
            }),
            json!([{ "name": "a", "type": "int64" }, { "name": "y", "type": "int64" }]),
        );
        assert!(accepted(&r, json!([{}])));
        assert!(accepted(&r, json!([{ "a": 1 }, { "a": 2 }])));
        // the target only in the past rows: checked where present, never a null where absent
        assert!(accepted(&r, json!([{ "a": 1, "y": 5 }, { "a": 2 }])));
        let (i, m) = refused(&r, json!([{ "a": 1 }, { "a": 2, "y": -1 }, { "a": 3 }]));
        assert_eq!((i, m.as_str()), (Some(1), "checks.y.min: check failed"));
        assert!(accepted(&r, json!([])));
    }

    #[test]
    fn rules_refuse_the_lowest_row() {
        let r = rules(
            json!({ "checks": { "a": { "max": 10 }, "b": { "max": 10 } } }),
            json!([{ "name": "a", "type": "int64" }, { "name": "b", "type": "int64" }]),
        );
        let rows = json!([{ "a": 1, "b": 1 }, { "a": 1, "b": 99 }, { "a": 99, "b": 1 }]);
        assert_eq!(
            refused(&r, rows),
            (Some(1), "checks.b.max: check failed".into())
        );
        // a broken rule before a value of another type, and the reverse
        let rows = json!([{ "a": 1 }, { "a": 99 }, { "a": "x" }]);
        assert_eq!(
            refused(&r, rows),
            (Some(1), "checks.a.max: check failed".into())
        );
        let rows = json!([{ "a": 1 }, { "a": "x" }, { "a": 99 }]);
        assert_eq!(
            refused(&r, rows),
            (Some(1), "column 'a': expected int64".into())
        );
        // the index counts every row, also those without the key
        let rows = json!([{ "b": 1 }, { "b": 2 }, { "a": 99 }]);
        assert_eq!(refused(&r, rows).0, Some(2));
        // an extra key in a later row than a broken rule
        let r = rules(
            json!({
                "schema": [{ "name": "a", "type": "int64" }],
                "allow_extra_columns": false,
                "checks": { "a": { "max": 10 } }
            }),
            json!([{ "name": "a", "type": "int64" }]),
        );
        let rows = json!([{ "a": 1 }, { "a": 99 }, { "a": 1, "zz": 0 }]);
        assert_eq!(refused(&r, rows).0, Some(1));
        let rows = json!([{ "a": 1, "zz": 0 }, { "a": 99 }]);
        assert_eq!(
            refused(&r, rows),
            (Some(0), "schema: unexpected column".into())
        );
    }

    #[test]
    fn rules_list_build_only_rules_and_checked_columns() {
        let r = rules(
            json!({
                "schema": [{ "name": "id", "type": "int64" }],
                "min_rows": 10,
                "checks": {
                    "id": { "unique": true },
                    "x": { "max_null_fraction": 0.2, "min": 0 },
                    "z": { "max_null_fraction": 0.0 }
                }
            }),
            json!([
                { "name": "z", "type": "bool" },
                { "name": "id", "type": "int64" },
                { "name": "free", "type": "string" },
                { "name": "x", "type": "float64" }
            ]),
        );
        assert_eq!(
            r.build_only(),
            ["min_rows", "checks.id.unique", "checks.x.max_null_fraction"]
        );
        assert_eq!(r.checked_columns(), ["z", "id", "x"]);
        assert!(rules(json!({}), json!([])).build_only().is_empty());
    }

    #[test]
    fn rules_file_is_checked() {
        let cols = json!([{ "name": "a", "type": "int64" }]);
        let err = |b: Vec<u8>| Rules::from_slice(&b).err().unwrap_or_default();
        let bad = |cfg: Value, columns: Value| err(rules_bytes(cfg, columns));
        assert!(err(b"not json".to_vec()).contains("expected"));
        assert!(
            err(br#"{"v":1,"config":{},"columns":[],"extra":1}"#.to_vec())
                .contains("unknown field")
        );
        assert!(err(br#"{"v":1,"config":{}}"#.to_vec()).contains("columns"));
        assert!(err(br#"{"v":2,"config":{},"columns":[]}"#.to_vec()).contains("version 2"));
        assert!(bad(json!({ "checks": { "a": {} } }), cols.clone()).contains("no active check"));
        assert!(
            bad(
                json!({ "checks": { "a": { "allowed": ["${secret:K}"] } } }),
                cols.clone()
            )
            .contains("secret")
        );
        assert!(
            bad(
                json!({}),
                json!([{ "name": "a", "type": "int64" }, { "name": "a", "type": "bool" }])
            )
            .contains("`a` is repeated")
        );
        assert!(bad(json!({}), json!([{ "name": "a", "type": "int32" }])).contains("int32"));
        let schema = |ty: &str| json!({ "schema": [{ "name": "a", "type": ty }] });
        assert!(bad(schema("string"), cols.clone()).contains("`schema` column `a`"));
        assert!(bad(schema("int64"), json!([])).contains("`schema` column `a`"));
        for live in [
            json!({ "min": 0 }),
            json!({ "allowed": [1] }),
            json!({ "max_null_fraction": 0.0 }),
        ] {
            let e = bad(json!({ "checks": { "b": live } }), cols.clone());
            assert!(e.contains("column `b`"), "{e}");
        }
        // rules that apply only in `build` need no column
        for build_only in [
            json!({ "unique": true }),
            json!({ "max_null_fraction": 0.5 }),
        ] {
            let b = rules_bytes(json!({ "checks": { "b": build_only } }), cols.clone());
            assert!(Rules::from_slice(&b).is_ok());
        }
        assert!(Rules::from_slice(&rules_bytes(schema("int64"), cols)).is_ok());

        let dir = tempfile::tempdir().unwrap();
        let e = Rules::from_file(&dir.path().join(RULES_FILE))
            .err()
            .unwrap();
        assert!(e.starts_with("rules.json: "), "{e}");
    }

    #[test]
    fn cmp_i64_f64_handles_non_finite_and_signed_zero() {
        assert_eq!(cmp_i64_f64(0, f64::NAN), None);
        assert_eq!(cmp_i64_f64(i64::MAX, f64::INFINITY), Some(Ordering::Less));
        assert_eq!(
            cmp_i64_f64(i64::MIN, f64::NEG_INFINITY),
            Some(Ordering::Greater)
        );
        assert_eq!(cmp_i64_f64(0, -0.0), Some(Ordering::Equal));
        assert_eq!(cmp_i64_f64(-1, -0.0), Some(Ordering::Less));
        assert_eq!(cmp_i64_f64(1, -0.0), Some(Ordering::Greater));
    }
}
