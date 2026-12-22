//! Time-series steps `lag`, `window` and `diff`: features computed from the **past** rows of each
//! series (rows grouped by `group_by`, ordered by `order_by`), never from the current row.
//!
//! The row order of the batch never changes: rows are visited in `(group_by, order_by)` order and
//! every result is written back at the row's original position. Rows without enough history get
//! null. Steps are not fitted: they are stored as-is in `transform.json` and replayed on any batch.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, UInt64Array};
use arrow_ord::sort::{LexicographicalComparator, SortColumn};
use arrow_schema::{Field, Schema};
use arrow_select::take::take;
use mallops_core::Error;
use serde::{Deserialize, Serialize};

use super::steps::to_float64;

/// `lag: { column, lags, order_by, group_by? }` → `<column>_lag<k>` = value `k` rows back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct LagStep {
    /// Numeric column to read.
    pub(crate) column: String,
    /// How many rows back, one new column per value.
    pub(crate) lags: Vec<usize>,
    /// Column that orders the rows of each series.
    pub(crate) order_by: String,
    /// Columns that identify a series; default: one series.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) group_by: Option<Vec<String>>,
}

/// `window: { column, size, aggs, order_by, group_by? }` → `<column>_<agg><size>` over the
/// `size` rows before the current one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct WindowStep {
    /// Numeric column to read.
    pub(crate) column: String,
    /// Number of previous rows in the window.
    pub(crate) size: usize,
    /// Aggregates to compute, one new column each.
    pub(crate) aggs: Vec<WindowAgg>,
    /// Column that orders the rows of each series.
    pub(crate) order_by: String,
    /// Columns that identify a series; default: one series.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) group_by: Option<Vec<String>>,
}

/// Aggregate of a `window` step; `std` is the sample standard deviation (`N - 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum WindowAgg {
    Mean,
    Min,
    Max,
    Sum,
    Std,
}

impl WindowAgg {
    fn name(self) -> &'static str {
        match self {
            Self::Mean => "mean",
            Self::Min => "min",
            Self::Max => "max",
            Self::Sum => "sum",
            Self::Std => "std",
        }
    }
}

/// `diff: { column, periods, order?, order_by, group_by? }` → `<column>_diff<p>` (order 1) or
/// `<column>_diff<p>_o2` (order 2), ending at the previous row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct DiffStep {
    /// Numeric column to read.
    pub(crate) column: String,
    /// Distances in rows, one new column per value.
    pub(crate) periods: Vec<usize>,
    /// Difference order: 1 or 2.
    #[serde(default = "first_order")]
    pub(crate) order: u8,
    /// Column that orders the rows of each series.
    pub(crate) order_by: String,
    /// Columns that identify a series; default: one series.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) group_by: Option<Vec<String>>,
}

fn first_order() -> u8 {
    1
}

/// Checks the column roles shared by every series step.
fn check_keys(
    name: &str,
    column: &str,
    order_by: &str,
    group_by: Option<&[String]>,
) -> Result<(), String> {
    if column.is_empty() || order_by.is_empty() {
        return Err(format!(
            "{name}.column and {name}.order_by must not be empty"
        ));
    }
    if column == order_by {
        return Err(format!("{name}.column must differ from {name}.order_by"));
    }
    if let Some(g) = group_by {
        if g.is_empty() {
            return Err(format!(
                "{name}.group_by must not be empty (omit it instead)"
            ));
        }
        if g.iter().enumerate().any(|(i, c)| g[..i].contains(c)) {
            return Err(format!("{name}.group_by contains duplicate columns"));
        }
    }
    if group_by.is_some_and(|g| g.iter().any(|c| c == column || c == order_by)) {
        return Err(format!(
            "{name}.group_by must not contain {name}.column or {name}.order_by"
        ));
    }
    Ok(())
}

/// Checks a list of row offsets: non-empty, each `>= 1`, no duplicates.
fn check_offsets(field: &str, values: &[usize]) -> Result<(), String> {
    if values.is_empty() {
        return Err(format!("{field} must not be empty"));
    }
    if values.contains(&0) {
        return Err(format!("{field} values must be >= 1"));
    }
    if let Some(v) = values
        .iter()
        .enumerate()
        .find_map(|(i, v)| values[..i].contains(v).then_some(v))
    {
        return Err(format!("{field} contains duplicate value {v}"));
    }
    Ok(())
}

impl LagStep {
    pub(super) fn check(&self) -> Result<(), String> {
        check_keys(
            "lag",
            &self.column,
            &self.order_by,
            self.group_by.as_deref(),
        )?;
        check_offsets("lag.lags", &self.lags)
    }
}

impl WindowStep {
    pub(super) fn check(&self) -> Result<(), String> {
        check_keys(
            "window",
            &self.column,
            &self.order_by,
            self.group_by.as_deref(),
        )?;
        if self.aggs.is_empty() {
            return Err("window.aggs must not be empty".into());
        }
        let aggs = &self.aggs;
        if let Some(a) = aggs
            .iter()
            .enumerate()
            .find_map(|(i, a)| aggs[..i].contains(a).then_some(a))
        {
            return Err(format!("window.aggs contains duplicate `{}`", a.name()));
        }
        if self.size == 0 || (self.size == 1 && aggs.contains(&WindowAgg::Std)) {
            return Err(
                "window.size must be >= 1 (>= 2 with `std`, the sample standard deviation)".into(),
            );
        }
        Ok(())
    }
}

impl DiffStep {
    pub(super) fn check(&self) -> Result<(), String> {
        check_keys(
            "diff",
            &self.column,
            &self.order_by,
            self.group_by.as_deref(),
        )?;
        check_offsets("diff.periods", &self.periods)?;
        if !matches!(self.order, 1 | 2) {
            return Err(format!("diff.order {} must be 1 or 2", self.order));
        }
        Ok(())
    }
}

/// Visit order of the rows: `perm[i]` is the original row at sorted position `i`, and
/// `start[i]` the sorted position where its group begins.
struct Timeline {
    perm: Vec<usize>,
    start: Vec<usize>,
}

impl Timeline {
    fn new(
        name: &str,
        batch: &RecordBatch,
        order_by: &str,
        group_by: Option<&[String]>,
    ) -> Result<Self, Error> {
        let group_by = group_by.unwrap_or_default();
        let mut keys = Vec::with_capacity(group_by.len() + 1);
        for col in group_by.iter().map(String::as_str).chain([order_by]) {
            let values = Arc::clone(
                batch
                    .column_by_name(col)
                    .ok_or_else(|| Error::Runtime(format!("{name}: missing column '{col}'")))?,
            );
            if values.null_count() > 0 {
                return Err(Error::Runtime(format!(
                    "{name}: column '{col}' contains nulls"
                )));
            }
            keys.push(SortColumn {
                values,
                options: None,
            });
        }
        let cmp_err = |e| Error::Runtime(format!("{name}: cannot order rows: {e}"));
        let full = LexicographicalComparator::try_new(&keys).map_err(cmp_err)?;
        let groups =
            LexicographicalComparator::try_new(&keys[..group_by.len()]).map_err(cmp_err)?;

        let mut perm: Vec<usize> = (0..batch.num_rows()).collect();
        perm.sort_by(|&a, &b| full.compare(a, b));
        let mut start = Vec::with_capacity(perm.len());
        for i in 0..perm.len() {
            if i > 0 && full.compare(perm[i - 1], perm[i]).is_eq() {
                return Err(Error::Runtime(format!(
                    "{name}: duplicate `{order_by}` value in rows {} and {} of the same series; missing `group_by`?",
                    perm[i - 1].min(perm[i]),
                    perm[i - 1].max(perm[i])
                )));
            }
            let new_group = i == 0 || groups.compare(perm[i - 1], perm[i]).is_ne();
            start.push(if new_group { i } else { start[i - 1] });
        }
        Ok(Self { perm, start })
    }

    /// Sorted position `back` rows before `i` in the same group, if any.
    fn back(&self, i: usize, back: usize) -> Option<usize> {
        i.checked_sub(back).filter(|&j| j >= self.start[i])
    }

    /// Computes `f(i)` for every sorted position and writes it at the row's original position.
    fn scatter<T: Clone>(&self, mut f: impl FnMut(usize) -> Option<T>) -> Vec<Option<T>> {
        let mut out = vec![None; self.perm.len()];
        for (i, &row) in self.perm.iter().enumerate() {
            out[row] = f(i);
        }
        out
    }
}

/// Source column of a step; a missing target gets a dedicated message (serving without history).
fn source<'a>(
    name: &str,
    batch: &'a RecordBatch,
    column: &str,
    target: Option<&str>,
) -> Result<&'a ArrayRef, Error> {
    batch.column_by_name(column).ok_or_else(|| {
        if target == Some(column) {
            Error::Runtime(format!(
                "{name} on target `{column}` needs history rows with the target: send the past rows with `{column}` set (null on the rows to predict)"
            ))
        } else {
            Error::Runtime(format!("{name}: missing column '{column}'"))
        }
    })
}

/// Source values as `f64` in original row order (int64 / float64 only).
fn float_values(name: &str, column: &str, array: &ArrayRef) -> Result<Vec<Option<f64>>, Error> {
    let values: Vec<Option<f64>> = to_float64(name, column, array)?
        .as_primitive::<Float64Type>()
        .iter()
        .collect();
    if values.iter().flatten().any(|v| !v.is_finite()) {
        return Err(Error::Runtime(format!(
            "{name}: column '{column}' contains non-finite value"
        )));
    }
    Ok(values)
}

/// Errors when an aggregate overflowed to ±inf from finite input.
fn finite(name: &str, column: &str, col: &[Option<f64>]) -> Result<(), Error> {
    if col.iter().flatten().any(|v| !v.is_finite()) {
        return Err(Error::Runtime(format!(
            "{name}: column '{column}' overflows f64"
        )));
    }
    Ok(())
}

/// Appends `columns` to `batch`, rejecting names already in its schema.
pub(super) fn append(
    name: &str,
    batch: &RecordBatch,
    columns: Vec<(String, ArrayRef)>,
) -> Result<RecordBatch, Error> {
    let schema = batch.schema();
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut arrays = batch.columns().to_vec();
    for (col, array) in columns {
        if schema.index_of(&col).is_ok() {
            return Err(Error::Runtime(format!(
                "{name}: output column '{col}' already exists"
            )));
        }
        fields.push(Field::new(col, array.data_type().clone(), true));
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| Error::Runtime(format!("{name}: {e}")))
}

/// Applies `lag`; output columns keep the source type.
pub(super) fn apply_lag(
    step: &LagStep,
    target: Option<&str>,
    batch: &RecordBatch,
) -> Result<RecordBatch, Error> {
    let src = source("lag", batch, &step.column, target)?;
    let tl = Timeline::new("lag", batch, &step.order_by, step.group_by.as_deref())?;
    let mut out = Vec::with_capacity(step.lags.len());
    for &k in &step.lags {
        let idx = tl.scatter(|i| tl.back(i, k).map(|j| tl.perm[j] as u64));
        let array = take(src.as_ref(), &UInt64Array::from(idx), None)
            .map_err(|e| Error::Runtime(format!("lag: {e}")))?;
        out.push((format!("{}_lag{k}", step.column), array));
    }
    append("lag", batch, out)
}

/// Applies `window`; null when the window is incomplete or contains a null.
pub(super) fn apply_window(
    step: &WindowStep,
    target: Option<&str>,
    batch: &RecordBatch,
) -> Result<RecordBatch, Error> {
    let src = source("window", batch, &step.column, target)?;
    let vals = float_values("window", &step.column, src)?;
    let tl = Timeline::new("window", batch, &step.order_by, step.group_by.as_deref())?;
    let size = step.size;
    // ponytail: O(n * size) per aggregate; switch to running sums if windows get large.
    let window = |i: usize| -> Option<Vec<f64>> {
        let lo = tl.back(i, size)?;
        (lo..i).map(|j| vals[tl.perm[j]]).collect()
    };
    let out = step
        .aggs
        .iter()
        .map(|&agg| {
            let col = tl.scatter(|i| {
                let w = window(i)?;
                let n = w.len() as f64;
                let sum: f64 = w.iter().sum();
                Some(match agg {
                    WindowAgg::Mean => sum / n,
                    WindowAgg::Sum => sum,
                    WindowAgg::Min => w.iter().copied().fold(f64::INFINITY, f64::min),
                    WindowAgg::Max => w.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                    WindowAgg::Std => {
                        let mean = sum / n;
                        (w.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>() / (n - 1.0)).sqrt()
                    }
                })
            });
            finite("window", &step.column, &col)?;
            Ok((
                format!("{}_{}{size}", step.column, agg.name()),
                Arc::new(Float64Array::from(col)) as ArrayRef,
            ))
        })
        .collect::<Result<_, Error>>()?;
    append("window", batch, out)
}

/// Applies `diff`: order 1 `x[t-1] - x[t-1-p]`, order 2 `x[t-1] - 2·x[t-1-p] + x[t-1-2p]`.
pub(super) fn apply_diff(
    step: &DiffStep,
    target: Option<&str>,
    batch: &RecordBatch,
) -> Result<RecordBatch, Error> {
    let src = source("diff", batch, &step.column, target)?;
    let vals = float_values("diff", &step.column, src)?;
    let tl = Timeline::new("diff", batch, &step.order_by, step.group_by.as_deref())?;
    let at = |i: usize, back: Option<usize>| tl.back(i, back?).and_then(|j| vals[tl.perm[j]]);
    let out = step
        .periods
        .iter()
        .map(|&p| {
            let col = tl.scatter(|i| {
                let (a, b) = (at(i, Some(1))?, at(i, p.checked_add(1))?);
                if step.order == 1 {
                    Some(a - b)
                } else {
                    let far = p.checked_mul(2).and_then(|v| v.checked_add(1));
                    Some(a - 2.0 * b + at(i, far)?)
                }
            });
            let suffix = if step.order == 1 { "" } else { "_o2" };
            finite("diff", &step.column, &col)?;
            Ok((
                format!("{}_diff{p}{suffix}", step.column),
                Arc::new(Float64Array::from(col)) as ArrayRef,
            ))
        })
        .collect::<Result<_, Error>>()?;
    append("diff", batch, out)
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringArray};

    use super::*;

    /// Two interleaved series (`g` = a / b), rows shuffled in time; `x` is the target-like source.
    fn panel() -> RecordBatch {
        // row: g, t, x
        // 0: a 3 30   1: b 1 100   2: a 1 10   3: b 2 null   4: a 2 20
        // 5: b 3 300  6: a 4 40    7: b 4 400  8: a 5 55
        RecordBatch::try_from_iter([
            (
                "g",
                Arc::new(StringArray::from(vec![
                    "a", "b", "a", "b", "a", "b", "a", "b", "a",
                ])) as ArrayRef,
            ),
            (
                "t",
                Arc::new(Int64Array::from(vec![3, 1, 1, 2, 2, 3, 4, 4, 5])) as _,
            ),
            (
                "x",
                Arc::new(Int64Array::from(vec![
                    Some(30),
                    Some(100),
                    Some(10),
                    None,
                    Some(20),
                    Some(300),
                    Some(40),
                    Some(400),
                    Some(55),
                ])) as _,
            ),
        ])
        .unwrap()
    }

    fn i64s(b: &RecordBatch, name: &str) -> Vec<Option<i64>> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<arrow_array::types::Int64Type>()
            .iter()
            .collect()
    }

    fn f64s(b: &RecordBatch, name: &str) -> Vec<Option<f64>> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<Float64Type>()
            .iter()
            .collect()
    }

    fn group() -> Option<Vec<String>> {
        Some(vec!["g".into()])
    }

    #[test]
    fn preprocess_series_lag_per_group_keeps_row_order_and_type() {
        let b = panel();
        let out = apply_lag(
            &LagStep {
                column: "x".into(),
                lags: vec![1, 2],
                order_by: "t".into(),
                group_by: group(),
            },
            None,
            &b,
        )
        .unwrap();
        // Original columns untouched, in place.
        assert_eq!(i64s(&out, "x"), i64s(&b, "x"));
        // a: t1=10 t2=20 t3=30 t4=40 t5=55; b: t1=100 t2=null t3=300 t4=400
        assert_eq!(
            i64s(&out, "x_lag1"),
            vec![
                Some(20),
                None,
                None,
                Some(100),
                Some(10),
                None,
                Some(30),
                Some(300),
                Some(40)
            ]
        );
        assert_eq!(
            i64s(&out, "x_lag2"),
            vec![
                Some(10),
                None,
                None,
                None,
                None,
                Some(100),
                Some(20),
                None,
                Some(30)
            ]
        );
    }

    #[test]
    fn preprocess_series_window_uses_past_rows_only() {
        let b = panel();
        let out = apply_window(
            &WindowStep {
                column: "x".into(),
                size: 2,
                aggs: vec![
                    WindowAgg::Mean,
                    WindowAgg::Min,
                    WindowAgg::Max,
                    WindowAgg::Sum,
                    WindowAgg::Std,
                ],
                order_by: "t".into(),
                group_by: group(),
            },
            None,
            &b,
        )
        .unwrap();
        // a at t3 (row 0): window {10, 20}; a at t4 (row 6): {20, 30}; a at t5 (row 8): {30, 40}.
        // b windows all contain the null at t2 except b at t4 (row 7): {null, 300} -> null too.
        let none = None;
        assert_eq!(
            f64s(&out, "x_mean2"),
            vec![
                Some(15.0),
                none,
                none,
                none,
                none,
                none,
                Some(25.0),
                none,
                Some(35.0)
            ]
        );
        assert_eq!(
            f64s(&out, "x_sum2"),
            vec![
                Some(30.0),
                none,
                none,
                none,
                none,
                none,
                Some(50.0),
                none,
                Some(70.0)
            ]
        );
        assert_eq!(f64s(&out, "x_min2")[8], Some(30.0));
        assert_eq!(f64s(&out, "x_max2")[8], Some(40.0));
        // Sample std of {30, 40}: sqrt(50).
        assert!((f64s(&out, "x_std2")[8].unwrap() - 50f64.sqrt()).abs() < 1e-12);
        // The current value (55 at row 8) never enters its own window: changing it changes nothing.
        let mut x: Vec<Option<i64>> = i64s(&b, "x");
        x[8] = Some(-1_000);
        let b2 = RecordBatch::try_from_iter([
            ("g", Arc::clone(b.column(0))),
            ("t", Arc::clone(b.column(1))),
            ("x", Arc::new(Int64Array::from(x)) as ArrayRef),
        ])
        .unwrap();
        let out2 = apply_window(
            &WindowStep {
                column: "x".into(),
                size: 2,
                aggs: vec![WindowAgg::Mean],
                order_by: "t".into(),
                group_by: group(),
            },
            None,
            &b2,
        )
        .unwrap();
        assert_eq!(f64s(&out2, "x_mean2"), f64s(&out, "x_mean2"));
    }

    #[test]
    fn preprocess_series_diff_orders() {
        let b = panel();
        let step = |order| DiffStep {
            column: "x".into(),
            periods: vec![1],
            order,
            order_by: "t".into(),
            group_by: group(),
        };
        let o1 = apply_diff(&step(1), None, &b).unwrap();
        // a: row0 (t3) 20-10, row6 (t4) 30-20, row8 (t5) 40-30; b: row7 (t4) 300-null = null.
        let none = None;
        assert_eq!(
            f64s(&o1, "x_diff1"),
            vec![
                Some(10.0),
                none,
                none,
                none,
                none,
                none,
                Some(10.0),
                none,
                Some(10.0)
            ]
        );
        let o2 = apply_diff(&step(2), None, &b).unwrap();
        // a: row6 (t4) 30-2*20+10 = 0, row8 (t5) 40-2*30+20 = 0.
        assert_eq!(
            f64s(&o2, "x_diff1_o2"),
            vec![
                none,
                none,
                none,
                none,
                none,
                none,
                Some(0.0),
                none,
                Some(0.0)
            ]
        );
        assert!(o2.column_by_name("x_diff1").is_none());

        // Non-linear past (squares, rows shuffled): the sign and the `p > 1` offsets matter.
        let sq = RecordBatch::try_from_iter([
            (
                "t",
                Arc::new(Int64Array::from(vec![5, 0, 3, 1, 4, 2])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(Float64Array::from(vec![36.0, 1.0, 16.0, 4.0, 25.0, 9.0])) as _,
            ),
        ])
        .unwrap();
        let sq_step = |order, periods: Vec<usize>| DiffStep {
            column: "x".into(),
            periods,
            order,
            order_by: "t".into(),
            group_by: None,
        };
        let none = None;
        // Output rows follow input rows (t = 5, 0, 3, 1, 4, 2).
        let o2 = apply_diff(&sq_step(2, vec![1, 2]), None, &sq).unwrap();
        assert_eq!(
            f64s(&o2, "x_diff1_o2"),
            vec![Some(2.0), none, Some(2.0), none, Some(2.0), none]
        );
        // t = 5 only: 25 - 2*9 + 1 = 8.
        assert_eq!(
            f64s(&o2, "x_diff2_o2"),
            vec![Some(8.0), none, none, none, none, none]
        );
        let o1 = apply_diff(&sq_step(1, vec![2]), None, &sq).unwrap();
        assert_eq!(
            f64s(&o1, "x_diff2"),
            vec![Some(16.0), none, Some(8.0), none, Some(12.0), none]
        );
        // Huge periods must not overflow: just no history.
        let huge = apply_diff(&sq_step(2, vec![usize::MAX]), None, &sq).unwrap();
        assert!(
            f64s(&huge, "x_diff18446744073709551615_o2")
                .iter()
                .all(Option::is_none)
        );
    }

    #[test]
    fn preprocess_series_check_keys_rejects_degenerate_roles() {
        let lag = |column: &str, order_by: &str, group_by: Option<Vec<String>>| LagStep {
            column: column.into(),
            lags: vec![1],
            order_by: order_by.into(),
            group_by,
        };
        let err = |s: LagStep| s.check().unwrap_err();
        assert!(err(lag("", "t", None)).contains("must not be empty"));
        assert!(err(lag("x", "", None)).contains("must not be empty"));
        assert!(err(lag("x", "t", Some(vec![]))).contains("must not be empty"));
        assert!(
            err(lag("x", "t", Some(vec!["g".into(), "g".into()]))).contains("duplicate columns")
        );
        assert!(lag("x", "t", Some(vec!["g".into()])).check().is_ok());
    }

    #[test]
    fn preprocess_series_runtime_errors() {
        let b = panel();
        let lag = |group_by, order_by: &str| LagStep {
            column: "x".into(),
            lags: vec![1],
            order_by: order_by.into(),
            group_by,
        };
        let msg = |r: Result<RecordBatch, Error>| match r {
            Err(Error::Runtime(m)) => m,
            other => panic!("expected Error::Runtime, got {other:?}"),
        };
        // Duplicate timestamps without group_by.
        assert!(msg(apply_lag(&lag(None, "t"), None, &b)).contains("missing `group_by`"));
        // Nulls in order_by.
        assert!(msg(apply_lag(&lag(None, "x"), None, &b)).contains("contains nulls"));
        // Output already exists.
        let once = apply_lag(&lag(group(), "t"), None, &b).unwrap();
        assert!(msg(apply_lag(&lag(group(), "t"), None, &once)).contains("already exists"));
        // Missing target source at serving time gets a dedicated message.
        let no_x = b.project(&[0, 1]).unwrap();
        assert!(
            msg(apply_lag(&lag(group(), "t"), Some("x"), &no_x)).contains("needs history rows")
        );
        assert!(msg(apply_lag(&lag(group(), "t"), None, &no_x)).contains("missing column 'x'"));
        // Non-finite sources are rejected like in `impute` / `scale`.
        let nan = RecordBatch::try_from_iter([
            ("t", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "x",
                Arc::new(Float64Array::from(vec![1.0, f64::NAN, 3.0])) as _,
            ),
        ])
        .unwrap();
        let w = WindowStep {
            column: "x".into(),
            size: 1,
            aggs: vec![WindowAgg::Sum],
            order_by: "t".into(),
            group_by: None,
        };
        assert!(msg(apply_window(&w, None, &nan)).contains("non-finite"));
        // window / diff need numeric sources.
        let w = WindowStep {
            column: "g".into(),
            size: 1,
            aggs: vec![WindowAgg::Sum],
            order_by: "t".into(),
            group_by: None,
        };
        let dedup = b.slice(0, 3);
        assert!(msg(apply_window(&w, None, &dedup)).contains("unsupported type"));
    }

    #[test]
    fn preprocess_series_window_and_diff_reject_overflow() {
        let b = batch_xt(vec![f64::MAX, f64::MAX, f64::MAX]);
        let w = WindowStep {
            column: "x".into(),
            size: 2,
            aggs: vec![WindowAgg::Sum],
            order_by: "t".into(),
            group_by: None,
        };
        let err = apply_window(&w, None, &b).unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");
        assert!(err.to_string().contains("overflows"), "{err}");
        let b = batch_xt(vec![f64::MAX, -f64::MAX, 0.0]);
        let d = DiffStep {
            column: "x".into(),
            periods: vec![1],
            order: 1,
            order_by: "t".into(),
            group_by: None,
        };
        let err = apply_diff(&d, None, &b).unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err:?}");
        assert!(err.to_string().contains("overflows"), "{err}");
    }

    fn batch_xt(x: Vec<f64>) -> RecordBatch {
        let t: Vec<i64> = (0..x.len() as i64).collect();
        RecordBatch::try_from_iter([
            ("x", Arc::new(Float64Array::from(x)) as ArrayRef),
            ("t", Arc::new(Int64Array::from(t)) as ArrayRef),
        ])
        .unwrap()
    }
}
