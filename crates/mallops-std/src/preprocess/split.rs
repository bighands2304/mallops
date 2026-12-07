//! Seeded deterministic row splitting into `train` / optional `validation` / `test`.
//!
//! Uses an internal SplitMix64 PRNG and Fisher-Yates shuffle (no external RNG crate):
//! the first `floor(n * test)` indices of the permutation form `test`, the next
//! `floor(n * validation)` form `validation` (if configured), and the remainder form `train`.
//! Keeping `test` first ensures the `test` partition is unchanged when `validation` is toggled
//! with the same seed. Each partition is sorted by original row index so relative row order is
//! preserved.
//!
//! With `by`, rows are instead ordered by that column (no shuffle): the oldest values form
//! `train`, then `validation`, then `test`; rows tied on a boundary all go to the later partition.

use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_ord::ord::make_comparator;
use arrow_schema::{DataType, SortOptions};
use arrow_select::take::take_record_batch;
use mallops_core::Error;

use super::SplitStep;

/// Partitioned batches produced by [`split_batch`].
pub(crate) struct SplitBatches {
    pub(crate) train: RecordBatch,
    pub(crate) validation: Option<RecordBatch>,
    pub(crate) test: RecordBatch,
}

impl SplitBatches {
    /// Applies `f` to every partition (`train`, `test`, and `validation` if present).
    pub(crate) fn map<F>(&mut self, mut f: F) -> Result<(), Error>
    where
        F: FnMut(&RecordBatch) -> Result<RecordBatch, Error>,
    {
        self.train = f(&self.train)?;
        self.test = f(&self.test)?;
        if let Some(val) = self.validation.as_ref() {
            self.validation = Some(f(val)?);
        }
        Ok(())
    }

    /// Ensures `train`, `test`, and any configured `validation` partition are non-empty.
    pub(crate) fn check_non_empty(&self) -> Result<(), Error> {
        ensure_non_empty("train", self.train.num_rows())?;
        ensure_non_empty("test", self.test.num_rows())?;
        if let Some(val) = &self.validation {
            ensure_non_empty("validation", val.num_rows())?;
        }
        Ok(())
    }
}

/// Returns [`Error::Runtime`] if `rows == 0` for the named partition.
pub(crate) fn ensure_non_empty(partition: &str, rows: usize) -> Result<(), Error> {
    if rows == 0 {
        return Err(Error::Runtime(format!(
            "empty `{partition}` partition (0 rows)"
        )));
    }
    Ok(())
}

/// Minimal deterministic SplitMix64 PRNG.
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Unbiased uniform index in `0..bound` (`bound > 0`).
    fn gen_range(&mut self, bound: usize) -> usize {
        let bound_u64 = bound as u64;
        let threshold = bound_u64.wrapping_neg() % bound_u64;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return (r % bound_u64) as usize;
            }
        }
    }
}

fn take_rows(batch: &RecordBatch, indices: Vec<u64>) -> Result<RecordBatch, Error> {
    let idx = UInt64Array::from(indices);
    take_record_batch(batch, &idx)
        .map_err(|e| Error::Runtime(format!("split: failed to slice rows: {e}")))
}

/// Row order plus the `(train, validation, test)` ranges into it.
type Plan = (Vec<u64>, Range<usize>, Range<usize>, Range<usize>);

/// Orders rows by `by` (stable) and moves each boundary back to the start of its run of equal
/// values, so tied rows all go to the later partition.
fn time_plan(
    batch: &RecordBatch,
    by: &str,
    n: usize,
    train_end: usize,
    val_end: usize,
) -> Result<Plan, Error> {
    let col = batch
        .column_by_name(by)
        .ok_or_else(|| Error::Runtime(format!("split.by column `{by}` not found")))?;
    if !matches!(
        col.data_type(),
        DataType::Int64 | DataType::Float64 | DataType::Date32 | DataType::Timestamp(_, _)
    ) {
        return Err(Error::Runtime(format!(
            "split.by column `{by}` has type `{}`; expected int64, float64, date32 or timestamp",
            col.data_type()
        )));
    }
    if col.null_count() > 0 {
        return Err(Error::Runtime(format!(
            "split.by column `{by}` contains nulls"
        )));
    }
    if col
        .as_primitive_opt::<Float64Type>()
        .is_some_and(|f| f.values().iter().any(|v| !v.is_finite()))
    {
        return Err(Error::Runtime(format!(
            "split.by column `{by}` contains non-finite value"
        )));
    }
    let cmp = make_comparator(col, col, SortOptions::default())
        .map_err(|e| Error::Runtime(format!("split: cannot compare `{by}`: {e}")))?;
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| cmp(a, b));
    let tied = |p: usize| p > 0 && p < n && cmp(order[p - 1], order[p]).is_eq();
    let snap = |mut p: usize| {
        while tied(p) {
            p -= 1;
        }
        p
    };
    let (a, b) = (snap(train_end), snap(val_end));
    let perm = order.into_iter().map(|i| i as u64).collect();
    Ok((perm, 0..a, a..b, b..n))
}

/// Splits `batch` deterministically according to `step`.
///
/// # Errors
///
/// [`Error::Runtime`] if the dataset is empty or any requested partition (`train`, `test`, or
/// configured `validation`) would have zero rows, or if `by` is missing, null-containing or of an
/// unsupported type.
pub(crate) fn split_batch(batch: &RecordBatch, step: &SplitStep) -> Result<SplitBatches, Error> {
    let n = batch.num_rows();
    if n == 0 {
        return Err(Error::Runtime(
            "split: cannot split an empty dataset (0 rows)".into(),
        ));
    }

    let test_len = ((n as f64) * step.test).floor() as usize;
    ensure_non_empty("test", test_len)?;

    let val_len = match step.validation {
        Some(ratio) => {
            let len = ((n as f64) * ratio).floor() as usize;
            ensure_non_empty("validation", len)?;
            len
        }
        None => 0,
    };

    ensure_non_empty("train", n.saturating_sub(test_len + val_len))?;

    let (perm, train_r, val_r, test_r) = match &step.by {
        Some(by) => time_plan(batch, by, n, n - test_len - val_len, n - test_len)?,
        None => {
            // `seed` is guaranteed by `PreprocessConfig::check` when `by` is absent.
            let mut rng = SplitMix64::new(step.seed.unwrap_or_default());
            let mut perm: Vec<u64> = (0..n as u64).collect();
            for i in (1..n).rev() {
                let j = rng.gen_range(i + 1);
                perm.swap(i, j);
            }
            let (t, v) = (test_len, test_len + val_len);
            (perm, v..n, t..v, 0..t)
        }
    };

    let slice = |range: Range<usize>| -> Result<RecordBatch, Error> {
        let mut idx = perm[range].to_vec();
        idx.sort_unstable();
        take_rows(batch, idx)
    };

    let batches = SplitBatches {
        train: slice(train_r)?,
        validation: step.validation.map(|_| slice(val_r)).transpose()?,
        test: slice(test_r)?,
    };
    if step.by.is_some() {
        batches.check_non_empty().map_err(|e| match e {
            Error::Runtime(m) => Error::Runtime(format!(
                "{m}: rows tied on `by` at a boundary all go to the later partition (ties)"
            )),
            e => e,
        })?;
    }
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    fn id_batch(n: usize) -> RecordBatch {
        let ids: Vec<i64> = (0..n as i64).collect();
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(ids)) as ArrayRef)]).unwrap()
    }

    fn ids(batch: &RecordBatch) -> Vec<i64> {
        batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    #[test]
    fn preprocess_steps_split_disjoint_complete_and_floor_counts() {
        let b = id_batch(15);
        let all: BTreeSet<i64> = (0..15).collect();

        // floor(15 * 0.2) = 3 test, floor(15 * 0.25) = 3 validation, 9 train.
        let s = split_batch(
            &b,
            &SplitStep {
                test: 0.2,
                validation: Some(0.25),
                seed: Some(7),
                by: None,
            },
        )
        .unwrap();
        let train = ids(&s.train);
        let val = ids(s.validation.as_ref().unwrap());
        let test = ids(&s.test);

        assert_eq!(test.len(), 3);
        assert_eq!(val.len(), 3);
        assert_eq!(train.len(), 9);
        assert!(train.windows(2).all(|w| w[0] < w[1]));
        assert!(val.windows(2).all(|w| w[0] < w[1]));
        assert!(test.windows(2).all(|w| w[0] < w[1]));

        let mut seen = BTreeSet::new();
        for id in train.iter().chain(&val).chain(&test) {
            assert!(seen.insert(*id), "duplicate id {id}");
        }
        assert_eq!(seen, all);

        // Without validation, same seed produces the exact same test partition.
        let s2 = split_batch(
            &b,
            &SplitStep {
                test: 0.2,
                validation: None,
                seed: Some(7),
                by: None,
            },
        )
        .unwrap();
        assert_eq!(ids(&s2.test), test);
        assert!(s2.validation.is_none());
        assert_eq!(s2.train.num_rows(), 12);
    }

    fn ts_batch(ts: Vec<Option<i64>>) -> RecordBatch {
        let ids: Vec<i64> = (0..ts.len() as i64).collect();
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            (
                "ts",
                Arc::new(arrow_array::TimestampMillisecondArray::from(ts)) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    fn by_step(validation: Option<f64>) -> SplitStep {
        SplitStep {
            test: 0.2,
            validation,
            seed: None,
            by: Some("ts".into()),
        }
    }

    fn ts_of(rows: &[i64], ts: &[i64]) -> Vec<i64> {
        rows.iter().map(|&i| ts[i as usize]).collect()
    }

    #[test]
    fn preprocess_split_by_orders_partitions_and_sends_ties_to_later_one() {
        // Shuffled input, ties on the boundaries; n = 10 -> floor: 2 test, 2 validation, 6 train.
        let ts = vec![5, 1, 9, 3, 3, 7, 8, 2, 6, 8];
        let b = ts_batch(ts.iter().map(|&t| Some(t)).collect());
        let s = split_batch(&b, &by_step(Some(0.2))).unwrap();
        let (train, val, test) = (
            ts_of(&ids(&s.train), &ts),
            ts_of(&ids(s.validation.as_ref().unwrap()), &ts),
            ts_of(&ids(&s.test), &ts),
        );
        // Sorted: 1 2 3 3 5 6 7 8 8 9; the test boundary splits the 8s, so both go to test.
        assert_eq!(test, vec![9, 8, 8]);
        assert!(train.iter().max() < val.iter().min());
        assert!(val.iter().max() < test.iter().min());
        assert_eq!(train.len() + val.len() + test.len(), 10);
        // Original row order is preserved inside each partition.
        assert!(ids(&s.train).windows(2).all(|w| w[0] < w[1]));
        assert!(ids(&s.test).windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn preprocess_split_by_rejects_non_finite_float() {
        let b = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(arrow_array::Float64Array::from(vec![
                1.0,
                f64::NAN,
                3.0,
                4.0,
                5.0,
            ])) as ArrayRef,
        )])
        .unwrap();
        let Err(Error::Runtime(m)) = split_batch(&b, &by_step(None)) else {
            panic!("expected Runtime error");
        };
        assert!(m.contains("non-finite"), "{m}");
    }

    #[test]
    fn preprocess_split_by_ties_emptying_a_partition_error() {
        let b = ts_batch(vec![Some(1); 10]);
        let Err(Error::Runtime(m)) = split_batch(&b, &by_step(None)) else {
            panic!("expected Runtime error");
        };
        assert!(m.contains("ties"), "{m}");
    }

    #[test]
    fn preprocess_split_by_rejects_null_and_string_columns() {
        let mut ts: Vec<Option<i64>> = (0..10).map(Some).collect();
        ts[3] = None;
        let Err(Error::Runtime(m)) = split_batch(&ts_batch(ts), &by_step(None)) else {
            panic!("expected Runtime error");
        };
        assert!(m.contains("nulls"), "{m}");

        let b = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(arrow_array::StringArray::from(vec!["a"; 10])) as ArrayRef,
        )])
        .unwrap();
        let Err(Error::Runtime(m)) = split_batch(&b, &by_step(None)) else {
            panic!("expected Runtime error");
        };
        assert!(m.contains("expected int64"), "{m}");
    }
}
