//! Output normalization shared by `std/ingest.csv` and `std/ingest.parquet`: strips source
//! metadata and relabels every timestamp as `Timestamp(ms, UTC)`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMillisecondType;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchReader};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef, TimeUnit};

use super::ColumnType;

/// Schema with field metadata dropped and every `Timestamp` column relabelled `Timestamp(ms, UTC)`.
pub(crate) fn normalize_schema(schema: &Schema) -> Schema {
    let ts = ColumnType::Timestamp.data_type();
    Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                let f = f.as_ref().clone().with_metadata(HashMap::new());
                if matches!(f.data_type(), DataType::Timestamp(..)) {
                    f.with_data_type(ts.clone())
                } else {
                    f
                }
            })
            .collect::<Vec<_>>(),
    )
}

/// Converts a `Timestamp` array of any unit and time zone to `Timestamp(ms, UTC)`; other arrays
/// pass through. Sub-millisecond precision is truncated toward zero. Timestamps are stored as
/// UTC instants, so the source time zone only affects the label, never the value.
///
/// Cast to `Timestamp(ms, None)` (a zone-free target never parses the source zone name) and
/// relabel as UTC; `safe: false` turns an overflow into an error instead of a silent null.
pub(crate) fn to_ms_utc(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    if !matches!(array.data_type(), DataType::Timestamp(..)) {
        return Ok(Arc::clone(array));
    }
    let opts = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let ms = cast_with_options(
        array,
        &DataType::Timestamp(TimeUnit::Millisecond, None),
        &opts,
    )?;
    Ok(Arc::new(
        ms.as_primitive::<TimestampMillisecondType>()
            .clone()
            .with_timezone("UTC"),
    ))
}

/// Per-batch hook turning source columns into their final arrays (see [`Normalize::with_pre`]).
type Pre = Box<dyn FnMut(&RecordBatch) -> Result<Vec<ArrayRef>, ArrowError>>;

/// Reader wrapper that drops source schema and field key-value metadata (e.g. `pandas`) so
/// identical data from different writers produces identical Parquet bytes, and normalizes every
/// `Timestamp` column to `Timestamp(ms, UTC)` ([`to_ms_utc`]).
pub(crate) struct Normalize<R> {
    inner: R,
    schema: SchemaRef,
    pre: Option<Pre>,
}

impl<R: RecordBatchReader> Normalize<R> {
    pub(crate) fn new(inner: R) -> Self {
        let schema = Arc::new(normalize_schema(&inner.schema()));
        Self {
            inner,
            schema,
            pre: None,
        }
    }

    /// Declares the columns at `indexes` as `Timestamp(ms, UTC)` in the output and lets `pre`
    /// produce every column of each batch (e.g. parsing `Utf8` timestamps) before normalization.
    #[cfg(feature = "ingest-csv")]
    pub(crate) fn with_pre(
        mut self,
        indexes: &[usize],
        pre: impl FnMut(&RecordBatch) -> Result<Vec<ArrayRef>, ArrowError> + 'static,
    ) -> Self {
        let ts = ColumnType::Timestamp.data_type();
        let fields = self.schema.fields().iter().enumerate().map(|(i, f)| {
            let f = f.as_ref().clone();
            if indexes.contains(&i) {
                f.with_data_type(ts.clone())
            } else {
                f
            }
        });
        self.schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        self.pre = Some(Box::new(pre));
        self
    }
}

impl<R: RecordBatchReader> Iterator for Normalize<R> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|res| {
            let batch = res?;
            let cols = match &mut self.pre {
                Some(pre) => pre(&batch)?,
                None => batch.columns().to_vec(),
            };
            let cols = cols.iter().map(to_ms_utc).collect::<Result<Vec<_>, _>>()?;
            RecordBatch::try_new(Arc::clone(&self.schema), cols)
        })
    }
}

impl<R: RecordBatchReader> RecordBatchReader for Normalize<R> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::TimestampSecondArray;

    use super::*;

    #[test]
    fn ingest_to_ms_utc_overflow_is_an_error_not_a_null() {
        let a: ArrayRef = Arc::new(TimestampSecondArray::from(vec![Some(1), None]));
        let ok = to_ms_utc(&a).unwrap();
        let ok = ok.as_primitive::<TimestampMillisecondType>();
        assert_eq!(ok.iter().collect::<Vec<_>>(), [Some(1000), None]);
        let big: ArrayRef = Arc::new(TimestampSecondArray::from(vec![i64::MAX]));
        assert!(to_ms_utc(&big).is_err());
    }
}
