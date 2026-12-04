//! Shared plumbing of the `std/ingest.*` blocks: expected schema, Parquet output, source hashing.
//!
//! Every ingest block emits one `dataset` output with `format: parquet` (ADR-0002): a single
//! uncompressed `data.parquet` file written into the block workdir, committed by the runtime.

#[cfg(feature = "ingest-csv")]
pub(crate) mod csv;
#[cfg(feature = "ingest-parquet")]
pub(crate) mod parquet;

use std::fs::File;
use std::path::{Path, PathBuf};
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
use std::sync::Arc;

use ::parquet::arrow::ArrowWriter;
#[cfg(feature = "_read_parquet")]
use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use ::parquet::basic::Compression;
use ::parquet::file::properties::WriterProperties;
#[cfg(all(
    feature = "_read_parquet",
    not(any(feature = "ingest-csv", feature = "ingest-parquet"))
))]
use arrow_array::RecordBatch;
use arrow_array::RecordBatchReader;
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
use arrow_array::cast::AsArray;
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
use arrow_array::types::{
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
use arrow_array::{ArrayRef, RecordBatch};
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
use arrow_schema::{ArrowError, Schema, SchemaRef};
use arrow_schema::{DataType, TimeUnit};
#[cfg(feature = "_read_parquet")]
use arrow_select::concat::concat_batches;
use mallops_core::{
    ArtifactKind, BlockOutcome, CachePolicy, CancelToken, Digest, DraftPayload, Error, Manifest,
    OutputDraft, OutputDrafts, Port,
};
use serde::{Deserialize, Serialize};

/// Name of the output port of every ingest block.
pub(crate) const OUTPUT: &str = "dataset";

/// File name of the Parquet payload inside the output artifact.
pub(crate) const DATA_FILE: &str = "data.parquet";

/// `created_by` string written into every Parquet footer so output bytes do not drift on
/// patch upgrades of the `parquet` crate.
pub(crate) const CREATED_BY: &str = "mallops-std";

/// Column type accepted in an expected `schema:` (v0.1 subset).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ColumnType {
    Bool,
    Int64,
    Float64,
    String,
    Date32,
    /// Arrow `Timestamp(Millisecond, Some("UTC"))`.
    Timestamp,
}

impl ColumnType {
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::String => DataType::Utf8,
            Self::Date32 => DataType::Date32,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        }
    }

    /// Inverse of [`Self::data_type`]; `None` for types outside the v0.1 subset.
    #[cfg(any(feature = "preprocess-tabular", feature = "train-smartcore"))]
    pub(crate) fn from_data_type(dt: &DataType) -> Option<Self> {
        Some(match dt {
            DataType::Boolean => Self::Bool,
            DataType::Int64 => Self::Int64,
            DataType::Float64 => Self::Float64,
            DataType::Utf8 => Self::String,
            DataType::Date32 => Self::Date32,
            DataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if &**tz == "UTC" => {
                Self::Timestamp
            }
            _ => return None,
        })
    }
}

/// One expected column: `{name: <column>, type: <ColumnType>}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Column {
    pub(crate) name: String,
    #[serde(rename = "type")]
    pub(crate) ty: ColumnType,
}

/// Schema with field metadata dropped and every `Timestamp` column relabelled `Timestamp(ms, UTC)`.
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
pub(crate) fn normalize_schema(schema: &Schema) -> Schema {
    let ts = ColumnType::Timestamp.data_type();
    Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                let f = f
                    .as_ref()
                    .clone()
                    .with_metadata(std::collections::HashMap::new());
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
/// Done by hand because arrow cannot parse the zone name `"UTC"` without `chrono-tz`.
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
pub(crate) fn to_ms_utc(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let overflow =
        |v: i64| ArrowError::ComputeError(format!("timestamp {v} overflows milliseconds"));
    let DataType::Timestamp(unit, _) = array.data_type() else {
        return Ok(Arc::clone(array));
    };
    let out = match unit {
        TimeUnit::Second => array
            .as_primitive::<TimestampSecondType>()
            .try_unary::<_, TimestampMillisecondType, _>(|v| {
                v.checked_mul(1000).ok_or_else(|| overflow(v))
            })?,
        TimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().clone(),
        TimeUnit::Microsecond => array
            .as_primitive::<TimestampMicrosecondType>()
            .unary::<_, TimestampMillisecondType>(|v| v / 1_000),
        TimeUnit::Nanosecond => array
            .as_primitive::<TimestampNanosecondType>()
            .unary::<_, TimestampMillisecondType>(|v| v / 1_000_000),
    };
    Ok(Arc::new(out.with_timezone("UTC")))
}

/// Reader wrapper that drops source schema and field key-value metadata (e.g. `pandas`) so
/// identical data from different writers produces identical Parquet bytes, and normalizes every
/// `Timestamp` column to `Timestamp(ms, UTC)` ([`to_ms_utc`]).
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
pub(crate) struct Normalize<R> {
    inner: R,
    schema: SchemaRef,
}

#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
impl<R: RecordBatchReader> Normalize<R> {
    pub(crate) fn new(inner: R) -> Self {
        let schema = Arc::new(normalize_schema(&inner.schema()));
        Self { inner, schema }
    }
}

#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
impl<R: RecordBatchReader> Iterator for Normalize<R> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|res| {
            let batch = res?;
            let cols = batch
                .columns()
                .iter()
                .map(to_ms_utc)
                .collect::<Result<Vec<_>, _>>()?;
            RecordBatch::try_new(Arc::clone(&self.schema), cols)
        })
    }
}

#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
impl<R: RecordBatchReader> RecordBatchReader for Normalize<R> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Parses an RFC 3339 / ISO-8601 timestamp to milliseconds since the Unix epoch (UTC). Offsets are
/// converted; a naive value is read as UTC; `YYYY-MM-DD` and a space separator are also accepted.
/// Sub-millisecond digits are truncated.
#[cfg(any(feature = "validate", feature = "preprocess-tabular"))]
pub(crate) fn parse_rfc3339_ms(s: &str) -> Option<i64> {
    let utc: arrow_array::timezone::Tz = "+00:00".parse().ok()?;
    Some(
        arrow_cast::parse::string_to_datetime(&utc, s)
            .ok()?
            .timestamp_millis(),
    )
}

/// Formats milliseconds since the Unix epoch as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
#[cfg(feature = "validate")]
#[allow(dead_code)] // first caller: std/validate.tabular timestamp bounds (#79)
pub(crate) fn ms_to_rfc3339(ms: i64) -> String {
    use arrow_array::temporal_conversions::as_datetime;
    match as_datetime::<arrow_array::types::TimestampMillisecondType>(ms) {
        Some(dt) => dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
        None => format!("{ms}ms"),
    }
}

/// Writes every batch of `reader` to an uncompressed Parquet file at `path`; returns the row count.
///
/// Reader errors are attributed to `source`; writer errors are attributed to `path`.
/// Checks `cancel` between batches and returns [`Error::Cancelled`] if signalled.
/// Output is deterministic for a given `mallops-std` version: the same batches always produce
/// the same bytes.
pub(crate) fn write_parquet(
    reader: impl RecordBatchReader,
    path: &Path,
    source: &Path,
    cancel: &CancelToken,
) -> Result<u64, Error> {
    let out_err = |e: &dyn std::fmt::Display| Error::Runtime(format!("{}: {e}", path.display()));
    let src_err = |e: &dyn std::fmt::Display| Error::Runtime(format!("{}: {e}", source.display()));
    let file = File::create(path).map_err(|e| out_err(&e))?;
    let props = WriterProperties::builder()
        .set_created_by(CREATED_BY.into())
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let mut writer =
        ArrowWriter::try_new(file, reader.schema(), Some(props)).map_err(|e| out_err(&e))?;
    let mut rows = 0;
    for batch in reader {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let batch = batch.map_err(|e| src_err(&e))?;
        rows += batch.num_rows() as u64;
        writer.write(&batch).map_err(|e| out_err(&e))?;
    }
    writer.close().map_err(|e| out_err(&e))?;
    Ok(rows)
}

/// Reads a Parquet file into a single concatenated [`RecordBatch`], checking `cancel` between
/// batches.
#[cfg(feature = "_read_parquet")]
pub(crate) fn read_parquet_batch(path: &Path, cancel: &CancelToken) -> Result<RecordBatch, Error> {
    let err = |e: &dyn std::fmt::Display| Error::Runtime(format!("{}: {e}", path.display()));
    let file = File::open(path)
        .map_err(|e| Error::Runtime(format!("cannot read {}: {e}", path.display())))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| err(&e))?;
    let schema = builder.schema().clone();
    let reader = builder.build().map_err(|e| err(&e))?;
    let mut batches = Vec::new();
    for batch in reader {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        batches.push(batch.map_err(|e| err(&e))?);
    }
    concat_batches(&schema, &batches).map_err(|e| err(&e))
}

/// BLAKE3 digest of the file content at `path`, read as a stream.
pub(crate) fn hash_file(path: &Path) -> Result<Digest, Error> {
    let mut hasher = blake3::Hasher::new();
    File::open(path)
        .and_then(|f| hasher.update_reader(f).map(|_| ()))
        .map_err(|e| Error::Runtime(format!("cannot read {}: {e}", path.display())))?;
    Ok(Digest::from_bytes(*hasher.finalize().as_bytes()))
}

/// Runs blocking `f` (file I/O, conversion, hashing) on the tokio blocking pool.
pub(crate) async fn blocking<T, F>(f: F) -> Result<T, Error>
where
    F: FnOnce() -> Result<T, Error> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Runtime(format!("blocking task failed: {e}")))?
}

/// Cache policy of a local-file source: deterministic, invalidated when the file content changes.
pub(crate) async fn source_policy(path: PathBuf) -> Result<CachePolicy, Error> {
    let digest = blocking(move || hash_file(&path)).await?;
    Ok(CachePolicy::Deterministic {
        extra_hash: Some(digest),
    })
}

/// Output port shared by the ingest blocks: `dataset` (`kind: dataset`, `format: parquet`).
pub(crate) fn dataset_port() -> Port {
    Port::new(OUTPUT, ArtifactKind::Dataset).with_format("parquet")
}

/// `Produced` outcome with the Parquet file at `file` as the `dataset` output.
pub(crate) fn dataset_outcome(file: PathBuf) -> BlockOutcome {
    let draft = OutputDraft::new(
        Manifest::new(ArtifactKind::Dataset, "parquet"),
        DraftPayload::File(file),
    );
    BlockOutcome::Produced(OutputDrafts::new().with(OUTPUT, draft))
}

/// Parses a block `with:` config into `T` (serde), mapping errors to [`Error::Config`].
pub(crate) fn parse_config<T: serde::de::DeserializeOwned>(
    config: &serde_json::Value,
) -> Result<T, Error> {
    T::deserialize(config).map_err(|e| Error::Config(e.to_string()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator, StringArray};
    use mallops_core::CancelSource;

    use super::*;

    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![1, 2])) as arrow_array::ArrayRef,
            ),
            ("name", Arc::new(StringArray::from(vec!["a", "b"])) as _),
        ])
        .unwrap()
    }

    #[test]
    fn ingest_column_deserializes_lowercase_types() {
        let c: Vec<Column> =
            parse_config(&serde_json::json!([{"name": "x", "type": "float64"}])).unwrap();
        assert_eq!(
            c,
            vec![Column {
                name: "x".to_owned(),
                ty: ColumnType::Float64,
            }]
        );
        let bad = parse_config::<Vec<Column>>(&serde_json::json!([{"name": "x", "type": "int"}]));
        assert!(matches!(bad, Err(Error::Config(_))));
    }

    #[test]
    fn ingest_write_parquet_is_deterministic_and_counts_rows() {
        let dir = tempfile::tempdir().unwrap();
        let cancel = CancelSource::new().token();
        let write = |name: &str| {
            let b = batch();
            let path = dir.path().join(name);
            let rows = write_parquet(
                RecordBatchIterator::new([Ok(b.clone())], b.schema()),
                &path,
                Path::new("input"),
                &cancel,
            )
            .unwrap();
            (rows, std::fs::read(path).unwrap())
        };
        let (rows, a) = write("a.parquet");
        let (_, b) = write("b.parquet");
        assert_eq!(rows, 2);
        assert_eq!(a, b);
    }

    #[cfg(any(feature = "validate", feature = "preprocess-tabular"))]
    #[test]
    fn ingest_parse_rfc3339_ms_accepts_offsets_naive_and_rejects_garbage() {
        let t = 1_704_067_200_000;
        assert_eq!(parse_rfc3339_ms("2024-01-01T00:00:00Z"), Some(t));
        assert_eq!(parse_rfc3339_ms("2024-01-01T02:00:00+02:00"), Some(t));
        assert_eq!(parse_rfc3339_ms("2024-01-01 00:00:00"), Some(t));
        assert_eq!(parse_rfc3339_ms("2024-01-01"), Some(t));
        assert_eq!(parse_rfc3339_ms("2024-01-01T00:00:00.1239Z"), Some(t + 123));
        assert_eq!(parse_rfc3339_ms("garbage"), None);
    }

    #[cfg(feature = "validate")]
    #[test]
    fn ingest_ms_to_rfc3339_round_trips() {
        let s = ms_to_rfc3339(1_704_067_200_123);
        assert_eq!(s, "2024-01-01T00:00:00.123Z");
        assert_eq!(parse_rfc3339_ms(&s), Some(1_704_067_200_123));
    }

    #[test]
    fn ingest_hash_file_tracks_content() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        std::fs::write(&p, "a").unwrap();
        let h1 = hash_file(&p).unwrap();
        assert_eq!(h1, hash_file(&p).unwrap());
        std::fs::write(&p, "b").unwrap();
        assert_ne!(h1, hash_file(&p).unwrap());
        assert!(hash_file(&dir.path().join("missing")).is_err());
    }

    #[test]
    fn ingest_dataset_outcome_has_dataset_kind_and_parquet_format() {
        let p = PathBuf::from("/tmp/data.parquet");
        let BlockOutcome::Produced(drafts) = dataset_outcome(p.clone()) else {
            panic!("expected Produced");
        };
        let draft = drafts.get(OUTPUT).expect("dataset draft");
        assert_eq!(draft.manifest.kind, ArtifactKind::Dataset);
        assert_eq!(draft.manifest.format, "parquet");
        assert!(dataset_port().accepts_manifest(&draft.manifest));
        assert_eq!(draft.payload, DraftPayload::File(p));
    }

    #[tokio::test]
    async fn ingest_source_policy_tracks_content_and_missing_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("src");
        std::fs::write(&p, "v1").unwrap();

        let p1 = source_policy(p.clone()).await.unwrap();
        assert_eq!(p1, source_policy(p.clone()).await.unwrap());
        let CachePolicy::Deterministic {
            extra_hash: Some(h1),
            ..
        } = p1
        else {
            panic!("expected Deterministic with extra_hash");
        };

        std::fs::write(&p, "v2").unwrap();
        let CachePolicy::Deterministic {
            extra_hash: Some(h2),
            ..
        } = source_policy(p).await.unwrap()
        else {
            panic!("expected Deterministic with extra_hash");
        };
        assert_ne!(h1, h2);

        let err = source_policy(dir.path().join("missing")).await.unwrap_err();
        assert!(matches!(err, Error::Runtime(_)));
    }
}
