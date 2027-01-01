//! Shared plumbing of the `std/ingest.*` blocks: expected schema, Parquet output, source hashing.
//!
//! Every ingest block emits one `dataset` output with `format: parquet` (ADR-0002): a single
//! uncompressed `data.parquet` file written into the block workdir, committed by the runtime.

#[cfg(feature = "ingest-csv")]
pub(crate) mod csv;
#[cfg(feature = "ingest-mqtt")]
pub(crate) mod mqtt;
#[cfg(any(feature = "ingest-csv", feature = "ingest-parquet"))]
pub(crate) mod normalize;
#[cfg(feature = "ingest-parquet")]
pub(crate) mod parquet;
#[cfg(feature = "ingest-remote")]
pub(crate) mod remote;

use std::fs::File;
use std::path::{Path, PathBuf};

// `_ingest` pulls arrow-cast; named here so `ingest-remote` alone (no block uses it) stays warning-free.
#[cfg(not(any(
    feature = "ingest-csv",
    feature = "ingest-parquet",
    feature = "ingest-mqtt"
)))]
use arrow_cast as _;

use ::parquet::arrow::ArrowWriter;
#[cfg(feature = "_read_parquet")]
use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use ::parquet::basic::Compression;
use ::parquet::file::properties::WriterProperties;
#[cfg(feature = "_read_parquet")]
use arrow_array::RecordBatch;
use arrow_array::RecordBatchReader;
use arrow_schema::{DataType, TimeUnit};
use mallops_core::{
    ArtifactKind, BlockOutcome, CachePolicy, CancelToken, Context, Digest, DraftPayload, Error,
    Manifest, OutputDraft, OutputDrafts, Port,
};
use serde::{Deserialize, Serialize};

/// Name of the output port of every ingest block.
pub(crate) const OUTPUT: &str = "dataset";

/// File name of the Parquet payload inside the output artifact.
pub(crate) const DATA_FILE: &str = "data.parquet";

/// `created_by` string written into every Parquet footer so output bytes do not drift on
/// patch upgrades of the `parquet` crate.
pub(crate) const CREATED_BY: &str = "mallops-std";

/// Column type: `bool`, `int64`, `float64`, `string`, `date32` or `timestamp` (UTC, milliseconds).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub(crate) enum ColumnType {
    Bool,
    Int64,
    Float64,
    String,
    Date32,
    // Arrow `Timestamp(Millisecond, Some("UTC"))`.
    Timestamp,
}

impl ColumnType {
    /// Canonical lowercase name as accepted in `with.schema` (`bool`, `int64`, ...).
    #[cfg(feature = "validate")]
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int64 => "int64",
            Self::Float64 => "float64",
            Self::String => "string",
            Self::Date32 => "date32",
            Self::Timestamp => "timestamp",
        }
    }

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

    /// Inverse of [`Self::data_type`]; `None` for types outside the supported subset.
    #[cfg(any(
        feature = "preprocess-tabular",
        feature = "train-smartcore",
        feature = "validate",
        feature = "external"
    ))]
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

/// One expected column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct Column {
    /// Column name.
    pub(crate) name: String,
    /// Column type.
    #[serde(rename = "type")]
    pub(crate) ty: ColumnType,
}

/// Parses an RFC 3339 / ISO-8601 timestamp to milliseconds since the Unix epoch (UTC). Offsets are
/// converted; a naive value is read as UTC; `YYYY-MM-DD` and a space separator are also accepted.
/// Sub-millisecond digits are truncated.
#[cfg(any(
    feature = "validate",
    feature = "preprocess-tabular",
    feature = "ingest-mqtt"
))]
pub(crate) fn parse_rfc3339_ms(s: &str) -> Option<i64> {
    let utc: arrow_array::timezone::Tz = "+00:00".parse().ok()?;
    Some(
        arrow_cast::parse::string_to_datetime(&utc, s)
            .ok()?
            .timestamp_millis(),
    )
}

/// Parses a strict `YYYY-MM-DD` date string into Arrow `Date32` days since the Unix epoch.
#[cfg(any(
    feature = "preprocess-tabular",
    feature = "ingest-mqtt",
    all(feature = "validate", any(test, feature = "package"))
))]
pub(crate) fn parse_iso_date32(s: &str) -> Option<i32> {
    use arrow_cast::parse::Parser;
    let bytes = s.as_bytes();
    if bytes.len() != 10
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    arrow_array::types::Date32Type::parse(s)
}

/// A row refused by [`build_column`].
#[cfg(any(
    feature = "preprocess-tabular",
    feature = "ingest-mqtt",
    all(feature = "validate", any(test, feature = "package"))
))]
#[derive(Debug)]
pub(crate) struct RowError {
    /// Index of the refused row.
    pub(crate) row: usize,
    /// What is wrong, without the label and row prefix (never echoes values).
    pub(crate) message: String,
    label: String,
    /// Separator after the row number in the full text: `:` or `,`.
    separator: char,
}

#[cfg(any(
    feature = "preprocess-tabular",
    feature = "ingest-mqtt",
    all(feature = "validate", any(test, feature = "package"))
))]
impl From<RowError> for Error {
    fn from(e: RowError) -> Self {
        Self::Runtime(format!(
            "{}: row {}{} {}",
            e.label, e.row, e.separator, e.message
        ))
    }
}

#[cfg(any(
    feature = "preprocess-tabular",
    feature = "ingest-mqtt",
    all(feature = "validate", any(test, feature = "package"))
))]
fn map_column<'a, T, F>(
    label: &str,
    name: &str,
    optional: bool,
    rows: &[&'a serde_json::Map<String, serde_json::Value>],
    expected: &str,
    mut parse: F,
) -> Result<Vec<Option<T>>, RowError>
where
    F: FnMut(&'a serde_json::Value) -> Option<T>,
{
    let refused = |row, separator, message| RowError {
        row,
        message,
        label: label.to_owned(),
        separator,
    };
    rows.iter()
        .enumerate()
        .map(|(i, obj)| match obj.get(name) {
            None if optional => Ok(None),
            None => Err(refused(i, ':', format!("missing column '{name}'"))),
            Some(serde_json::Value::Null) => Ok(None),
            Some(v) => parse(v)
                .map(Some)
                .ok_or_else(|| refused(i, ',', format!("column '{name}': expected {expected}"))),
        })
        .collect()
}

/// Builds one typed Arrow column from JSON row objects (`label` prefixes errors; never echoes values).
#[cfg(any(
    feature = "preprocess-tabular",
    feature = "ingest-mqtt",
    all(feature = "validate", any(test, feature = "package"))
))]
pub(crate) fn build_column(
    col: &Column,
    optional: bool,
    rows: &[&serde_json::Map<String, serde_json::Value>],
    int_parser: fn(&serde_json::Value) -> Option<i64>,
    label: &str,
) -> Result<arrow_array::ArrayRef, RowError> {
    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Date32Array, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
    };

    let n = &col.name;
    Ok(match col.ty {
        ColumnType::Bool => Arc::new(BooleanArray::from(map_column(
            label,
            n,
            optional,
            rows,
            "bool",
            serde_json::Value::as_bool,
        )?)),
        ColumnType::Int64 => Arc::new(Int64Array::from(map_column(
            label, n, optional, rows, "int64", int_parser,
        )?)),
        ColumnType::Float64 => Arc::new(Float64Array::from(map_column(
            label,
            n,
            optional,
            rows,
            "float64",
            |v| v.as_f64().filter(|f| f.is_finite()),
        )?)),
        ColumnType::String => Arc::new(StringArray::from(map_column(
            label,
            n,
            optional,
            rows,
            "string",
            serde_json::Value::as_str,
        )?)),
        ColumnType::Date32 => Arc::new(Date32Array::from(map_column(
            label,
            n,
            optional,
            rows,
            "date32 (YYYY-MM-DD)",
            |v| v.as_str().and_then(parse_iso_date32),
        )?)),
        ColumnType::Timestamp => Arc::new(
            TimestampMillisecondArray::from(map_column(
                label,
                n,
                optional,
                rows,
                "timestamp (RFC 3339 string)",
                |v| v.as_str().and_then(parse_rfc3339_ms),
            )?)
            .with_timezone("UTC"),
        ),
    })
}

/// Extracts an exact `i64` from a JSON number, accepting whole-number floats in `i64` range.
#[cfg(any(
    feature = "preprocess-tabular",
    all(feature = "validate", any(test, feature = "package"))
))]
pub(crate) fn json_as_exact_i64(v: &serde_json::Value) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        return Some(i);
    }
    let f = v.as_f64()?;
    // The range check makes the cast exact for a whole-number f64.
    (f.fract() == 0.0 && f >= (i64::MIN as f64) && f < -(i64::MIN as f64)).then_some(f as i64)
}

/// Why live rows were refused (by a fitted transform or by the validation rules).
#[cfg(all(
    any(test, feature = "package"),
    any(feature = "preprocess-tabular", feature = "validate")
))]
#[derive(Debug)]
pub(crate) struct Refusal {
    /// The refused row; `None` when the rows were refused as a whole.
    pub(crate) index: Option<usize>,
    /// What is wrong, without a row prefix (never echoes values).
    pub(crate) message: String,
}

/// Formats milliseconds since the Unix epoch as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
#[cfg(feature = "validate")]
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

/// Reads a Parquet file into a single [`RecordBatch`] (an empty one with the file schema if it has
/// no rows), checking `cancel` before decoding.
///
/// The batch size is the file's row count, so the reader decodes every row group into one batch:
/// the peak is 1x the data, with no per-batch copies to concatenate.
// ponytail: a corrupt footer declaring a huge `num_rows` makes the reader reserve that capacity in
// one go (before, batches of at most 1024 rows capped it); cap or fall back to batches if
// untrusted Parquet must be read here.
#[cfg(feature = "_read_parquet")]
pub(crate) fn read_parquet_batch(path: &Path, cancel: &CancelToken) -> Result<RecordBatch, Error> {
    let err = |e: &dyn std::fmt::Display| Error::Runtime(format!("{}: {e}", path.display()));
    let file = File::open(path)
        .map_err(|e| Error::Runtime(format!("cannot read {}: {e}", path.display())))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| err(&e))?;
    let schema = builder.schema().clone();
    let rows = usize::try_from(builder.metadata().file_metadata().num_rows()).unwrap_or(0);
    let mut reader = builder
        .with_batch_size(rows.max(1))
        .build()
        .map_err(|e| err(&e))?;
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(reader
        .next()
        .transpose()
        .map_err(|e| err(&e))?
        .unwrap_or_else(|| RecordBatch::new_empty(schema)))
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

/// Where an ingest block reads from: a local file or (feature `ingest-remote`) a URL.
pub(crate) enum Source {
    Local(PathBuf),
    #[cfg(feature = "ingest-remote")]
    Remote(remote::Remote),
}

/// What invalidates the cache of a remote source (`with.cache_by`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub(crate) enum CacheBy {
    /// The BLAKE3 of the downloaded content (default): every check downloads the object.
    #[default]
    Content,
    /// The strong `ETag` (or version) of a HEAD request: no download when it is unchanged.
    Etag,
}

/// Classifies `path`: a `scheme://` string is a URL, anything else a local path.
///
/// `auth_secret`, `max_bytes`, `timeout_secs` and `cache_by` only apply to a URL.
///
/// # Errors
///
/// [`Error::Config`] for remote-only options with a local path, or an invalid / unsupported URL.
pub(crate) fn source(
    path: &Path,
    auth_secret: Option<&str>,
    max_bytes: Option<u64>,
    timeout_secs: Option<u64>,
    cache_by: Option<CacheBy>,
) -> Result<Source, Error> {
    // Unknown schemes are rejected by the URL check, not mistaken for a local path.
    let Some(url) = path.to_str().filter(|s| s.contains("://")) else {
        if auth_secret.is_some()
            || max_bytes.is_some()
            || timeout_secs.is_some()
            || cache_by.is_some()
        {
            return Err(Error::Config(
                "auth_secret, max_bytes, timeout_secs and cache_by only apply when `path` is a URL"
                    .to_owned(),
            ));
        }
        return Ok(Source::Local(path.to_path_buf()));
    };
    #[cfg(feature = "ingest-remote")]
    return remote::parse(
        url,
        auth_secret,
        max_bytes,
        timeout_secs,
        cache_by.unwrap_or_default(),
    )
    .map(Source::Remote);
    #[cfg(not(feature = "ingest-remote"))]
    {
        let _ = (url, auth_secret, max_bytes, timeout_secs, cache_by);
        Err(Error::Config(
            "a URL `path` requires feature ingest-remote (and store-s3 / store-gcs / store-azure for cloud URLs)"
                .to_owned(),
        ))
    }
}

/// Cache policy of `src`; a remote source is downloaded into the workdir here.
#[cfg_attr(not(feature = "ingest-remote"), allow(unused_variables))]
pub(crate) async fn cache_policy(ctx: &Context, src: Source) -> Result<CachePolicy, Error> {
    match src {
        Source::Local(path) => source_policy(path).await,
        #[cfg(feature = "ingest-remote")]
        Source::Remote(r) => remote::policy(ctx, &r).await,
    }
}

/// Local file to read for `src` (the downloaded copy for a remote source).
#[cfg_attr(not(feature = "ingest-remote"), allow(unused_variables))]
pub(crate) async fn local_file(ctx: &Context, src: Source) -> Result<PathBuf, Error> {
    match src {
        Source::Local(path) => Ok(path),
        #[cfg(feature = "ingest-remote")]
        Source::Remote(r) => remote::local(ctx, &r).await,
    }
}

/// Output port shared by the ingest blocks: `dataset` (`kind: dataset`, `format: parquet`).
pub(crate) fn dataset_port() -> Port {
    Port::new(OUTPUT, ArtifactKind::Dataset).with_format("parquet")
}

/// `Produced` outcome with the Parquet file at `file` as the dataset output on `port`.
pub(crate) fn dataset_outcome(file: PathBuf, port: &str) -> BlockOutcome {
    let draft = OutputDraft::new(
        Manifest::new(ArtifactKind::Dataset, "parquet"),
        DraftPayload::File(file),
    );
    BlockOutcome::Produced(OutputDrafts::new().with(port, draft))
}

/// Parses a block `with:` config into `T` (serde), mapping errors to [`Error::Config`].
///
/// Rejects `${secret:...}`: secrets come only from `ctx.secret()`.
pub(crate) fn parse_config<T: serde::de::DeserializeOwned>(
    config: &serde_json::Value,
) -> Result<T, Error> {
    if crate::has_secret_ref(config) {
        return Err(Error::Config(
            "`${secret:...}` is not supported in block config".into(),
        ));
    }
    T::deserialize(config).map_err(|e| Error::Config(e.to_string()))
}

/// "schema mismatch" error for an expected/found column list.
pub(crate) fn schema_mismatch<S: AsRef<str>>(want: &[S], found: &[S]) -> Error {
    let join = |v: &[S]| v.iter().map(AsRef::as_ref).collect::<Vec<_>>().join(", ");
    Error::Runtime(format!(
        "schema mismatch: expected [{}], found [{}]",
        join(want),
        join(found),
    ))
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

    #[cfg(any(
        feature = "preprocess-tabular",
        feature = "ingest-mqtt",
        all(feature = "validate", any(test, feature = "package"))
    ))]
    #[test]
    fn ingest_build_column_reports_the_refused_row() {
        let col = Column {
            name: "x".to_owned(),
            ty: ColumnType::Int64,
        };
        let row = |v: serde_json::Value| v.as_object().unwrap().clone();
        let ok = row(serde_json::json!({"x": 1}));
        for (bad, message, text) in [
            (
                serde_json::json!({}),
                "missing column 'x'",
                "l: row 1: missing column 'x'",
            ),
            (
                serde_json::json!({"x": "a"}),
                "column 'x': expected int64",
                "l: row 1, column 'x': expected int64",
            ),
        ] {
            let bad = row(bad);
            let e = build_column(&col, false, &[&ok, &bad], serde_json::Value::as_i64, "l")
                .unwrap_err();
            assert_eq!((e.row, e.message.as_str()), (1, message));
            assert!(matches!(Error::from(e), Error::Runtime(m) if m == text));
        }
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

    #[cfg(feature = "validate")]
    #[test]
    fn ingest_column_type_name_matches_serde_and_round_trips() {
        for ty in [
            ColumnType::Bool,
            ColumnType::Int64,
            ColumnType::Float64,
            ColumnType::String,
            ColumnType::Date32,
            ColumnType::Timestamp,
        ] {
            assert_eq!(
                serde_json::to_value(ty).unwrap(),
                serde_json::json!(ty.name())
            );
            assert_eq!(ColumnType::from_data_type(&ty.data_type()), Some(ty));
        }
    }

    #[cfg(feature = "_read_parquet")]
    #[test]
    fn ingest_read_parquet_batch_multi_row_group_is_one_batch_with_all_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.parquet");
        let ids: Vec<i64> = (0..7).collect();
        let b = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut w =
            ArrowWriter::try_new(File::create(&path).unwrap(), b.schema(), Some(props)).unwrap();
        w.write(&b).unwrap();
        w.close().unwrap();
        let meta = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
        assert_eq!(meta.metadata().num_row_groups(), 4);
        let cancel = CancelSource::new().token();
        assert_eq!(read_parquet_batch(&path, &cancel).unwrap(), b);
    }

    #[cfg(feature = "_read_parquet")]
    #[test]
    fn ingest_read_parquet_batch_without_rows_is_empty_with_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("e.parquet");
        let empty = RecordBatch::new_empty(batch().schema());
        let mut w =
            ArrowWriter::try_new(File::create(&path).unwrap(), empty.schema(), None).unwrap();
        w.write(&empty).unwrap();
        w.close().unwrap();
        let cancel = CancelSource::new().token();
        assert_eq!(read_parquet_batch(&path, &cancel).unwrap(), empty);
    }

    #[test]
    fn ingest_parse_config_rejects_secret_refs() {
        let err = parse_config::<serde_json::Value>(&serde_json::json!({"path": "${secret:x}"}))
            .unwrap_err();
        assert!(err.to_string().contains("${secret:"), "{err}");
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
        let BlockOutcome::Produced(drafts) = dataset_outcome(p.clone(), OUTPUT) else {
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
