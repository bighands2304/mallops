//! `std/ingest.csv`: reads a local CSV file or a remote URL (feature `ingest-remote`) into a Parquet `dataset`.

use std::fs::File;
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, TimestampMillisecondArray};
use arrow_csv::ReaderBuilder;
use arrow_csv::reader::Format;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use mallops_core::{
    Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, CancelToken, Context, Error, Inputs,
    Stage,
};
use serde::Deserialize;

use super::normalize::Normalize;
use super::{
    CacheBy, Column, ColumnType, DATA_FILE, OUTPUT, Source, blocking, cache_policy,
    dataset_outcome, dataset_port, local_file, parse_config, schema_mismatch, source,
    write_parquet,
};

fn default_delimiter() -> char {
    ','
}

fn default_has_header() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct CsvConfig {
    /// Local file path or URL to read.
    path: PathBuf,
    /// Field separator: one ASCII character.
    #[serde(default = "default_delimiter")]
    delimiter: char,
    /// Whether the first row holds the column names.
    #[serde(default = "default_has_header")]
    has_header: bool,
    /// Expected columns, in order; inferred from the file when omitted.
    schema: Option<Vec<Column>>,
    /// strftime pattern shared by every `timestamp` column of `schema`.
    timestamp_format: Option<String>,
    /// Name of the secret holding the full `Authorization` header value (`https://` path only).
    auth_secret: Option<String>,
    /// Size cap of a URL source in bytes (default 1 GiB).
    max_bytes: Option<u64>,
    /// Total download timeout of a URL source in seconds (default 300).
    timeout_secs: Option<u64>,
    /// What invalidates the cache of a URL source: `content` (default) or `etag`.
    cache_by: Option<CacheBy>,
}

impl CsvConfig {
    fn source(&self) -> Result<Source, Error> {
        source(
            &self.path,
            self.auth_secret.as_deref(),
            self.max_bytes,
            self.timeout_secs,
            self.cache_by,
        )
    }

    fn check(self) -> Result<(Self, Source), Error> {
        let source = self.source()?;
        if self.timestamp_format.is_some()
            && !self
                .schema
                .iter()
                .flatten()
                .any(|c| c.ty == ColumnType::Timestamp)
        {
            return Err(Error::Config(
                "timestamp_format requires at least one `type: timestamp` column in schema".into(),
            ));
        }
        // Formatting a fixed instant rejects unknown or dangling directives.
        if let Some(fmt) = &self.timestamp_format
            && (fmt.is_empty()
                || jiff::fmt::strtime::format(
                    fmt.as_bytes(),
                    &jiff::Timestamp::UNIX_EPOCH.to_zoned_datetime(jiff::tz::TimeZone::UTC),
                )
                .is_err())
        {
            return Err(Error::Config(format!(
                "timestamp_format {fmt:?} is not a valid strftime pattern"
            )));
        }
        if !self.delimiter.is_ascii() || matches!(self.delimiter, '\n' | '\r' | '"') {
            return Err(Error::Config(format!(
                "delimiter {:?} must be an ASCII character other than '\\n', '\\r', or '\"'",
                self.delimiter
            )));
        }
        Ok((self, source))
    }
}

/// Arrow schema (all columns nullable) used to read the expected column list.
///
/// `timestamp` columns are read as naive `Timestamp(ms)` (offsets converted, naive = UTC; arrow
/// cannot parse the zone name "UTC" without `chrono-tz`) and relabelled UTC afterwards, or as
/// `Utf8` when `timestamp_format` converts them row by row.
fn arrow_schema(columns: &[Column], custom_format: bool) -> Schema {
    Schema::new(
        columns
            .iter()
            .map(|c| {
                let ty = match (c.ty, custom_format) {
                    (ColumnType::Timestamp, true) => DataType::Utf8,
                    (ColumnType::Timestamp, false) => {
                        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None)
                    }
                    _ => c.ty.data_type(),
                };
                Field::new(&c.name, ty, true)
            })
            .collect::<Vec<_>>(),
    )
}

/// Parses `s` with a strftime `format` (jiff `strtime`) to ms since the epoch: when the format
/// yields an offset (`%z`, `%:z`, ...) it is honoured, otherwise the value is naive UTC
/// (date-only formats mean midnight).
fn parse_with_format(s: &str, format: &str) -> Option<i64> {
    let tm = jiff::fmt::strtime::parse(format, s).ok()?;
    let ts = if tm.offset().is_some() || tm.timestamp().is_some() {
        tm.to_timestamp().ok()?
    } else {
        let dt = tm
            .to_datetime()
            .or_else(|_| {
                tm.to_date()
                    .map(|d| d.to_datetime(jiff::civil::Time::midnight()))
            })
            .ok()?;
        jiff::tz::TimeZone::UTC.to_timestamp(dt).ok()?
    };
    Some(ts.as_millisecond())
}

/// Converts the `Utf8` columns at `indexes` of `batch` to `Timestamp(ms, UTC)` with a custom
/// strftime `format` (`null` stays `null`) and returns every column; `row` is the number of rows
/// already read, for error messages.
fn parse_columns(
    batch: &RecordBatch,
    indexes: &[usize],
    format: &str,
    row: usize,
) -> Result<Vec<ArrayRef>, ArrowError> {
    let mut cols = batch.columns().to_vec();
    for &i in indexes {
        let values = batch
            .column(i)
            .as_string::<i32>()
            .iter()
            .enumerate()
            .map(|(r, v)| {
                v.map(|v| {
                    parse_with_format(v, format).ok_or_else(|| {
                        ArrowError::ParseError(format!(
                            "column '{}', row {}: cannot parse {v:?} with timestamp_format {format:?}",
                            batch.schema().field(i).name(),
                            row + r + 1,
                        ))
                    })
                })
                .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        cols[i] = Arc::new(TimestampMillisecondArray::from(values).with_timezone("UTC"));
    }
    Ok(cols)
}

fn check_header_names(expected: &[Column], header: &Schema) -> Result<(), Error> {
    let found: Vec<&str> = header.fields().iter().map(|f| f.name().as_str()).collect();
    let want: Vec<&str> = expected.iter().map(|c| c.name.as_str()).collect();
    if found == want {
        return Ok(());
    }
    Err(schema_mismatch(&want, &found))
}

fn read_and_write_csv(
    cfg: &CsvConfig,
    path: &Path,
    out: &Path,
    cancel: &CancelToken,
) -> Result<(), Error> {
    let read_err =
        |e: &dyn std::fmt::Display| Error::Runtime(format!("cannot read {}: {e}", path.display()));
    let mut file = File::open(path).map_err(|e| read_err(&e))?;
    let format = Format::default()
        .with_header(cfg.has_header)
        .with_delimiter(cfg.delimiter as u8);

    let schema = match &cfg.schema {
        Some(expected) => {
            let (probe, _) = format
                .infer_schema(&mut file, Some(0))
                .map_err(|e| read_err(&e))?;
            if probe.fields().is_empty() {
                return Err(Error::Runtime(format!(
                    "{}: empty CSV: no columns",
                    path.display()
                )));
            }
            if cfg.has_header {
                check_header_names(expected, &probe)?;
            } else if probe.fields().len() != expected.len() {
                return Err(Error::Runtime(format!(
                    "schema mismatch: expected {} columns, found {}",
                    expected.len(),
                    probe.fields().len()
                )));
            }
            file.rewind().map_err(|e| read_err(&e))?;
            arrow_schema(expected, cfg.timestamp_format.is_some())
        }
        None => {
            let (inferred, _) = format
                .infer_schema(&mut file, None)
                .map_err(|e| read_err(&e))?;
            if inferred.fields().is_empty() {
                return Err(Error::Runtime(format!(
                    "{}: empty CSV: no columns",
                    path.display()
                )));
            }
            file.rewind().map_err(|e| read_err(&e))?;
            inferred
        }
    };

    let reader = ReaderBuilder::new(Arc::new(schema))
        .with_format(format)
        .build(file)
        .map_err(|e| read_err(&e))?;
    // Timestamps (inferred, declared, or parsed with `timestamp_format`) all end up as ms UTC.
    let mut normalize = Normalize::new(reader);
    if let (Some(format), Some(expected)) = (&cfg.timestamp_format, &cfg.schema) {
        let indexes: Vec<usize> = expected
            .iter()
            .enumerate()
            .filter(|(_, c)| c.ty == ColumnType::Timestamp)
            .map(|(i, _)| i)
            .collect();
        let (format, mut row) = (format.clone(), 0);
        normalize = normalize.with_pre(&indexes.clone(), move |b| {
            let cols = parse_columns(b, &indexes, &format, row);
            row += b.num_rows();
            cols
        });
    }
    write_parquet(normalize, out, path, cancel)?;
    Ok(())
}

/// `std/ingest.csv` block.
pub(crate) struct IngestCsv(BlockSpec);

impl IngestCsv {
    pub(crate) fn new() -> Self {
        let spec =
            BlockSpec::new("std/ingest.csv", "0.2.0", Stage::Ingest).with_output(dataset_port());
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<CsvConfig>());
        Self(spec)
    }
}

impl Block for IngestCsv {
    fn spec(&self) -> &BlockSpec {
        &self.0
    }

    fn validate_config(&self, config: &serde_json::Value) -> Result<(), Error> {
        parse_config::<CsvConfig>(config)?.check().map(|_| ())
    }

    fn cache_policy<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async move {
            let (_, source) = parse_config::<CsvConfig>(ctx.config())?.check()?;
            cache_policy(ctx, source).await
        })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        _inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (cfg, source) = parse_config::<CsvConfig>(ctx.config())?.check()?;
            let file = local_file(ctx, source).await?;
            let out = ctx.workdir().join(DATA_FILE);
            let cancel = ctx.cancel().clone();
            blocking(move || read_and_write_csv(&cfg, &file, &out, &cancel)).await?;
            Ok(dataset_outcome(ctx.workdir().join(DATA_FILE), OUTPUT))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use arrow_array::{
        Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
        RecordBatchReader, StringArray,
    };
    use arrow_schema::{DataType, TimeUnit};
    use mallops_core::{CancelSource, DraftPayload, MemorySecretProvider, MemoryStore, RunId};
    use serde_json::json;

    use super::*;
    use crate::ingest::{ColumnType, OUTPUT};

    fn make_ctx(workdir: &Path, config: serde_json::Value) -> (Context, CancelSource) {
        let cancel = CancelSource::new();
        let ctx = Context::new(
            RunId::new(),
            workdir.to_path_buf(),
            Arc::new(MemoryStore::new()),
            config,
            cancel.token(),
            Arc::new(MemorySecretProvider::default()),
        );
        (ctx, cancel)
    }

    fn nullable_batch(cols: &[(&str, ArrayRef)]) -> RecordBatch {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(name, arr)| Field::new(*name, arr.data_type().clone(), true))
            .collect();
        let arrays: Vec<ArrayRef> = cols.iter().map(|(_, arr)| Arc::clone(arr)).collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn read_parquet_batches(path: &Path) -> (Arc<Schema>, Vec<RecordBatch>) {
        let file = File::open(path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let schema = reader.schema();
        let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
        (schema, batches)
    }

    fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    #[test]
    fn ingest_csv_arrow_schema_builds_nullable_fields() {
        let cols = [
            Column {
                name: "id".to_owned(),
                ty: ColumnType::Int64,
            },
            Column {
                name: "name".to_owned(),
                ty: ColumnType::String,
            },
        ];
        let s = arrow_schema(&cols, false);
        assert_eq!(s.fields().len(), 2);
        assert_eq!(s.field(0).name(), "id");
        assert_eq!(s.field(0).data_type(), &DataType::Int64);
        assert!(s.field(0).is_nullable());
        assert_eq!(s.field(1).data_type(), &DataType::Utf8);
    }

    #[test]
    fn ingest_csv_rejects_unknown_config_and_invalid_delimiter() {
        let block = IngestCsv::new();
        assert!(block.validate_config(&json!({ "path": "a.csv" })).is_ok());
        assert!(
            block
                .validate_config(&json!({
                    "path": "a.csv",
                    "delimiter": ";",
                    "has_header": false,
                    "schema": [{ "name": "x", "type": "int64" }]
                }))
                .is_ok()
        );

        for bad in [
            json!({ "path": "a.csv", "unknown_field": true }),
            json!({}),
            json!({ "path": "a.csv", "delimiter": "€" }),
            json!({ "path": "a.csv", "delimiter": "é" }),
            json!({ "path": "a.csv", "delimiter": "\n" }),
            json!({ "path": "a.csv", "delimiter": "\r" }),
            json!({ "path": "a.csv", "delimiter": "\"" }),
            json!({ "path": "a.csv", "delimiter": ";;" }),
            json!({ "path": "a.csv", "schema": [{ "name": "x", "type": "int64", "extra": 1 }] }),
        ] {
            let err = block.validate_config(&bad).unwrap_err();
            assert!(
                matches!(err, Error::Config(_)),
                "expected Config for {bad}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn ingest_csv_custom_semicolon_delimiter() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(
            dir.path(),
            "semi.csv",
            "id;name;score\n1;alice;9.5\n2;bob;8.0\n",
        );
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(workdir.path(), json!({ "path": csv, "delimiter": ";" }));

        let outcome = IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap();
        let BlockOutcome::Produced(drafts) = outcome else {
            panic!("expected Produced");
        };
        let DraftPayload::File(out_path) = &drafts.get(OUTPUT).unwrap().payload else {
            panic!("expected File payload");
        };

        let (_, batches) = read_parquet_batches(out_path);
        let expected = nullable_batch(&[
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("name", Arc::new(StringArray::from(vec!["alice", "bob"]))),
            ("score", Arc::new(Float64Array::from(vec![9.5, 8.0]))),
        ]);
        assert_eq!(batches, vec![expected]);
    }

    #[tokio::test]
    async fn ingest_csv_without_header() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "nohdr.csv", "1,alice,2.5\n2,bob,3.5\n");

        // Inferred schema without header.
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(workdir.path(), json!({ "path": csv, "has_header": false }));
        IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap();
        let (_, batches) = read_parquet_batches(&workdir.path().join(DATA_FILE));
        let expected = nullable_batch(&[
            ("column_1", Arc::new(Int64Array::from(vec![1, 2]))),
            (
                "column_2",
                Arc::new(StringArray::from(vec!["alice", "bob"])),
            ),
            ("column_3", Arc::new(Float64Array::from(vec![2.5, 3.5]))),
        ]);
        assert_eq!(batches, vec![expected]);

        // Explicit schema without header assigns column names and keeps row 1 as data.
        let workdir2 = tempfile::tempdir().unwrap();
        let (ctx2, _cancel2) = make_ctx(
            workdir2.path(),
            json!({
                "path": csv,
                "has_header": false,
                "schema": [
                    { "name": "id", "type": "int64" },
                    { "name": "name", "type": "string" },
                    { "name": "val", "type": "float64" }
                ]
            }),
        );
        IngestCsv::new().run(&ctx2, Inputs::new()).await.unwrap();
        let (_, batches2) = read_parquet_batches(&workdir2.path().join(DATA_FILE));
        let expected2 = nullable_batch(&[
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("name", Arc::new(StringArray::from(vec!["alice", "bob"]))),
            ("val", Arc::new(Float64Array::from(vec![2.5, 3.5]))),
        ]);
        assert_eq!(batches2, vec![expected2]);

        // Explicit schema with wrong column count -> schema mismatch.
        let workdir3 = tempfile::tempdir().unwrap();
        let (ctx3, _cancel3) = make_ctx(
            workdir3.path(),
            json!({
                "path": csv,
                "has_header": false,
                "schema": [{ "name": "id", "type": "int64" }]
            }),
        );
        let err = IngestCsv::new()
            .run(&ctx3, Inputs::new())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("schema mismatch: expected 1 columns, found 3"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn ingest_csv_infers_types_across_entire_file() {
        let dir = tempfile::tempdir().unwrap();
        // >100 rows so inference cannot rely on a small default prefix sample.
        let mut body = String::from("id,metric,label\n");
        for i in 1..=150 {
            let _ = writeln!(body, "{i},{i},{i}");
        }
        // Row 151 widens `metric` to Float64 and `label` to Utf8.
        body.push_str("151,151.5,tail\n");
        let csv = write_csv(dir.path(), "infer.csv", &body);

        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(workdir.path(), json!({ "path": csv }));
        IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap();

        let (schema, batches) = read_parquet_batches(&workdir.path().join(DATA_FILE));
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(schema.field(2).data_type(), &DataType::Utf8);

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 151);
    }

    #[tokio::test]
    async fn ingest_csv_inferred_seconds_timestamps_are_parquet_native() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "ts.csv", "ts\n2016-01-01 00:00:00\n");
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(workdir.path(), json!({ "path": csv }));
        IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap();

        // Read like a non-Arrow reader (pandas/pyarrow): Parquet types only, no `ARROW:schema` hint.
        let file = File::open(workdir.path().join(DATA_FILE)).unwrap();
        let opts = ::parquet::arrow::arrow_reader::ArrowReaderOptions::new()
            .with_skip_arrow_metadata(true);
        let builder =
            ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new_with_options(
                file, opts,
            )
            .unwrap();
        assert_eq!(
            builder.schema().field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
        );
    }

    /// Runs the block on `csv` with `extra` merged into the config; returns the output column 0
    /// of the Parquet file (read back with the Arrow schema hint) or the run error.
    async fn ingest_ts(csv: &str, extra: serde_json::Value) -> Result<RecordBatch, Error> {
        let dir = tempfile::tempdir().unwrap();
        let path = write_csv(dir.path(), "in.csv", csv);
        let workdir = tempfile::tempdir().unwrap();
        let mut config = json!({ "path": path });
        config
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (ctx, _cancel) = make_ctx(workdir.path(), config);
        IngestCsv::new().run(&ctx, Inputs::new()).await?;
        let (_, mut batches) = read_parquet_batches(&workdir.path().join(DATA_FILE));
        Ok(batches.remove(0))
    }

    fn ts_values(batch: &RecordBatch, col: usize) -> Vec<Option<i64>> {
        let a = batch
            .column(col)
            .as_primitive::<arrow_array::types::TimestampMillisecondType>();
        assert_eq!(
            a.data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
        );
        a.iter().collect()
    }

    fn ts_schema() -> serde_json::Value {
        json!({ "schema": [{ "name": "id", "type": "int64" }, { "name": "ts", "type": "timestamp" }] })
    }

    #[tokio::test]
    async fn ingest_csv_schema_timestamp_offsets_and_naive_are_utc() {
        // 2024-01-01T00:00:00Z = 1704067200000
        let csv = "id,ts\n1,2024-01-01T00:00:00Z\n2,2024-01-01T02:00:00+02:00\n3,2024-01-01T00:00:00\n4,2024-01-01 00:00:00.123456\n5,\n6,2024-01-01\n";
        let b = ingest_ts(csv, ts_schema()).await.unwrap();
        assert_eq!(
            ts_values(&b, 1),
            vec![
                Some(1_704_067_200_000),
                Some(1_704_067_200_000),
                Some(1_704_067_200_000),
                Some(1_704_067_200_123),
                None,
                Some(1_704_067_200_000),
            ]
        );
    }

    #[tokio::test]
    async fn ingest_csv_schema_timestamp_rejects_garbage() {
        let err = ingest_ts("id,ts\n1,nope\n", ts_schema()).await.unwrap_err();
        assert!(matches!(err, Error::Runtime(_)), "{err}");
    }

    #[tokio::test]
    async fn ingest_csv_inferred_timestamps_are_ms_utc() {
        let csv = "ts\n2024-01-01T00:00:00.123456789Z\n2024-01-01T00:00:01Z\n";
        let b = ingest_ts(csv, json!({})).await.unwrap();
        assert_eq!(
            ts_values(&b, 0),
            vec![Some(1_704_067_200_123), Some(1_704_067_201_000)]
        );
    }

    #[tokio::test]
    async fn ingest_csv_timestamp_format_parses_custom_layouts() {
        // (rows, format, expected). Date-only means midnight UTC; `%s` is epoch seconds; every
        // offset specifier is honoured (`%z`, `%:z`); `%%z` is a literal, so the value is naive.
        let cases = [
            (
                "1,01/02/2024 13:30\n2,\n",
                "%d/%m/%Y %H:%M",
                vec![Some(1_706_794_200_000), None],
            ),
            (
                "1,2024-01-01 02:00:00 +0200",
                "%Y-%m-%d %H:%M:%S %z",
                vec![Some(1_704_067_200_000)],
            ),
            (
                "1,2024-01-01 02:00:00 +02:00",
                "%Y-%m-%d %H:%M:%S %:z",
                vec![Some(1_704_067_200_000)],
            ),
            (
                "1,2024-01-01 00:00:00 %z",
                "%Y-%m-%d %H:%M:%S %%z",
                vec![Some(1_704_067_200_000)],
            ),
            ("1,31.12.2023", "%d.%m.%Y", vec![Some(1_703_980_800_000)]),
            ("1,1704067200", "%s", vec![Some(1_704_067_200_000)]),
        ];
        for (rows, format, expected) in cases {
            let csv = format!("id,ts\n{rows}\n");
            let cfg = json!({ "timestamp_format": format, "schema": ts_schema()["schema"] });
            let b = ingest_ts(&csv, cfg).await.unwrap();
            assert_eq!(ts_values(&b, 1), expected, "{format}");
        }
    }

    #[tokio::test]
    async fn ingest_csv_timestamp_format_error_names_column_row_and_value() {
        let err = ingest_ts(
            "id,ts\n1,01/02/2024\n2,bad\n",
            json!({ "timestamp_format": "%d/%m/%Y", "schema": ts_schema()["schema"] }),
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, Error::Runtime(_)));
        assert!(
            msg.contains("'ts'") && msg.contains("row 2") && msg.contains("bad"),
            "{msg}"
        );
    }

    #[test]
    fn ingest_csv_timestamp_format_requires_a_timestamp_column() {
        let block = IngestCsv::new();
        for cfg in [
            json!({ "path": "a.csv", "timestamp_format": "%s" }),
            json!({ "path": "a.csv", "timestamp_format": "%s", "schema": [{ "name": "x", "type": "int64" }] }),
        ] {
            let err = block.validate_config(&cfg).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{err}");
        }
        assert!(
            block
                .validate_config(&json!({ "path": "a.csv", "timestamp_format": "%s", "schema": [{ "name": "x", "type": "timestamp" }] }))
                .is_ok()
        );
    }

    #[test]
    fn ingest_csv_timestamp_format_rejects_invalid_patterns() {
        for fmt in ["", "%J", "%"] {
            let cfg = json!({ "path": "a.csv", "timestamp_format": fmt, "schema": [{ "name": "x", "type": "timestamp" }] });
            let err = IngestCsv::new().validate_config(&cfg).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{fmt:?}: {err}");
        }
    }

    #[tokio::test]
    async fn ingest_csv_schema_ok() {
        let dir = tempfile::tempdir().unwrap();
        // `"42"` parsed as string and `"2"` parsed as float64 confirm explicit schema rules.
        let csv = write_csv(
            dir.path(),
            "typed.csv",
            "flag,id,val,code,day\ntrue,1,2,42,2026-01-15\nfalse,2,3.5,99,2026-01-16\n",
        );
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(
            workdir.path(),
            json!({
                "path": csv,
                "schema": [
                    { "name": "flag", "type": "bool" },
                    { "name": "id", "type": "int64" },
                    { "name": "val", "type": "float64" },
                    { "name": "code", "type": "string" },
                    { "name": "day", "type": "date32" }
                ]
            }),
        );

        IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap();
        let (_, batches) = read_parquet_batches(&workdir.path().join(DATA_FILE));
        // 2026-01-15 is 20468 days since 1970-01-01.
        let expected = nullable_batch(&[
            ("flag", Arc::new(BooleanArray::from(vec![true, false]))),
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("val", Arc::new(Float64Array::from(vec![2.0, 3.5]))),
            ("code", Arc::new(StringArray::from(vec!["42", "99"]))),
            ("day", Arc::new(Date32Array::from(vec![20468, 20469]))),
        ]);
        assert_eq!(batches, vec![expected]);
    }

    #[tokio::test]
    async fn ingest_csv_schema_ko_names_and_types() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "data.csv", "id,score\n1,3.5\n");
        let block = IngestCsv::new();

        // Wrong column name, wrong order, extra/missing column -> "schema mismatch".
        for bad_schema in [
            json!([{ "name": "id", "type": "int64" }, { "name": "other", "type": "float64" }]),
            json!([{ "name": "score", "type": "float64" }, { "name": "id", "type": "int64" }]),
            json!([{ "name": "id", "type": "int64" }]),
            json!([
                { "name": "id", "type": "int64" },
                { "name": "score", "type": "float64" },
                { "name": "extra", "type": "string" }
            ]),
        ] {
            let workdir = tempfile::tempdir().unwrap();
            let (ctx, _cancel) =
                make_ctx(workdir.path(), json!({ "path": csv, "schema": bad_schema }));
            let err = block
                .run(&ctx, Inputs::new())
                .await
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("schema mismatch"),
                "expected schema mismatch, got: {err}"
            );
        }

        // Incompatible column type (float value "3.5" declared as int64).
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(
            workdir.path(),
            json!({
                "path": csv,
                "schema": [
                    { "name": "id", "type": "int64" },
                    { "name": "score", "type": "int64" }
                ]
            }),
        );
        let err = block.run(&ctx, Inputs::new()).await.unwrap_err();
        assert!(
            matches!(err, Error::Runtime(_)),
            "expected Runtime error, got: {err}"
        );
    }

    #[tokio::test]
    async fn ingest_csv_rejects_unconvertible_value() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(
            dir.path(),
            "badval.csv",
            "id,day\n1,2026-01-01\nnope,2026-01-02\n",
        );
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, _cancel) = make_ctx(
            workdir.path(),
            json!({
                "path": csv,
                "schema": [
                    { "name": "id", "type": "int64" },
                    { "name": "day", "type": "date32" }
                ]
            }),
        );

        let err = IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap_err();
        assert!(
            matches!(err, Error::Runtime(_)),
            "expected Runtime error, got: {err}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(&csv.display().to_string()),
            "error should name source file, got: {msg}"
        );
        assert!(
            !msg.contains(DATA_FILE),
            "error should not name output file, got: {msg}"
        );
    }

    #[tokio::test]
    async fn ingest_csv_empty_errors_and_header_only_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let empty = write_csv(dir.path(), "empty.csv", "");
        let block = IngestCsv::new();

        for cfg in [
            json!({ "path": empty }),
            json!({ "path": empty, "has_header": false }),
            json!({ "path": empty, "schema": [{ "name": "id", "type": "int64" }] }),
            json!({ "path": empty, "has_header": false, "schema": [{ "name": "id", "type": "int64" }] }),
        ] {
            let workdir = tempfile::tempdir().unwrap();
            let (ctx, _cancel) = make_ctx(workdir.path(), cfg);
            let err = block
                .run(&ctx, Inputs::new())
                .await
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("empty CSV: no columns"),
                "expected empty CSV error, got: {err}"
            );
        }

        // Header-only (0 data rows) is valid both with and without explicit schema.
        let hdr_only = write_csv(dir.path(), "hdr.csv", "id,name\n");
        for cfg in [
            json!({ "path": hdr_only }),
            json!({
                "path": hdr_only,
                "schema": [
                    { "name": "id", "type": "int64" },
                    { "name": "name", "type": "string" }
                ]
            }),
        ] {
            let workdir = tempfile::tempdir().unwrap();
            let (ctx, _cancel) = make_ctx(workdir.path(), cfg);
            block.run(&ctx, Inputs::new()).await.unwrap();
            let (schema, batches) = read_parquet_batches(&workdir.path().join(DATA_FILE));
            assert_eq!(schema.fields().len(), 2);
            let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(total_rows, 0);
        }
    }

    #[tokio::test]
    async fn ingest_csv_respects_cancellation_and_missing_file() {
        let dir = tempfile::tempdir().unwrap();
        let csv = write_csv(dir.path(), "ok.csv", "x\n1\n");
        let workdir = tempfile::tempdir().unwrap();
        let (ctx, cancel) = make_ctx(workdir.path(), json!({ "path": csv }));
        cancel.cancel();

        let err = IngestCsv::new().run(&ctx, Inputs::new()).await.unwrap_err();
        assert!(matches!(err, Error::Cancelled));

        let (missing_ctx, _cancel2) = make_ctx(
            workdir.path(),
            json!({ "path": dir.path().join("nope.csv") }),
        );
        let err = IngestCsv::new()
            .run(&missing_ctx, Inputs::new())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Runtime(_)));
        assert!(IngestCsv::new().cache_policy(&missing_ctx).await.is_err());
    }
}

#[cfg(all(test, feature = "ingest-remote"))]
mod remote_tests {
    use std::sync::Arc;

    use mallops_core::{CancelSource, MemorySecretProvider, MemoryStore, RunId};
    use serde_json::json;

    use super::*;
    use crate::ingest::remote::testutil::{commit, serve, serve_stalled};

    const CSV: &str = "id,name\n1,a\n2,b\n";

    fn ctx(dir: &Path, name: &str, config: serde_json::Value) -> Context {
        ctx_with(dir, name, config, CancelSource::new().token())
    }

    fn ctx_with(dir: &Path, name: &str, config: serde_json::Value, cancel: CancelToken) -> Context {
        let workdir = dir.join(name);
        std::fs::create_dir(&workdir).unwrap();
        Context::new(
            RunId::new(),
            workdir,
            Arc::new(MemoryStore::new()),
            config,
            cancel,
            Arc::new(
                MemorySecretProvider::default()
                    .with_secret("tok", "Bearer topsecret-value")
                    .with_secret("bad", "Bearer bad\r\nvalue-secret"),
            ),
        )
    }

    #[tokio::test]
    async fn ingest_csv_http_source_gives_the_same_artifact_as_the_local_file() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("in.csv");
        std::fs::write(&local, CSV).unwrap();
        let server = serve(CSV.as_bytes().to_vec()).await;
        let block = IngestCsv::new();

        let l = ctx(dir.path(), "l", json!({ "path": local }));
        let local_id = commit(block.run(&l, Inputs::new()).await.unwrap()).await;

        let config = json!({ "path": server.url("/data/in.csv") });
        block.validate_config(&config).unwrap();
        let r = ctx(dir.path(), "r", config);
        // The runtime asks for the cache policy first (download), then runs.
        let policy = block.cache_policy(&r).await.unwrap();
        assert!(matches!(
            policy,
            CachePolicy::Deterministic {
                extra_hash: Some(_)
            }
        ));
        let before = server.requests.lock().unwrap().len();
        let remote_id = commit(block.run(&r, Inputs::new()).await.unwrap()).await;
        assert_eq!(
            server.requests.lock().unwrap().len(),
            before,
            "run must reuse the download"
        );
        assert_eq!(local_id, remote_id);

        // Cache bypassed: no cache_policy call, run downloads by itself.
        let r2 = ctx(
            dir.path(),
            "r2",
            json!({ "path": server.url("/data/in.csv") }),
        );
        assert_eq!(
            commit(block.run(&r2, Inputs::new()).await.unwrap()).await,
            local_id
        );
    }

    #[tokio::test]
    async fn ingest_csv_changed_remote_content_changes_the_cache_hash() {
        let dir = tempfile::tempdir().unwrap();
        let server = serve(CSV.as_bytes().to_vec()).await;
        let block = IngestCsv::new();
        let config = json!({ "path": server.url("/in.csv") });
        let p1 = block
            .cache_policy(&ctx(dir.path(), "a", config.clone()))
            .await
            .unwrap();
        let p2 = block
            .cache_policy(&ctx(dir.path(), "b", config.clone()))
            .await
            .unwrap();
        assert_eq!(p1, p2);
        *server.body.lock().unwrap() = b"id,name\n9,z\n".to_vec();
        let p3 = block
            .cache_policy(&ctx(dir.path(), "c", config))
            .await
            .unwrap();
        assert_ne!(p1, p3);
    }

    #[tokio::test]
    async fn ingest_csv_remote_source_over_max_bytes_fails() {
        let dir = tempfile::tempdir().unwrap();
        let server = serve(CSV.as_bytes().to_vec()).await;
        let config = json!({ "path": server.url("/in.csv"), "max_bytes": 5 });
        let err = IngestCsv::new()
            .cache_policy(&ctx(dir.path(), "a", config))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("max_bytes")),
            "{err}"
        );
    }

    #[test]
    fn ingest_csv_remote_options_and_urls_are_validated() {
        let block = IngestCsv::new();
        for config in [
            json!({ "path": "local.csv", "auth_secret": "tok" }),
            json!({ "path": "local.csv", "max_bytes": 10 }),
            json!({ "path": "local.csv", "timeout_secs": 10 }),
            json!({ "path": "local.csv", "cache_by": "etag" }),
            json!({ "path": "local.csv", "cache_by": "content" }),
            json!({ "path": "http://h/a.csv", "auth_secret": "tok" }),
            json!({ "path": "https://u:p@h/a.csv" }),
            json!({ "path": "https://h/a.csv?sig=x" }),
            json!({ "path": "https://h/a.csv#f" }),
            json!({ "path": "memory://b/a.csv" }),
            json!({ "path": "https://h/" }),
            json!({ "path": "https:///a.csv" }),
            json!({ "path": "gs:///a.csv" }),
            json!({ "path": "https://bad host/a.csv" }),
            json!({ "path": "gs://bad!bkt/a.csv" }),
            json!({ "path": "https://host/a/../b.csv" }),
            json!({ "path": "https://h/a.csv", "max_bytes": 0 }),
            json!({ "path": "https://h/a.csv", "timeout_secs": 0 }),
            json!({ "path": "https://h/a.csv", "cache_by": "mtime" }),
            json!({ "path": "s3://k:s@bucket/a.csv" }),
        ] {
            let err = block.validate_config(&config).unwrap_err();
            assert!(matches!(err, Error::Config(_)), "{config}: {err}");
            assert!(!err.to_string().contains("k:s"), "{err}");
        }
        block
            .validate_config(&json!({
                "path": "https://h/a.csv",
                "auth_secret": "tok",
                "max_bytes": 1,
                "timeout_secs": 2,
                "cache_by": "etag"
            }))
            .unwrap();
        block
            .validate_config(&json!({ "path": "https://h/a.csv", "cache_by": "content" }))
            .unwrap();
    }

    #[tokio::test]
    async fn ingest_csv_etag_cache_hit_skips_get_and_matches_content_artifact_id() {
        use mallops_core::{BlockRegistry, PipelineBuilder, Runtime, RuntimeConfig};

        let server = serve(CSV.as_bytes().to_vec()).await;
        server.knobs.lock().unwrap().etag = Some("\"v1\"".into());

        let mut reg = BlockRegistry::new();
        reg.register(Arc::new(IngestCsv::new())).unwrap();
        let store: Arc<dyn mallops_core::ArtifactStore> = Arc::new(MemoryStore::new());
        let work = tempfile::tempdir().unwrap();

        let run_once = |cache_by: &str| {
            let mut builder = PipelineBuilder::new("etag-csv");
            builder
                .block("raw", "std/ingest.csv".parse().unwrap())
                .with(json!({ "path": server.url("/data/in.csv"), "cache_by": cache_by }));
            let pipeline = builder.build(&reg).unwrap();
            let mut cfg = RuntimeConfig::new(Arc::clone(&store));
            cfg.workdir_root = work.path().to_path_buf();
            async move { Runtime::new(cfg).run(&pipeline).await.unwrap() }
        };

        // Run 1: miss -> HEAD + GET.
        let r1 = run_once("etag").await;
        assert!(r1.is_success(), "{:?}", r1.nodes);
        assert!(!r1.nodes["raw"].cached);
        let id1 = r1.nodes["raw"].outputs[OUTPUT];
        assert_eq!((server.count("HEAD"), server.count("GET")), (1, 1));

        // Run 2: same strong ETag -> cache hit: HEAD without GET, same ArtifactId.
        let r2 = run_once("etag").await;
        assert!(r2.is_success(), "{:?}", r2.nodes);
        assert!(r2.nodes["raw"].cached);
        assert_eq!(r2.nodes["raw"].outputs[OUTPUT], id1);
        assert_eq!((server.count("HEAD"), server.count("GET")), (2, 1));

        // Same content with `cache_by: content` produces the exact same ArtifactId.
        let r_content = run_once("content").await;
        assert!(r_content.is_success(), "{:?}", r_content.nodes);
        assert_eq!(r_content.nodes["raw"].outputs[OUTPUT], id1);
        assert_eq!((server.count("HEAD"), server.count("GET")), (2, 2));

        // Run 3: ETag and body change -> cache miss: HEAD + GET, new ArtifactId.
        *server.body.lock().unwrap() = b"id,name\n9,z\n".to_vec();
        server.knobs.lock().unwrap().etag = Some("\"v2\"".into());
        let r3 = run_once("etag").await;
        assert!(r3.is_success(), "{:?}", r3.nodes);
        assert!(!r3.nodes["raw"].cached);
        assert_ne!(r3.nodes["raw"].outputs[OUTPUT], id1);
        assert_eq!((server.count("HEAD"), server.count("GET")), (3, 3));
    }

    /// `s3://` is a URL, not a local path called `s3:`.
    #[cfg(feature = "store-s3")]
    #[test]
    fn ingest_csv_s3_url_is_a_remote_source() {
        let block = IngestCsv::new();
        block
            .validate_config(&json!({ "path": "s3://bucket/a.csv" }))
            .unwrap();
        block
            .validate_config(
                &json!({ "path": "s3://bucket/a.csv", "max_bytes": 1, "timeout_secs": 2 }),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn ingest_csv_in_memory_object_store_gives_the_same_artifact_as_the_local_file() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("in.csv");
        std::fs::write(&local, CSV).unwrap();
        let block = IngestCsv::new();
        let l = ctx(dir.path(), "l", json!({ "path": local }));
        let local_id = commit(block.run(&l, Inputs::new()).await.unwrap()).await;

        let store = object_store::memory::InMemory::new();
        let key = object_store::path::Path::from("data/in.csv");
        object_store::ObjectStoreExt::put(&store, &key, CSV.as_bytes().to_vec().into())
            .await
            .unwrap();
        // The URL is never contacted: `run` reuses the copy `fetch` left in the workdir.
        let r = ctx(dir.path(), "r", json!({ "path": "https://h/data/in.csv" }));
        crate::ingest::remote::fetch_checked(&store, &key, &r.workdir().join("source"), 1024, None)
            .await
            .unwrap();
        let remote_id = commit(block.run(&r, Inputs::new()).await.unwrap()).await;
        assert_eq!(local_id, remote_id);
    }

    #[tokio::test]
    async fn ingest_csv_remote_timeout_cancel_and_bad_auth_header() {
        let dir = tempfile::tempdir().unwrap();
        let block = IngestCsv::new();

        let stalled = serve_stalled().await;
        let config = json!({ "path": stalled.url("/in.csv"), "timeout_secs": 1 });
        let err = block
            .cache_policy(&ctx(dir.path(), "t", config))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::Runtime(m) if m.contains("timed out")),
            "{err}"
        );

        let config = json!({ "path": stalled.url("/in.csv"), "timeout_secs": 30 });
        let source = CancelSource::new();
        let c = ctx_with(dir.path(), "c", config.clone(), source.token());
        let cancel = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            source.cancel();
        });
        let err = block.cache_policy(&c).await.unwrap_err();
        cancel.await.unwrap();
        assert!(matches!(err, Error::Cancelled), "{err}");

        // Already cancelled: nothing runs, not even the secret lookup (which would fail here).
        let source = CancelSource::new();
        source.cancel();
        let config = json!({ "path": "https://127.0.0.1:1/in.csv", "auth_secret": "nope" });
        let c = ctx_with(dir.path(), "p", config, source.token());
        let err = block.cache_policy(&c).await.unwrap_err();
        assert!(matches!(err, Error::Cancelled), "{err}");

        // An invalid header value is a config error that never echoes the secret.
        let config = json!({ "path": "https://127.0.0.1:1/in.csv", "auth_secret": "bad" });
        let err = block
            .cache_policy(&ctx(dir.path(), "h", config))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(!err.to_string().contains("value-secret"), "{err}");
    }

    #[tokio::test]
    async fn ingest_csv_auth_secret_value_never_appears_in_config_or_errors() {
        let dir = tempfile::tempdir().unwrap();
        let config = json!({ "path": "https://127.0.0.1:1/in.csv", "auth_secret": "tok", "timeout_secs": 20 });
        assert!(!config.to_string().contains("topsecret"));
        let block = IngestCsv::new();
        let err = block
            .run(&ctx(dir.path(), "a", config), Inputs::new())
            .await
            .unwrap_err();
        assert!(!err.to_string().contains("topsecret"), "{err}");

        let missing = json!({ "path": "https://127.0.0.1:1/in.csv", "auth_secret": "nope" });
        let err = block
            .run(&ctx(dir.path(), "b", missing), Inputs::new())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Secret(_)), "{err}");
    }
}
