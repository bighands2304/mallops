//! Fitted transform artifact of `std/preprocess.tabular` (`kind: transform`, `format: json`),
//! reloaded by `package` and `serve` to apply the exact same preprocessing (FR-PRE-3).
//!
//! Payload: a single `transform.json` file, `{"v":1,"target":…,"input":[…],"steps":[…]}`,
//! serialized deterministically (struct field order, `BTreeMap` keys).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Field;
use mallops_core::Error;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::calendar::CalendarStep;
use super::series::{DiffStep, LagStep, WindowStep};
use super::steps::{self, json_as_exact_i64};
use crate::ingest::{Column, RowError, build_column};

/// File name of the payload of a `transform` artifact.
pub const TRANSFORM_FILE: &str = "transform.json";

/// Format version of [`TRANSFORM_FILE`].
const VERSION: u32 = 1;

/// Why [`FittedTransform::apply_rows`] refused its rows.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "used by the inference graph executor (#285)")
)]
#[derive(Debug)]
pub(crate) struct Refusal {
    /// The refused row; `None` when a step refused the batch as a whole.
    pub(crate) index: Option<usize>,
    /// What is wrong, without a row prefix.
    pub(crate) message: String,
}

/// A fitted preprocessing pipeline: replays `lag`, `window`, `diff`, `calendar`, `select`,
/// `impute`, `scale` and `encode` in order (`filter` and `split` only shape the training data and
/// are not replayed).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FittedTransform {
    v: u32,
    /// Target column (absent from inference inputs; passed through when present).
    pub(crate) target: String,
    /// Raw input columns expected by the first step, in order (target included).
    pub(crate) input: Vec<Column>,
    /// Fitted steps in application order.
    pub(crate) steps: Vec<FittedStep>,
}

/// Parameters of a fitted step, keyed by column name.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum FittedStep {
    /// Keep these columns, in this order (target kept when present).
    Select { columns: Vec<String> },
    /// Fill nulls of each column with its value (number or string).
    Impute {
        values: BTreeMap<String, serde_json::Value>,
    },
    /// `x' = (x - offset) / scale` per column, output `float64` (`scale == 0` maps to `0.0`).
    Scale { params: BTreeMap<String, Affine> },
    /// Category index per column, output `int64`; unseen or null = `-1`.
    Ordinal {
        categories: BTreeMap<String, Vec<String>>,
    },
    /// One `float64` column `<col>=<category>` per category replacing `<col>`; unseen = all `0`.
    OneHot {
        categories: BTreeMap<String, Vec<String>>,
    },
    /// `<column>_lag<k>` columns (not fitted: replayed as configured).
    Lag(LagStep),
    /// `<column>_<agg><size>` rolling columns over past rows (not fitted).
    Window(WindowStep),
    /// `<column>_diff<p>[_o2]` columns over past rows (not fitted).
    Diff(DiffStep),
    /// `<column>_<part>` (and optional `_sin`/`_cos`) calendar columns (not fitted).
    Calendar(CalendarStep),
}

/// Affine scaling parameters of one column.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Affine {
    pub(crate) offset: f64,
    pub(crate) scale: f64,
}

impl FittedTransform {
    /// Creates a transform from its parts.
    pub(crate) fn new(target: String, input: Vec<Column>, steps: Vec<FittedStep>) -> Self {
        Self {
            v: VERSION,
            target,
            input,
            steps,
        }
    }

    /// Canonical JSON bytes of this transform (the [`TRANSFORM_FILE`] payload).
    pub(crate) fn to_json(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(self).map_err(|e| Error::Runtime(format!("transform: {e}")))
    }

    /// Target column name.
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Loads the transform from a materialized `transform` artifact directory.
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if [`TRANSFORM_FILE`] is missing, malformed or has another version.
    pub fn from_dir(dir: &Path) -> Result<Self, Error> {
        let path = dir.join(TRANSFORM_FILE);
        let bytes = std::fs::read(&path)
            .map_err(|e| Error::Runtime(format!("cannot read {}: {e}", path.display())))?;
        let transform: Self = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))?;
        if transform.v != VERSION {
            return Err(Error::Runtime(format!(
                "{}: unsupported transform version {}, expected {VERSION}",
                path.display(),
                transform.v
            )));
        }
        Ok(transform)
    }

    /// Projects `batch` onto the expected `input` columns in order (target optional, extra
    /// columns ignored), checks their types, and applies every fitted step.
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if a required column is missing or has an unexpected type.
    pub fn apply_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, Error> {
        let projected = self.project_input(batch)?;
        self.apply_steps(&projected)
    }

    /// Builds a batch from JSON rows (an array of objects keyed by input column; target optional,
    /// explicit `null` allowed, missing non-target keys rejected) and applies [`Self::apply_batch`].
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if `rows` is not an array of objects, a non-target column key is
    /// missing, or a value does not match the input column type.
    pub fn apply_json(&self, rows: &serde_json::Value) -> Result<RecordBatch, Error> {
        let items = rows
            .as_array()
            .ok_or_else(|| Error::Runtime("apply_json: expected a JSON array of objects".into()))?;
        let mut objs = Vec::with_capacity(items.len());
        for (row_idx, item) in items.iter().enumerate() {
            let obj = item.as_object().ok_or_else(|| {
                Error::Runtime(format!("apply_json: row {row_idx}: expected a JSON object"))
            })?;
            objs.push(obj);
        }

        self.apply_steps(&self.input_batch(&objs)??)
    }

    /// [`Self::apply_json`] on rows that are already JSON objects, with a refusal that keeps the
    /// row index apart from the message.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "used by the inference graph executor (#285)")
    )]
    pub(crate) fn apply_rows(&self, rows: &[Map<String, Value>]) -> Result<RecordBatch, Refusal> {
        let objs: Vec<_> = rows.iter().collect();
        self.input_batch(&objs)
            .map_err(|e| Refusal {
                index: Some(e.row),
                message: e.message,
            })?
            .and_then(|batch| self.apply_steps(&batch))
            .map_err(|e| Refusal {
                index: None,
                message: match e {
                    Error::Runtime(message) => message,
                    e => e.to_string(),
                },
            })
    }

    /// The `input` columns of `objs` as a batch (the target only if some row has it). The outer
    /// error is a refused row, the inner one a failure to assemble the batch.
    fn input_batch(
        &self,
        objs: &[&Map<String, Value>],
    ) -> Result<Result<RecordBatch, Error>, RowError> {
        let has_target = objs.iter().any(|o| o.contains_key(&self.target));
        let mut fields = Vec::with_capacity(self.input.len());
        let mut arrays = Vec::with_capacity(self.input.len());

        for col in &self.input {
            let is_target = col.name == self.target;
            if is_target && !has_target {
                continue;
            }
            let array = build_column(col, is_target, objs, json_as_exact_i64, "apply_json")?;
            fields.push(Field::new(&col.name, col.ty.data_type(), true));
            arrays.push(array);
        }

        Ok(steps::build_batch(fields, arrays, objs.len()))
    }

    /// Series keys and minimal history of a forecastable transform: `(order_by, group_by,
    /// required_rows)`, where `required_rows` is the most past rows per series any `lag`, `window`
    /// or `diff` step reads (lag `max(lags)`, window `size`, diff `order·max(periods)+1`).
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] if there is no series step, the series steps disagree on `order_by` /
    /// `group_by`, or one reads a column other than the target.
    #[cfg(feature = "predict-forecast")]
    pub(crate) fn series_plan(&self) -> Result<(String, Vec<String>, usize), Error> {
        let mut plan: Option<(String, Vec<String>, usize)> = None;
        for step in &self.steps {
            let (column, order_by, group_by, need) = match step {
                FittedStep::Lag(s) => {
                    let k = s.lags.iter().copied().max().unwrap_or(0);
                    (&s.column, &s.order_by, &s.group_by, k)
                }
                FittedStep::Window(s) => (&s.column, &s.order_by, &s.group_by, s.size),
                FittedStep::Diff(s) => (&s.column, &s.order_by, &s.group_by, {
                    let p = s.periods.iter().copied().max().unwrap_or(0);
                    usize::from(s.order).saturating_mul(p).saturating_add(1)
                }),
                _ => continue,
            };
            if *column != self.target {
                return Err(Error::Runtime(format!(
                    "forecast: series step on `{column}`: every lag/window/diff step must read the target `{}`",
                    self.target
                )));
            }
            let group_by = group_by.clone().unwrap_or_default();
            match &mut plan {
                None => plan = Some((order_by.clone(), group_by, need)),
                Some((o, g, n)) if o == order_by && *g == group_by => *n = (*n).max(need),
                Some(_) => {
                    return Err(Error::Runtime(
                        "forecast: every lag/window/diff step must use the same order_by and group_by"
                            .into(),
                    ));
                }
            }
        }
        plan.ok_or_else(|| {
            Error::Runtime(
                "predict.forecast needs a package trained with lag/window/diff steps".into(),
            )
        })
    }

    pub(crate) fn project_input(&self, batch: &RecordBatch) -> Result<RecordBatch, Error> {
        let schema = batch.schema();
        let mut fields = Vec::with_capacity(self.input.len());
        let mut arrays = Vec::with_capacity(self.input.len());
        for col in &self.input {
            let idx = match schema.index_of(&col.name) {
                Ok(i) => i,
                Err(_) if col.name == self.target => continue,
                Err(_) => {
                    return Err(Error::Runtime(format!(
                        "apply_batch: missing column '{}'",
                        col.name
                    )));
                }
            };
            let field = schema.field(idx);
            let expected = col.ty.data_type();
            if field.data_type() != &expected {
                return Err(Error::Runtime(format!(
                    "apply_batch: column '{}' type mismatch: expected {expected:?}, found {:?}",
                    col.name,
                    field.data_type()
                )));
            }
            fields.push(field.as_ref().clone());
            arrays.push(Arc::clone(batch.column(idx)));
        }
        steps::build_batch(fields, arrays, batch.num_rows())
    }

    fn apply_steps(&self, batch: &RecordBatch) -> Result<RecordBatch, Error> {
        let mut current = batch.clone();
        for step in &self.steps {
            current = step.apply_with_target(&current, Some(&self.target))?;
        }
        Ok(current)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Float64Type, Int64Type};
    use arrow_array::{
        ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray,
        TimestampMillisecondArray,
    };
    use serde_json::json;

    use super::*;
    use crate::ingest::{ColumnType, parse_iso_date32};

    fn sample_transform() -> FittedTransform {
        FittedTransform::new(
            "y".into(),
            vec![
                Column {
                    name: "flag".into(),
                    ty: ColumnType::Bool,
                },
                Column {
                    name: "age".into(),
                    ty: ColumnType::Int64,
                },
                Column {
                    name: "score".into(),
                    ty: ColumnType::Float64,
                },
                Column {
                    name: "city".into(),
                    ty: ColumnType::String,
                },
                Column {
                    name: "day".into(),
                    ty: ColumnType::Date32,
                },
                Column {
                    name: "y".into(),
                    ty: ColumnType::Int64,
                },
            ],
            vec![
                FittedStep::Select {
                    columns: vec![
                        "flag".into(),
                        "age".into(),
                        "score".into(),
                        "city".into(),
                        "day".into(),
                        "y".into(),
                    ],
                },
                FittedStep::Impute {
                    values: BTreeMap::from([
                        ("age".into(), json!(30)),
                        ("score".into(), json!(5.0)),
                    ]),
                },
                FittedStep::Scale {
                    params: BTreeMap::from([(
                        "score".into(),
                        Affine {
                            offset: 5.0,
                            scale: 2.0,
                        },
                    )]),
                },
                FittedStep::OneHot {
                    categories: BTreeMap::from([(
                        "city".into(),
                        vec!["paris".into(), "rome".into()],
                    )]),
                },
            ],
        )
    }

    fn col_names(batch: &RecordBatch) -> Vec<String> {
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    #[test]
    fn preprocess_steps_transform_from_dir_and_roundtrip_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let t = sample_transform();
        let bytes = t.to_json().unwrap();
        std::fs::write(dir.path().join(TRANSFORM_FILE), &bytes).unwrap();

        let loaded = FittedTransform::from_dir(dir.path()).unwrap();
        assert_eq!(loaded, t);
        assert_eq!(loaded.target(), "y");
        assert_eq!(loaded.to_json().unwrap(), bytes);

        // Wrong version fails.
        let bad_dir = tempfile::tempdir().unwrap();
        let mut val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        val["v"] = json!(2);
        std::fs::write(
            bad_dir.path().join(TRANSFORM_FILE),
            serde_json::to_vec(&val).unwrap(),
        )
        .unwrap();
        let err = FittedTransform::from_dir(bad_dir.path()).unwrap_err();
        assert!(matches!(err, Error::Runtime(_)));
        assert!(err.to_string().contains("version 2"), "{err}");

        // Missing file fails.
        let empty_dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            FittedTransform::from_dir(empty_dir.path()),
            Err(Error::Runtime(_))
        ));
    }

    #[test]
    fn preprocess_series_transform_v01_file_still_loads() {
        // A transform.json written by v0.1 (no series steps) loads unchanged.
        let v01 = r#"{"v":1,"target":"churned","input":[{"name":"tenure","type":"int64"},{"name":"contract","type":"string"},{"name":"churned","type":"int64"}],"steps":[{"select":{"columns":["tenure","contract","churned"]}},{"impute":{"values":{"tenure":12}}},{"scale":{"params":{"tenure":{"offset":24.0,"scale":10.0}}}},{"ordinal":{"categories":{"contract":["month","year"]}}}]}"#;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(TRANSFORM_FILE), v01).unwrap();
        let t = FittedTransform::from_dir(dir.path()).unwrap();
        assert_eq!(t.steps.len(), 4);
        assert_eq!(t.to_json().unwrap(), v01.as_bytes());
    }

    #[test]
    fn preprocess_steps_transform_apply_json_with_and_without_target() {
        let t = sample_transform();

        // Serving rows: no target, unknown key ignored, explicit null imputed, whole-number float
        // accepted for int64 (`40.0`), unseen city -> all 0.
        let rows = json!([
            { "flag": true, "age": null, "score": 9.0, "city": "rome", "day": "2026-01-15", "extra": 123 },
            { "flag": false, "age": 40.0, "score": null, "city": "berlin", "day": "1970-01-01" }
        ]);
        let out = t.apply_json(&rows).unwrap();
        assert_eq!(
            col_names(&out),
            vec!["flag", "age", "score", "city=paris", "city=rome", "day"]
        );

        let flags = out.column(0).as_boolean();
        assert!(flags.value(0));
        assert!(!flags.value(1));

        let ages = out.column(1).as_primitive::<Int64Type>();
        assert_eq!(ages.value(0), 30);
        assert_eq!(ages.value(1), 40);

        let scores = out.column(2).as_primitive::<Float64Type>();
        assert!((scores.value(0) - 2.0).abs() < 1e-12);
        assert!((scores.value(1) - 0.0).abs() < 1e-12);

        let paris = out.column(3).as_primitive::<Float64Type>();
        let rome = out.column(4).as_primitive::<Float64Type>();
        assert_eq!((paris.value(0), rome.value(0)), (0.0, 1.0));
        assert_eq!((paris.value(1), rome.value(1)), (0.0, 0.0));

        let days = out.column(5).as_primitive::<Date32Type>();
        assert_eq!(days.value(0), 20468);
        assert_eq!(days.value(1), 0);

        // Rows with target keep target at the end.
        let with_target = json!([
            { "flag": true, "age": 20, "score": 5, "city": "paris", "day": "1969-12-31", "y": 1 }
        ]);
        let out_t = t.apply_json(&with_target).unwrap();
        assert_eq!(
            col_names(&out_t),
            vec![
                "flag",
                "age",
                "score",
                "city=paris",
                "city=rome",
                "day",
                "y"
            ]
        );
        let y = out_t.column(6).as_primitive::<Int64Type>();
        assert_eq!(y.value(0), 1);
        let d = out_t.column(5).as_primitive::<Date32Type>();
        assert_eq!(d.value(0), -1);

        // Empty array produces 0-row batch.
        let empty = t.apply_json(&json!([])).unwrap();
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(empty.num_columns(), 6);
    }

    #[test]
    fn preprocess_steps_transform_apply_json_errors_with_row_and_column() {
        let t = sample_transform();

        // Not an array.
        assert!(matches!(t.apply_json(&json!({})), Err(Error::Runtime(_))));
        // Element not an object.
        let err = t.apply_json(&json!([{}, 42])).unwrap_err();
        assert!(err.to_string().contains("row 1"), "{err}");

        // Missing non-target key fails naming row and column.
        let missing_key = json!([
            { "flag": true, "age": 20, "score": 5.0, "city": "rome", "day": "2026-01-15" },
            { "flag": true, "score": 5.0, "city": "rome", "day": "2026-01-15" }
        ]);
        let err = t.apply_json(&missing_key).unwrap_err();
        assert!(matches!(err, Error::Runtime(_)));
        assert!(
            err.to_string().contains("row 1: missing column 'age'"),
            "{err}"
        );

        let base = json!({ "flag": null, "age": null, "score": null, "city": null, "day": null });
        let row_with = |key: &str, val: serde_json::Value| {
            let mut r = base.clone();
            r[key] = val;
            r
        };

        for (bad_rows, want_row, want_col) in [
            (
                json!([base.clone(), row_with("flag", json!("yes"))]),
                "row 1",
                "flag",
            ),
            (json!([row_with("age", json!(3.5))]), "row 0", "age"),
            (json!([row_with("score", json!("high"))]), "row 0", "score"),
            (json!([row_with("city", json!(7))]), "row 0", "city"),
            (
                json!([row_with("day", json!("2025-02-29"))]),
                "row 0",
                "day",
            ),
            (json!([row_with("day", json!(12345))]), "row 0", "day"),
        ] {
            let err = t.apply_json(&bad_rows).unwrap_err();
            assert!(matches!(err, Error::Runtime(_)), "{bad_rows}: {err:?}");
            let msg = err.to_string();
            assert!(
                msg.contains(want_row) && msg.contains(want_col),
                "{bad_rows}: expected {want_row} and {want_col}, got: {msg}"
            );
        }
    }

    #[test]
    fn preprocess_transform_apply_rows_reports_the_refused_row() {
        let t = sample_transform();
        let ok = json!({ "flag": null, "age": 1, "score": 1.0, "city": null, "day": null });
        let mut bad = ok.clone();
        bad["age"] = json!("old");
        let rows: Vec<_> = [ok, bad]
            .iter()
            .map(|v| v.as_object().unwrap().clone())
            .collect();
        let refusal = t.apply_rows(&rows).unwrap_err();
        assert_eq!(refusal.index, Some(1));
        assert_eq!(refusal.message, "column 'age': expected int64");
        assert_eq!(t.apply_rows(&rows[..1]).unwrap().num_rows(), 1);
    }

    #[test]
    fn preprocess_transform_apply_rows_missing_history_has_no_row() {
        let t = FittedTransform::new(
            "y".into(),
            vec![
                Column {
                    name: "t".into(),
                    ty: ColumnType::Int64,
                },
                Column {
                    name: "y".into(),
                    ty: ColumnType::Int64,
                },
            ],
            vec![FittedStep::Lag(LagStep {
                column: "y".into(),
                lags: vec![1],
                order_by: "t".into(),
                group_by: None,
            })],
        );
        let rows = [json!({ "t": 1 }).as_object().unwrap().clone()];
        let refusal = t.apply_rows(&rows).unwrap_err();
        assert_eq!(refusal.index, None);
        assert!(
            refusal.message.contains("needs history rows"),
            "{}",
            refusal.message
        );
    }

    #[test]
    fn preprocess_steps_parse_iso_date32_leap_and_bounds() {
        assert_eq!(parse_iso_date32("1970-01-01"), Some(0));
        assert_eq!(parse_iso_date32("1969-12-31"), Some(-1));
        assert_eq!(parse_iso_date32("2024-02-29"), Some(19782));
        assert_eq!(parse_iso_date32("2026-01-15"), Some(20468));
        assert_eq!(parse_iso_date32("2025-02-29"), None);
        assert_eq!(parse_iso_date32("2025-13-01"), None);
        assert_eq!(parse_iso_date32("2025-00-01"), None);
        assert_eq!(parse_iso_date32("2025-01-00"), None);
        assert_eq!(parse_iso_date32("2025-01-32"), None);
        assert_eq!(parse_iso_date32("+025-01-01"), None);
    }

    #[test]
    fn preprocess_steps_timestamp_apply_json_and_apply_batch_share_schema() {
        let t = FittedTransform::new(
            "y".into(),
            vec![
                Column {
                    name: "ts".into(),
                    ty: ColumnType::Timestamp,
                },
                Column {
                    name: "y".into(),
                    ty: ColumnType::Int64,
                },
            ],
            vec![FittedStep::Select {
                columns: vec!["ts".into()],
            }],
        );
        let from_json = t
            .apply_json(&json!([
                {"ts": "2024-01-01T02:00:00+02:00"},
                {"ts": null},
                {"ts": "2024-01-01T00:00:01"}
            ]))
            .unwrap();
        let batch = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(
                TimestampMillisecondArray::from(vec![
                    Some(1_704_067_200_000),
                    None,
                    Some(1_704_067_201_000),
                ])
                .with_timezone("UTC"),
            ) as ArrayRef,
        )])
        .unwrap();
        let from_batch = t.apply_batch(&batch).unwrap();
        assert_eq!(from_json, from_batch);
        assert_eq!(
            from_json.schema().field(0).data_type(),
            &ColumnType::Timestamp.data_type()
        );

        let err = t.apply_json(&json!([{"ts": "nope"}])).unwrap_err();
        assert!(err.to_string().contains("ts"), "{err}");
    }

    #[test]
    fn preprocess_steps_transform_apply_batch_projects_and_validates_types() {
        let t = sample_transform();

        // Batch without target, with reordered columns and an extra unknown column: projected onto
        // `input` order and produces the exact same output as `apply_json`.
        let batch = RecordBatch::try_from_iter([
            ("extra", Arc::new(Int64Array::from(vec![999])) as ArrayRef),
            ("day", Arc::new(Date32Array::from(vec![20468])) as _),
            ("city", Arc::new(StringArray::from(vec!["paris"])) as _),
            ("score", Arc::new(Float64Array::from(vec![7.0])) as _),
            ("age", Arc::new(Int64Array::from(vec![None])) as _),
            ("flag", Arc::new(BooleanArray::from(vec![true])) as _),
        ])
        .unwrap();
        let out = t.apply_batch(&batch).unwrap();
        assert_eq!(
            col_names(&out),
            vec!["flag", "age", "score", "city=paris", "city=rome", "day"]
        );
        assert_eq!(out.column(1).as_primitive::<Int64Type>().value(0), 30);
        assert!((out.column(2).as_primitive::<Float64Type>().value(0) - 1.0).abs() < 1e-12);

        // Missing required feature column returns Error::Runtime naming the column.
        let missing = RecordBatch::try_from_iter([
            ("flag", Arc::new(BooleanArray::from(vec![true])) as ArrayRef),
            ("age", Arc::new(Int64Array::from(vec![20])) as _),
        ])
        .unwrap();
        let err = t.apply_batch(&missing).unwrap_err();
        assert!(matches!(err, Error::Runtime(_)));
        assert!(err.to_string().contains("score"), "{err}");

        // Wrong column type returns Error::Runtime naming column, expected, and found types.
        let wrong_type = RecordBatch::try_from_iter([
            ("flag", Arc::new(BooleanArray::from(vec![true])) as ArrayRef),
            ("age", Arc::new(StringArray::from(vec!["20"])) as _),
            ("score", Arc::new(Float64Array::from(vec![7.0])) as _),
            ("city", Arc::new(StringArray::from(vec!["paris"])) as _),
            ("day", Arc::new(Date32Array::from(vec![20468])) as _),
        ])
        .unwrap();
        let err = t.apply_batch(&wrong_type).unwrap_err();
        assert!(matches!(err, Error::Runtime(_)));
        let msg = err.to_string();
        assert!(
            msg.contains("age") && msg.contains("Int64") && msg.contains("Utf8"),
            "{msg}"
        );
    }

    #[cfg(feature = "predict-forecast")]
    #[test]
    fn series_plan_keys_and_required_rows() {
        use super::super::series::WindowAgg;

        let lag = |column: &str, lags: Vec<usize>, g: Option<Vec<String>>| {
            FittedStep::Lag(LagStep {
                column: column.into(),
                lags,
                order_by: "t".into(),
                group_by: g,
            })
        };
        let window = FittedStep::Window(WindowStep {
            column: "y".into(),
            size: 4,
            aggs: vec![WindowAgg::Mean],
            order_by: "t".into(),
            group_by: None,
        });
        let diff = |order| {
            FittedStep::Diff(DiffStep {
                column: "y".into(),
                periods: vec![1, 3],
                order,
                order_by: "t".into(),
                group_by: None,
            })
        };
        let plan =
            |steps: Vec<FittedStep>| FittedTransform::new("y".into(), vec![], steps).series_plan();
        let select = FittedStep::Select {
            columns: vec!["y_lag1".into()],
        };

        // lag max(lags), window size, diff order·max(periods)+1; non-series steps ignored
        assert_eq!(
            plan(vec![lag("y", vec![2, 5], None)]).unwrap(),
            ("t".into(), vec![], 5)
        );
        assert_eq!(
            plan(vec![lag("y", vec![1], None), window.clone()])
                .unwrap()
                .2,
            4
        );
        assert_eq!(plan(vec![diff(1), select.clone()]).unwrap().2, 4);
        assert_eq!(plan(vec![lag("y", vec![1], None), diff(2)]).unwrap().2, 7);
        let g = Some(vec!["g".to_string()]);
        assert_eq!(plan(vec![lag("y", vec![1], g.clone())]).unwrap().1, ["g"]);

        for (steps, want) in [
            (vec![select], "lag/window/diff"),
            (vec![], "lag/window/diff"),
            (vec![lag("x", vec![1], None)], "`x`"),
            (vec![lag("y", vec![1], g), window], "same order_by"),
        ] {
            let err = plan(steps).unwrap_err();
            assert!(err.to_string().contains(want), "{err}");
        }
    }

    #[test]
    fn preprocess_calendar_transform_roundtrip_and_apply_json() {
        use super::super::calendar::CalendarPart;

        let t = FittedTransform::new(
            "y".into(),
            vec![
                Column {
                    name: "ts".into(),
                    ty: ColumnType::Timestamp,
                },
                Column {
                    name: "y".into(),
                    ty: ColumnType::Int64,
                },
            ],
            vec![FittedStep::Calendar(CalendarStep {
                column: "ts".into(),
                parts: vec![CalendarPart::Hour, CalendarPart::Weekday],
                cyclic: true,
                drop_source: true,
            })],
        );
        let dir = tempfile::tempdir().unwrap();
        let bytes = t.to_json().unwrap();
        std::fs::write(dir.path().join(TRANSFORM_FILE), &bytes).unwrap();
        let loaded = FittedTransform::from_dir(dir.path()).unwrap();
        assert_eq!(loaded, t);
        assert_eq!(loaded.to_json().unwrap(), bytes);

        let out = loaded
            .apply_json(&json!([
                { "ts": "2024-01-07T23:00:00Z" },
                { "ts": "2024-01-08T00:00:00Z" },
                { "ts": null }
            ]))
            .unwrap();
        assert_eq!(
            col_names(&out),
            vec![
                "ts_hour",
                "ts_hour_sin",
                "ts_hour_cos",
                "ts_weekday",
                "ts_weekday_sin",
                "ts_weekday_cos"
            ]
        );
        let hours: Vec<Option<i64>> = out
            .column_by_name("ts_hour")
            .unwrap()
            .as_primitive::<Int64Type>()
            .iter()
            .collect();
        let weekdays: Vec<Option<i64>> = out
            .column_by_name("ts_weekday")
            .unwrap()
            .as_primitive::<Int64Type>()
            .iter()
            .collect();
        assert_eq!(hours, vec![Some(23), Some(0), None]);
        assert_eq!(weekdays, vec![Some(6), Some(0), None]);
    }
}
