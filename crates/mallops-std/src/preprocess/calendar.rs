//! Calendar feature step: extracts UTC date/time components (`hour`, `weekday`, `day`, `month`,
//! `day_of_year`) and optional cyclic sin/cos encodings from a `timestamp` or `date` column.

use std::f64::consts::TAU;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, TimestampMillisecondType};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use mallops_core::Error;
use serde::{Deserialize, Serialize};

use super::series::append;

const MS_PER_DAY: i64 = 86_400_000;
const MS_PER_HOUR: i64 = 3_600_000;

/// `calendar: { column, parts, cyclic?, drop_source? }` → `<column>_<part>` (`int64`) and, with
/// `cyclic: true`, `<column>_<part>_sin` / `<column>_<part>_cos` (`float64`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CalendarStep {
    pub(crate) column: String,
    pub(crate) parts: Vec<CalendarPart>,
    #[serde(default)]
    pub(crate) cyclic: bool,
    #[serde(default)]
    pub(crate) drop_source: bool,
}

/// Component extracted by a [`CalendarStep`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CalendarPart {
    Hour,
    Weekday,
    Day,
    Month,
    DayOfYear,
}

impl CalendarPart {
    fn name(self) -> &'static str {
        match self {
            Self::Hour => "hour",
            Self::Weekday => "weekday",
            Self::Day => "day",
            Self::Month => "month",
            Self::DayOfYear => "day_of_year",
        }
    }
}

impl CalendarStep {
    pub(super) fn check(&self, target: &str) -> Result<(), String> {
        if self.column.is_empty() {
            return Err("calendar.column must not be empty".into());
        }
        if self.column == target {
            return Err("calendar.column must not be the target".into());
        }
        if self.parts.is_empty() {
            return Err("calendar.parts must not be empty".into());
        }
        if let Some(p) = self
            .parts
            .iter()
            .enumerate()
            .find_map(|(i, p)| self.parts[..i].contains(p).then_some(p))
        {
            return Err(format!(
                "calendar.parts contains duplicate value {}",
                p.name()
            ));
        }
        Ok(())
    }
}

/// Decomposed UTC civil date/time for a single row.
#[derive(Clone, Copy)]
struct Civil {
    year: i64,
    month: i64,
    day: i64,
    weekday: i64,
    day_of_year: i64,
    hour: i64,
}

fn is_leap_year(year: i64) -> bool {
    (year.rem_euclid(4) == 0 && year.rem_euclid(100) != 0) || year.rem_euclid(400) == 0
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 31,
    }
}

fn days_before_month(month: i64) -> i64 {
    match month {
        1 => 0,
        2 => 31,
        3 => 59,
        4 => 90,
        5 => 120,
        6 => 151,
        7 => 181,
        8 => 212,
        9 => 243,
        10 => 273,
        11 => 304,
        _ => 334,
    }
}

/// Proleptic Gregorian civil date from days since `1970-01-01` (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);
    (year, month, day)
}

fn civil_from_days_and_hour(days: i64, hour: i64) -> Civil {
    let (year, month, day) = civil_from_days(days);
    // 1970-01-01 (day 0) was Thursday -> index 3 when Monday = 0.
    let weekday = (days + 3).rem_euclid(7);
    let day_of_year = days_before_month(month) + day + i64::from(month > 2 && is_leap_year(year));
    Civil {
        year,
        month,
        day,
        weekday,
        day_of_year,
        hour,
    }
}

/// Value, base and period of `part` for a civil date/time.
fn part_value_and_cycle(c: Civil, part: CalendarPart) -> (i64, i64, i64) {
    match part {
        CalendarPart::Hour => (c.hour, 0, 24),
        CalendarPart::Weekday => (c.weekday, 0, 7),
        CalendarPart::Day => (c.day, 1, days_in_month(c.year, c.month)),
        CalendarPart::Month => (c.month, 1, 12),
        CalendarPart::DayOfYear => (
            c.day_of_year,
            1,
            if is_leap_year(c.year) { 366 } else { 365 },
        ),
    }
}

/// Applies `step` to `batch`, appending the derived columns in `parts` order and optionally
/// dropping the source column.
pub(super) fn apply(step: &CalendarStep, batch: &RecordBatch) -> Result<RecordBatch, Error> {
    let src = batch
        .column_by_name(&step.column)
        .ok_or_else(|| Error::Runtime(format!("calendar: missing column '{}'", step.column)))?;

    let rows: Vec<Option<Civil>> = match src.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if &**tz == "UTC" => src
            .as_primitive::<TimestampMillisecondType>()
            .iter()
            .map(|opt| {
                opt.map(|ms| {
                    let days = ms.div_euclid(MS_PER_DAY);
                    let hour = ms.rem_euclid(MS_PER_DAY).div_euclid(MS_PER_HOUR);
                    civil_from_days_and_hour(days, hour)
                })
            })
            .collect(),
        DataType::Date32 => {
            if step.parts.contains(&CalendarPart::Hour) {
                return Err(Error::Runtime(format!(
                    "calendar: hour needs a timestamp column, '{}' is date",
                    step.column
                )));
            }
            src.as_primitive::<Date32Type>()
                .iter()
                .map(|opt| opt.map(|d| civil_from_days_and_hour(i64::from(d), 0)))
                .collect()
        }
        dt => {
            return Err(Error::Runtime(format!(
                "calendar: column '{}' has unsupported type {dt:?}",
                step.column
            )));
        }
    };

    let cols_per_part = if step.cyclic { 3 } else { 1 };
    let mut out = Vec::with_capacity(step.parts.len() * cols_per_part);
    for &part in &step.parts {
        let base_name = format!("{}_{}", step.column, part.name());
        let mut vals = Vec::with_capacity(rows.len());
        let mut sins = if step.cyclic {
            Vec::with_capacity(rows.len())
        } else {
            Vec::new()
        };
        let mut coss = if step.cyclic {
            Vec::with_capacity(rows.len())
        } else {
            Vec::new()
        };
        for opt in &rows {
            match opt {
                Some(c) => {
                    let (v, base, period) = part_value_and_cycle(*c, part);
                    vals.push(Some(v));
                    if step.cyclic {
                        let angle = TAU * ((v - base) as f64) / (period as f64);
                        let (s, cs) = angle.sin_cos();
                        sins.push(Some(s));
                        coss.push(Some(cs));
                    }
                }
                None => {
                    vals.push(None);
                    if step.cyclic {
                        sins.push(None);
                        coss.push(None);
                    }
                }
            }
        }
        out.push((
            base_name.clone(),
            Arc::new(Int64Array::from(vals)) as ArrayRef,
        ));
        if step.cyclic {
            out.push((
                format!("{base_name}_sin"),
                Arc::new(Float64Array::from(sins)) as ArrayRef,
            ));
            out.push((
                format!("{base_name}_cos"),
                Arc::new(Float64Array::from(coss)) as ArrayRef,
            ));
        }
    }

    let appended = append("calendar", batch, out)?;
    if step.drop_source {
        let src_idx = appended
            .schema()
            .index_of(&step.column)
            .map_err(|e| Error::Runtime(format!("calendar: {e}")))?;
        let keep: Vec<usize> = (0..appended.num_columns())
            .filter(|&i| i != src_idx)
            .collect();
        return appended
            .project(&keep)
            .map_err(|e| Error::Runtime(format!("calendar: {e}")));
    }
    Ok(appended)
}

#[cfg(test)]
mod tests {
    use arrow_array::types::{Float64Type, Int64Type};
    use arrow_array::{Date32Array, Int64Array, StringArray, TimestampMillisecondArray};

    use super::*;
    use crate::ingest::parse_rfc3339_ms;

    fn ts_batch(col_name: &str, values: &[Option<&str>]) -> RecordBatch {
        let ms: Vec<Option<i64>> = values
            .iter()
            .map(|opt| opt.map(|s| parse_rfc3339_ms(s).unwrap()))
            .collect();
        RecordBatch::try_from_iter([(
            col_name,
            Arc::new(TimestampMillisecondArray::from(ms).with_timezone("UTC")) as ArrayRef,
        )])
        .unwrap()
    }

    fn i64s(b: &RecordBatch, name: &str) -> Vec<Option<i64>> {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<Int64Type>()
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

    #[test]
    fn preprocess_calendar_check_validation() {
        let step = |column: &str, parts: Vec<CalendarPart>| CalendarStep {
            column: column.into(),
            parts,
            cyclic: false,
            drop_source: false,
        };
        assert_eq!(
            step("", vec![CalendarPart::Hour]).check("y").unwrap_err(),
            "calendar.column must not be empty"
        );
        assert_eq!(
            step("y", vec![CalendarPart::Hour]).check("y").unwrap_err(),
            "calendar.column must not be the target"
        );
        assert_eq!(
            step("ts", vec![]).check("y").unwrap_err(),
            "calendar.parts must not be empty"
        );
        assert_eq!(
            step("ts", vec![CalendarPart::Hour, CalendarPart::Hour])
                .check("y")
                .unwrap_err(),
            "calendar.parts contains duplicate value hour"
        );
        assert_eq!(
            step("ts", vec![CalendarPart::DayOfYear, CalendarPart::DayOfYear])
                .check("y")
                .unwrap_err(),
            "calendar.parts contains duplicate value day_of_year"
        );
        assert!(
            step("ts", vec![CalendarPart::Hour, CalendarPart::Weekday])
                .check("y")
                .is_ok()
        );
    }

    #[test]
    fn preprocess_calendar_crafted_timestamps_and_leap_years() {
        // Sunday 2024-01-07 23:59 -> Monday 2024-01-08 00:00, leap day 2024-02-29,
        // non-leap 2023-12-31 (doy 365), leap 2024-12-31 (doy 366),
        // century non-leap 1900-03-01 (doy 60), 400-year leap 2000-12-31 (doy 366),
        // pre-1970 1969-12-31 23:30 (Wednesday), null.
        let b = ts_batch(
            "ts",
            &[
                Some("2024-01-07T23:59:00Z"),
                Some("2024-01-08T00:00:00Z"),
                Some("2024-02-29T12:00:00Z"),
                Some("2023-12-31T06:00:00Z"),
                Some("2024-12-31T18:00:00Z"),
                Some("1900-03-01T00:00:00Z"),
                Some("2000-12-31T00:00:00Z"),
                Some("1969-12-31T23:30:00Z"),
                None,
            ],
        );
        let step = CalendarStep {
            column: "ts".into(),
            parts: vec![
                CalendarPart::Hour,
                CalendarPart::Weekday,
                CalendarPart::Day,
                CalendarPart::Month,
                CalendarPart::DayOfYear,
            ],
            cyclic: false,
            drop_source: false,
        };
        let out = apply(&step, &b).unwrap();
        let names: Vec<String> = out
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(
            names,
            [
                "ts",
                "ts_hour",
                "ts_weekday",
                "ts_day",
                "ts_month",
                "ts_day_of_year"
            ]
        );
        assert_eq!(
            i64s(&out, "ts_hour"),
            vec![
                Some(23),
                Some(0),
                Some(12),
                Some(6),
                Some(18),
                Some(0),
                Some(0),
                Some(23),
                None
            ]
        );
        assert_eq!(
            i64s(&out, "ts_weekday"),
            vec![
                Some(6),
                Some(0),
                Some(3),
                Some(6),
                Some(1),
                Some(3),
                Some(6),
                Some(2),
                None
            ]
        );
        assert_eq!(
            i64s(&out, "ts_day"),
            vec![
                Some(7),
                Some(8),
                Some(29),
                Some(31),
                Some(31),
                Some(1),
                Some(31),
                Some(31),
                None
            ]
        );
        assert_eq!(
            i64s(&out, "ts_month"),
            vec![
                Some(1),
                Some(1),
                Some(2),
                Some(12),
                Some(12),
                Some(3),
                Some(12),
                Some(12),
                None
            ]
        );
        assert_eq!(
            i64s(&out, "ts_day_of_year"),
            vec![
                Some(7),
                Some(8),
                Some(60),
                Some(365),
                Some(366),
                Some(60),
                Some(366),
                Some(365),
                None
            ]
        );
    }

    #[test]
    fn preprocess_calendar_cyclic_hour_wraparound_and_null() {
        let b = ts_batch(
            "ts",
            &[
                Some("2024-01-01T00:00:00Z"),
                Some("2024-01-01T12:00:00Z"),
                Some("2024-01-01T23:00:00Z"),
                None,
            ],
        );
        let step = CalendarStep {
            column: "ts".into(),
            parts: vec![CalendarPart::Hour],
            cyclic: true,
            drop_source: true,
        };
        let out = apply(&step, &b).unwrap();
        let names: Vec<String> = out
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["ts_hour", "ts_hour_sin", "ts_hour_cos"]);

        let sins = f64s(&out, "ts_hour_sin");
        let coss = f64s(&out, "ts_hour_cos");
        // hour 0 -> (sin 0, cos 1)
        assert!((sins[0].unwrap() - 0.0).abs() < 1e-12);
        assert!((coss[0].unwrap() - 1.0).abs() < 1e-12);
        // hour 23 -> sin/cos(2π * 23 / 24)
        let angle_23 = TAU * 23.0 / 24.0;
        assert!((sins[2].unwrap() - angle_23.sin()).abs() < 1e-12);
        assert!((coss[2].unwrap() - angle_23.cos()).abs() < 1e-12);
        // null -> null in all derived columns
        assert_eq!(i64s(&out, "ts_hour")[3], None);
        assert_eq!(sins[3], None);
        assert_eq!(coss[3], None);

        // Euclidean distance(23, 0) < distance(0, 12)
        let dist = |i: usize, j: usize| {
            let ds = sins[i].unwrap() - sins[j].unwrap();
            let dc = coss[i].unwrap() - coss[j].unwrap();
            ds.hypot(dc)
        };
        assert!(dist(2, 0) < dist(0, 1));
    }

    #[test]
    fn preprocess_calendar_date32_and_runtime_errors() {
        // Date32 supports weekday/day/month/day_of_year, rejects hour.
        let date_batch = RecordBatch::try_from_iter([(
            "d",
            Arc::new(Date32Array::from(vec![Some(0), Some(19782), None])) as ArrayRef,
        )])
        .unwrap();
        let ok = apply(
            &CalendarStep {
                column: "d".into(),
                parts: vec![CalendarPart::Weekday, CalendarPart::DayOfYear],
                cyclic: false,
                drop_source: false,
            },
            &date_batch,
        )
        .unwrap();
        assert_eq!(i64s(&ok, "d_weekday"), vec![Some(3), Some(3), None]);
        assert_eq!(i64s(&ok, "d_day_of_year"), vec![Some(1), Some(60), None]);

        let err = apply(
            &CalendarStep {
                column: "d".into(),
                parts: vec![CalendarPart::Hour],
                cyclic: false,
                drop_source: false,
            },
            &date_batch,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "runtime error: calendar: hour needs a timestamp column, 'd' is date"
        );

        // Unsupported type.
        let bad_type = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vec!["2024-01-01"])) as ArrayRef,
        )])
        .unwrap();
        let err = apply(
            &CalendarStep {
                column: "s".into(),
                parts: vec![CalendarPart::Month],
                cyclic: false,
                drop_source: false,
            },
            &bad_type,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "runtime error: calendar: column 's' has unsupported type Utf8"
        );

        // Name collision.
        let clash = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_704_067_200_000]).with_timezone("UTC"),
                ) as ArrayRef,
            ),
            ("ts_hour", Arc::new(Int64Array::from(vec![0])) as _),
        ])
        .unwrap();
        let err = apply(
            &CalendarStep {
                column: "ts".into(),
                parts: vec![CalendarPart::Hour],
                cyclic: false,
                drop_source: false,
            },
            &clash,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "runtime error: calendar: output column 'ts_hour' already exists"
        );
    }
}
