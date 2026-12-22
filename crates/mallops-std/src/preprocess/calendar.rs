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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct CalendarStep {
    /// Timestamp or date column, read as UTC.
    pub(crate) column: String,
    /// Components to extract, one new column each.
    pub(crate) parts: Vec<CalendarPart>,
    /// Also add sine and cosine encodings of each component.
    #[serde(default)]
    pub(crate) cyclic: bool,
    /// Remove the source column afterwards.
    #[serde(default)]
    pub(crate) drop_source: bool,
}

/// Component extracted by a `calendar` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

fn is_leap_year(year: i64) -> bool {
    (year.rem_euclid(4) == 0 && year.rem_euclid(100) != 0) || year.rem_euclid(400) == 0
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 => 28 + i64::from(is_leap_year(year)),
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Value, base and period of `part` for `days` since `1970-01-01` and the hour of day
/// (proleptic Gregorian, Howard Hinnant's `civil_from_days`).
fn part(days: i64, hour: i64, part: CalendarPart) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // 0-based, counted from March 1st
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    match part {
        CalendarPart::Hour => (hour, 0, 24),
        // 1970-01-01 (day 0) was Thursday -> index 3 when Monday = 0.
        CalendarPart::Weekday => ((days + 3).rem_euclid(7), 0, 7),
        CalendarPart::Day => (day, 1, days_in_month(year, month)),
        CalendarPart::Month => (month, 1, 12),
        CalendarPart::DayOfYear => (
            if mp < 10 {
                doy + 60 + i64::from(is_leap_year(year))
            } else {
                doy - 305
            },
            1,
            365 + i64::from(is_leap_year(year)),
        ),
    }
}

/// Applies `step` to `batch`, appending the derived columns in `parts` order and optionally
/// dropping the source column.
pub(super) fn apply(step: &CalendarStep, batch: &RecordBatch) -> Result<RecordBatch, Error> {
    let src_idx = batch
        .schema()
        .index_of(&step.column)
        .map_err(|_| Error::Runtime(format!("calendar: missing column '{}'", step.column)))?;
    let src = batch.column(src_idx);

    // (days since epoch, hour of day) per row.
    let rows: Vec<Option<(i64, i64)>> = match src.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if &**tz == "UTC" => src
            .as_primitive::<TimestampMillisecondType>()
            .iter()
            .map(|opt| {
                opt.map(|ms| {
                    (
                        ms.div_euclid(MS_PER_DAY),
                        ms.rem_euclid(MS_PER_DAY).div_euclid(MS_PER_HOUR),
                    )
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
                .map(|opt| opt.map(|d| (i64::from(d), 0)))
                .collect()
        }
        dt => {
            return Err(Error::Runtime(format!(
                "calendar: column '{}' has unsupported type {dt:?}",
                step.column
            )));
        }
    };

    let mut out: Vec<(String, ArrayRef)> = Vec::new();
    for &p in &step.parts {
        let name = format!("{}_{}", step.column, p.name());
        let cyc: Vec<Option<(i64, i64, i64)>> = rows
            .iter()
            .map(|r| r.map(|(days, hour)| part(days, hour, p)))
            .collect();
        out.push((
            name.clone(),
            Arc::new(Int64Array::from_iter(
                cyc.iter().map(|c| c.map(|(v, ..)| v)),
            )),
        ));
        if step.cyclic {
            // Values are <= 366, so the `as f64` casts are exact.
            let angle =
                |(v, base, period): (i64, i64, i64)| TAU * (v - base) as f64 / period as f64;
            let sin = Float64Array::from_iter(cyc.iter().map(|c| c.map(|c| angle(c).sin())));
            let cos = Float64Array::from_iter(cyc.iter().map(|c| c.map(|c| angle(c).cos())));
            out.push((format!("{name}_sin"), Arc::new(sin)));
            out.push((format!("{name}_cos"), Arc::new(cos)));
        }
    }

    let mut appended = append("calendar", batch, out)?;
    if step.drop_source {
        // `append` only adds columns at the end, so the source keeps its index.
        appended.remove_column(src_idx);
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

    fn step(column: &str, parts: Vec<CalendarPart>) -> CalendarStep {
        CalendarStep {
            column: column.into(),
            parts,
            cyclic: false,
            drop_source: false,
        }
    }

    #[test]
    fn preprocess_calendar_check_validation() {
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
        // (timestamp, [hour, weekday, day, month, day_of_year]):
        // Sunday 2024-01-07 23:59 -> Monday 2024-01-08 00:00, leap day 2024-02-29,
        // non-leap 2023-12-31 (doy 365), leap 2024-12-31 (doy 366),
        // century non-leap 1900-03-01 (doy 60), 400-year leap 2000-12-31 (doy 366),
        // pre-1970 1969-12-31 23:30 (Wednesday).
        let table = [
            ("2024-01-07T23:59:00Z", [23, 6, 7, 1, 7]),
            ("2024-01-08T00:00:00Z", [0, 0, 8, 1, 8]),
            ("2024-02-29T12:00:00Z", [12, 3, 29, 2, 60]),
            ("2023-12-31T06:00:00Z", [6, 6, 31, 12, 365]),
            ("2024-12-31T18:00:00Z", [18, 1, 31, 12, 366]),
            ("1900-03-01T00:00:00Z", [0, 3, 1, 3, 60]),
            ("2000-12-31T00:00:00Z", [0, 6, 31, 12, 366]),
            ("1969-12-31T23:30:00Z", [23, 2, 31, 12, 365]),
        ];
        let mut values: Vec<Option<&str>> = table.iter().map(|(ts, _)| Some(*ts)).collect();
        values.push(None);
        let parts = [
            CalendarPart::Hour,
            CalendarPart::Weekday,
            CalendarPart::Day,
            CalendarPart::Month,
            CalendarPart::DayOfYear,
        ];
        let out = apply(&step("ts", parts.to_vec()), &ts_batch("ts", &values)).unwrap();
        assert_eq!(
            out.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
            [
                "ts",
                "ts_hour",
                "ts_weekday",
                "ts_day",
                "ts_month",
                "ts_day_of_year"
            ]
        );
        for (k, part) in parts.iter().enumerate() {
            let mut want: Vec<Option<i64>> = table.iter().map(|(_, v)| Some(v[k])).collect();
            want.push(None);
            assert_eq!(i64s(&out, &format!("ts_{}", part.name())), want, "{part:?}");
        }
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
        let mut s = step("ts", vec![CalendarPart::Hour]);
        s.cyclic = true;
        s.drop_source = true;
        let out = apply(&s, &b).unwrap();
        assert_eq!(
            out.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
            ["ts_hour", "ts_hour_sin", "ts_hour_cos"]
        );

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
    fn preprocess_calendar_cyclic_natural_periods() {
        // (timestamp, part, value - base, period): the period follows the calendar.
        let table = [
            ("2024-01-31T00:00:00Z", CalendarPart::Day, 30.0, 31.0),
            ("2024-04-30T00:00:00Z", CalendarPart::Day, 29.0, 30.0),
            ("2024-02-29T00:00:00Z", CalendarPart::Day, 28.0, 29.0),
            ("2023-02-28T00:00:00Z", CalendarPart::Day, 27.0, 28.0),
            (
                "2024-12-31T00:00:00Z",
                CalendarPart::DayOfYear,
                365.0,
                366.0,
            ),
            (
                "2023-12-31T00:00:00Z",
                CalendarPart::DayOfYear,
                364.0,
                365.0,
            ),
            ("2024-01-07T00:00:00Z", CalendarPart::Weekday, 6.0, 7.0),
            ("2024-12-01T00:00:00Z", CalendarPart::Month, 11.0, 12.0),
        ];
        for (ts, part, num, den) in table {
            let mut s = step("ts", vec![part]);
            s.cyclic = true;
            let out = apply(&s, &ts_batch("ts", &[Some(ts)])).unwrap();
            let angle = TAU * num / den;
            let sin = f64s(&out, &format!("ts_{}_sin", part.name()))[0].unwrap();
            let cos = f64s(&out, &format!("ts_{}_cos", part.name()))[0].unwrap();
            assert!((sin - angle.sin()).abs() < 1e-12, "{ts} {part:?}");
            assert!((cos - angle.cos()).abs() < 1e-12, "{ts} {part:?}");
        }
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
            &step("d", vec![CalendarPart::Weekday, CalendarPart::DayOfYear]),
            &date_batch,
        )
        .unwrap();
        assert_eq!(i64s(&ok, "d_weekday"), vec![Some(3), Some(3), None]);
        assert_eq!(i64s(&ok, "d_day_of_year"), vec![Some(1), Some(60), None]);

        let err = apply(&step("d", vec![CalendarPart::Hour]), &date_batch).unwrap_err();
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
        let err = apply(&step("s", vec![CalendarPart::Month]), &bad_type).unwrap_err();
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
        let err = apply(&step("ts", vec![CalendarPart::Hour]), &clash).unwrap_err();
        assert_eq!(
            err.to_string(),
            "runtime error: calendar: output column 'ts_hour' already exists"
        );
    }
}
