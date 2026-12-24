//! Cron expressions of `triggers.schedule` (ADR-0015 D5). Times are UTC.

/// Search limit of [`Cron::next_after`]: 29 February across a skipped leap year (2096 to 2104).
const MAX_DAYS: u64 = 9 * 366;

/// A parsed cron expression: one bit per allowed value of each field.
#[derive(Debug)]
pub(crate) struct Cron {
    minutes: u64,
    hours: u64,
    days: u64,
    months: u64,
    /// Sunday is bit 0.
    weekdays: u64,
    /// Both day fields are restricted: a day matching either one is a match.
    either_day: bool,
}

impl Cron {
    /// Parses five fields (or `@hourly`, `@daily`, `@weekly`); an expression that never occurs is
    /// an error.
    pub(crate) fn parse(expr: &str) -> Result<Self, String> {
        let expanded = match expr.trim() {
            "@hourly" => "0 * * * *",
            "@daily" => "0 0 * * *",
            "@weekly" => "0 0 * * 0",
            e if e.starts_with('@') => {
                return Err("unknown alias: use @hourly, @daily or @weekly".to_owned());
            }
            e => e,
        };
        let fields: Vec<&str> = expanded.split_ascii_whitespace().collect();
        let [minute, hour, day, month, weekday] = fields[..] else {
            return Err(format!(
                "expected 5 fields (minute hour day month weekday), found {}",
                fields.len()
            ));
        };
        let weekdays = field(weekday, "day of week", 0, 7)?;
        let cron = Self {
            minutes: field(minute, "minute", 0, 59)?,
            hours: field(hour, "hour", 0, 23)?,
            days: field(day, "day of month", 1, 31)?,
            months: field(month, "month", 1, 12)?,
            weekdays: (weekdays | (weekdays >> 7)) & 0x7f,
            either_day: day != "*" && weekday != "*",
        };
        match cron.next_after(0) {
            Some(_) => Ok(cron),
            None => Err("never occurs".to_owned()),
        }
    }

    /// The first occurrence strictly after `unix_secs`, on a whole minute.
    pub(crate) fn next_after(&self, unix_secs: u64) -> Option<u64> {
        let start = (unix_secs / 60).checked_add(1)?.checked_mul(60)?;
        let first_day = start / 86_400;
        for day in first_day..=first_day + MAX_DAYS {
            if !self.matches_day(day) {
                continue;
            }
            let from = if day == first_day {
                start % 86_400 / 60
            } else {
                0
            };
            if let Some(m) =
                (from..1440).find(|m| has(self.hours, m / 60) && has(self.minutes, m % 60))
            {
                return day.checked_mul(86_400)?.checked_add(m * 60);
            }
        }
        None
    }

    /// Whether `day` (days since 1970-01-01) is allowed by the day and month fields.
    fn matches_day(&self, day: u64) -> bool {
        let (month, dom) = month_and_day(day);
        // 1970-01-01 was a Thursday.
        let weekday = has(self.weekdays, (day + 4) % 7);
        let dom = has(self.days, dom);
        has(self.months, month)
            && if self.either_day {
                dom || weekday
            } else {
                // the unrestricted one has every bit set
                dom && weekday
            }
    }
}

fn has(set: u64, value: u64) -> bool {
    set & (1 << value) != 0
}

/// Month and day of month of a day since 1970-01-01 (Howard Hinnant's `civil_from_days`).
fn month_and_day(days: u64) -> (u64, u64) {
    let doe = (days + 719_468) % 146_097; // day of the 400-year era
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // from 1 March
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (month, doy - (153 * mp + 2) / 5 + 1)
}

/// One field: a list of `*`, `n` or `a-b`, each with an optional `/step`, as a bit set.
fn field(text: &str, name: &str, min: u64, max: u64) -> Result<u64, String> {
    let number = |s: &str| {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!(
                "{name}: invalid value `{s}` (numbers only, names such as MON or JAN are not supported)"
            ));
        }
        match s.parse() {
            Ok(n) if (min..=max).contains(&n) => Ok(n),
            _ => Err(format!("{name}: `{s}` is out of range {min}-{max}")),
        }
    };
    let mut set = 0;
    for item in text.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((r, s)) => (r, Some(s)),
            None => (item, None),
        };
        let (from, to) = if range == "*" {
            (min, max)
        } else if let Some((a, b)) = range.split_once('-') {
            (number(a)?, number(b)?)
        } else {
            let from = number(range)?;
            // `a/n` runs from `a` to the end of the field
            (from, if step.is_some() { max } else { from })
        };
        if from > to {
            return Err(format!("{name}: inverted range `{range}`"));
        }
        let step = match step {
            None => 1,
            Some(s) => match s.parse::<usize>() {
                Ok(n) if n > 0 && s.bytes().all(|b| b.is_ascii_digit()) => n,
                _ => return Err(format!("{name}: invalid step `{s}` (a number from 1)")),
            },
        };
        set = (from..=to).step_by(step).fold(set, |set, v| set | 1 << v);
    }
    Ok(set)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unix seconds of a UTC date and time.
    fn at(year: u64, month: u64, day: u64, hour: u64, minute: u64) -> u64 {
        let leap =
            |y: u64| y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400));
        let lengths = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        let days = (1970..year).map(|y| 365 + u64::from(leap(y))).sum::<u64>()
            + lengths[..month as usize - 1].iter().sum::<u64>()
            + u64::from(month > 2 && leap(year))
            + day
            - 1;
        days * 86_400 + hour * 3600 + minute * 60
    }

    /// Asserts the occurrences of `expr` that follow `from`, in order.
    fn fires(expr: &str, from: u64, expected: &[u64]) {
        let cron = Cron::parse(expr).unwrap();
        let mut now = from;
        for want in expected {
            now = cron.next_after(now).unwrap();
            assert_eq!(now, *want, "{expr}");
        }
    }

    #[test]
    fn calendar_matches_a_day_by_day_count() {
        let (mut days, lengths) = (0, [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]);
        for y in 1970..2500u64 {
            let leap = y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400));
            for (m, len) in (1..).zip(lengths) {
                for d in 1..=len + u64::from(m == 2 && leap) {
                    assert_eq!(month_and_day(days), (m, d), "{y}-{m}-{d}");
                    days += 1;
                }
            }
        }
    }

    #[test]
    fn strictly_after_and_on_a_whole_minute() {
        let noon = at(2026, 12, 24, 12, 0);
        fires("* * * * *", noon, &[noon + 60, noon + 120]);
        fires("* * * * *", noon + 59, &[noon + 60]);
        fires("0 12 * * *", noon, &[at(2026, 12, 25, 12, 0)]);
        fires("0 12 * * *", noon - 1, &[noon]);
    }

    #[test]
    fn steps_lists_and_ranges() {
        let day = at(2026, 1, 1, 0, 0);
        let h = |h: u64, m: u64| day + h * 3600 + m * 60;
        fires(
            "*/15 * * * *",
            day,
            &[h(0, 15), h(0, 30), h(0, 45), h(1, 0)],
        );
        fires("1-10/4 * * * *", day, &[h(0, 1), h(0, 5), h(0, 9), h(1, 1)]);
        fires("50/5 3 * * *", day, &[h(3, 50), h(3, 55), h(27, 50)]);
        fires(
            "5,7-8 1,3 * * *",
            day,
            &[h(1, 5), h(1, 7), h(1, 8), h(3, 5)],
        );
        fires("@hourly", day, &[h(1, 0)]);
        fires("@daily", day, &[h(24, 0)]);
        // 2026-01-04 is a Sunday
        fires("@weekly", day, &[at(2026, 1, 4, 0, 0)]);
    }

    #[test]
    fn month_ends_and_leap_years() {
        fires(
            "0 0 31 * *",
            at(2026, 1, 31, 0, 0),
            &[at(2026, 3, 31, 0, 0), at(2026, 5, 31, 0, 0)],
        );
        fires(
            "59 23 31 12 *",
            at(2026, 1, 1, 0, 0),
            &[at(2026, 12, 31, 23, 59), at(2027, 12, 31, 23, 59)],
        );
        fires(
            "0 0 29 2 *",
            at(2026, 1, 1, 0, 0),
            &[at(2028, 2, 29, 0, 0), at(2032, 2, 29, 0, 0)],
        );
        // 2100 is not a leap year
        fires(
            "0 0 29 2 *",
            at(2096, 2, 29, 0, 0),
            &[at(2104, 2, 29, 0, 0)],
        );
    }

    #[test]
    fn sunday_is_both_0_and_7() {
        let thursday = at(2026, 12, 24, 0, 0);
        for expr in ["0 0 * * 0", "0 0 * * 7"] {
            fires(expr, thursday, &[at(2026, 12, 27, 0, 0)]);
        }
        fires(
            "0 0 * * 6-7",
            thursday,
            &[at(2026, 12, 26, 0, 0), at(2026, 12, 27, 0, 0)],
        );
    }

    #[test]
    fn two_restricted_day_fields_match_either() {
        let thursday = at(2026, 12, 24, 0, 0);
        fires(
            "0 0 26 * 1",
            thursday,
            &[at(2026, 12, 26, 0, 0), at(2026, 12, 28, 0, 0)],
        );
        fires("0 0 26 * *", thursday, &[at(2026, 12, 26, 0, 0)]);
        fires("0 0 * * 1", thursday, &[at(2026, 12, 28, 0, 0)]);
        // the month still applies to both
        fires("0 0 30 2 1", thursday, &[at(2027, 2, 1, 0, 0)]);
    }

    #[test]
    fn invalid_expressions() {
        for (expr, message) in [
            ("*/0 * * * *", "invalid step `0`"),
            ("*/x * * * *", "invalid step `x`"),
            ("5-1 * * * *", "inverted range `5-1`"),
            ("60 * * * *", "out of range 0-59"),
            ("* 24 * * *", "out of range 0-23"),
            ("* * 0 * *", "out of range 1-31"),
            ("* * * 13 *", "out of range 1-12"),
            ("* * * * 8", "out of range 0-7"),
            ("* * * * MON", "invalid value `MON`"),
            ("* * * JAN *", "invalid value `JAN`"),
            ("+5 * * * *", "invalid value `+5`"),
            ("1,,2 * * * *", "invalid value ``"),
            ("* * * *", "found 4"),
            ("0 * * * * *", "found 6"),
            ("", "found 0"),
            ("@midnight", "unknown alias"),
            ("0 0 30 2 *", "never occurs"),
            ("0 0 31 4 *", "never occurs"),
        ] {
            let e = Cron::parse(expr).unwrap_err();
            assert!(e.contains(message), "{expr}: {e}");
        }
    }
}
