//! `std/monitor.drift`: batch drift of a `current` dataset against a `reference` one (FR-MON-3),
//! per column, with PSI, two-sample KS or chi².
//!
//! Bins and categories come from `reference` only. The `drift` output holds `metrics.json` (flat,
//! numbers only) and `drift.json`; neither contains data values. Both datasets are read in memory.

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_cast::cast;
use arrow_schema::DataType;
use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CancelToken, Context, DraftPayload,
    Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, Stage, ValidationError,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::stats;
use crate::ingest::{DATA_FILE, blocking, parse_config, read_parquet_batch};

const REFERENCE: &str = "reference";
const CURRENT: &str = "current";
const DRIFT: &str = "drift";
const MAX_BINS: usize = 1000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
enum Numeric {
    #[default]
    Psi,
    Ks,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
enum Categorical {
    #[default]
    Psi,
    Chi2,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
enum OnAlert {
    #[default]
    Continue,
    Fail,
    Skip,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
struct Thresholds {
    /// PSI: warn from this value. KS / chi²: warn when the p-value is below it.
    #[cfg_attr(feature = "schema", schemars(range(min = 0.0)))]
    warn: f64,
    /// PSI: alert from this value. KS / chi²: alert when the p-value is below it.
    #[cfg_attr(feature = "schema", schemars(range(min = 0.0)))]
    alert: f64,
}

const PSI_DEFAULTS: Thresholds = Thresholds {
    warn: 0.1,
    alert: 0.25,
};
const P_DEFAULTS: Thresholds = Thresholds {
    warn: 0.05,
    alert: 0.01,
};

const fn default_bins() -> usize {
    10
}

/// Validated `with:` configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
// `with:` may also be `null`.
#[cfg_attr(feature = "schema", schemars(extend("type" = ["object", "null"])))]
struct Config {
    /// Columns to compare; defaults to every column present in both datasets.
    columns: Option<Vec<String>>,
    /// Method for numeric, date and timestamp columns.
    #[serde(default)]
    numeric: Numeric,
    /// Method for string and boolean columns.
    #[serde(default)]
    categorical: Categorical,
    /// Number of quantile bins of a numeric column (PSI).
    #[serde(default = "default_bins")]
    #[cfg_attr(feature = "schema", schemars(range(min = 2, max = 1000)))]
    bins: usize,
    /// Warn and alert levels; the defaults depend on the method.
    thresholds: Option<Thresholds>,
    /// What an alert does: `continue`, `fail` the run, or `skip` the downstream nodes.
    #[serde(default)]
    on_alert: OnAlert,
}

impl Config {
    fn parse(config: &Value) -> Result<Self, Error> {
        let empty = json!({});
        let cfg: Self = parse_config(if config.is_null() { &empty } else { config })?;
        let err = |m: &str| Err(Error::Config(m.into()));
        if let Some(c) = &cfg.columns
            && (c.is_empty() || c.iter().collect::<BTreeSet<_>>().len() != c.len())
        {
            return err("`columns` must be a non-empty list without repeats");
        }
        if !(2..=MAX_BINS).contains(&cfg.bins) {
            return err("`bins` must be between 2 and 1000");
        }
        if let Some(t) = cfg.thresholds {
            let p_values = (
                cfg.numeric == Numeric::Ks,
                cfg.categorical == Categorical::Chi2,
            );
            if p_values.0 != p_values.1 {
                return err("`thresholds` cannot serve both PSI values and p-values: \
                     use `psi` for both `numeric` and `categorical`, or `ks` with `chi2`, \
                     or drop `thresholds`");
            }
            let ordered = if p_values.0 {
                0.0 <= t.alert && t.alert <= t.warn && t.warn <= 1.0
            } else {
                0.0 <= t.warn && t.warn <= t.alert && t.alert.is_finite()
            };
            if !ordered {
                return err("`thresholds` need `0 <= warn <= alert` for `psi`, \
                     and `0 <= alert <= warn <= 1` for `ks` / `chi2` p-values");
            }
        }
        Ok(cfg)
    }
}

/// Ordered from best to worst; the discriminant is the `status` metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Level {
    Ok,
    Warn,
    Alert,
}

/// Result of one column, as serialized in `drift.json`.
#[derive(Debug, Serialize)]
struct Column {
    method: &'static str,
    statistic: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    p_value: Option<f64>,
    status: Level,
}

impl Column {
    fn psi(cfg: &Config, reference: &[u64], current: &[u64]) -> Self {
        let statistic = stats::psi(reference, current);
        let t = cfg.thresholds.unwrap_or(PSI_DEFAULTS);
        let status = if statistic >= t.alert {
            Level::Alert
        } else if statistic >= t.warn {
            Level::Warn
        } else {
            Level::Ok
        };
        Self {
            method: "psi",
            statistic,
            p_value: None,
            status,
        }
    }

    fn test(cfg: &Config, method: &'static str, statistic: f64, p: f64) -> Self {
        let t = cfg.thresholds.unwrap_or(P_DEFAULTS);
        let status = if p < t.alert {
            Level::Alert
        } else if p < t.warn {
            Level::Warn
        } else {
            Level::Ok
        };
        Self {
            method,
            statistic,
            p_value: Some(p),
            status,
        }
    }
}

/// Values of a column; nulls and NaN are `None`.
enum Values {
    Num(Vec<Option<f64>>),
    Cat(Vec<Option<String>>),
}

fn values(a: &ArrayRef, path: &str) -> Result<Values, Error> {
    let bad = || {
        Error::Validation(vec![ValidationError::new(
            path,
            format!("unsupported column type {}", a.data_type()),
        )])
    };
    let dt = a.data_type();
    if dt.is_numeric() || matches!(dt, DataType::Date32 | DataType::Timestamp(..)) {
        // ponytail: compared as f64, integers above 2^53 lose precision.
        let ints;
        let a = if dt.is_temporal() {
            ints = cast(a, &DataType::Int64).map_err(|_| bad())?;
            &ints
        } else {
            a
        };
        let a = cast(a, &DataType::Float64).map_err(|_| bad())?;
        let a = a.as_primitive::<Float64Type>();
        Ok(Values::Num(
            // `+ 0.0` turns `-0.0` into `0.0`, so both are one value.
            a.iter()
                .map(|v| v.filter(|x| !x.is_nan()).map(|x| x + 0.0))
                .collect(),
        ))
    } else if matches!(dt, DataType::Boolean | DataType::Utf8 | DataType::LargeUtf8) {
        let a = cast(a, &DataType::Utf8).map_err(|_| bad())?;
        let a = a.as_string::<i32>();
        Ok(Values::Cat(
            a.iter().map(|v| v.map(str::to_owned)).collect(),
        ))
    } else {
        Err(bad())
    }
}

/// How the non-null values of a numeric column are binned, from the sorted reference.
enum Bins {
    /// At most `bins` distinct values: one bin each, plus one for any other value.
    Discrete(Vec<f64>),
    /// Quantile upper edges: `(-inf, e1], (e1, e2], …, (ek, inf)`.
    Quantile(Vec<f64>),
}

impl Bins {
    fn new(sorted: &[f64], bins: usize) -> Self {
        let mut distinct = sorted.to_vec();
        distinct.dedup();
        if distinct.len() <= bins {
            return Self::Discrete(distinct);
        }
        let n = sorted.len();
        let mut edges: Vec<f64> = (1..bins)
            .map(|i| sorted[(i * n).div_ceil(bins) - 1])
            .collect();
        edges.dedup();
        Self::Quantile(edges)
    }

    /// Counts per bin, with a last bin for the missing values.
    fn count(&self, values: &[Option<f64>]) -> Vec<u64> {
        let len = match self {
            Self::Discrete(d) => d.len() + 1,
            Self::Quantile(e) => e.len() + 1,
        };
        let mut counts = vec![0; len + 1];
        for v in values {
            let i = v.map_or(len, |x| match self {
                Self::Discrete(d) => d.binary_search_by(|y| y.total_cmp(&x)).unwrap_or(d.len()),
                Self::Quantile(e) => e.partition_point(|&edge| edge < x),
            });
            counts[i] += 1;
        }
        counts
    }
}

fn sorted(values: &[Option<f64>]) -> Vec<f64> {
    let mut v: Vec<f64> = values.iter().flatten().copied().collect();
    v.sort_unstable_by(f64::total_cmp);
    v
}

fn numeric(cfg: &Config, reference: &[Option<f64>], current: &[Option<f64>]) -> Column {
    let a = sorted(reference);
    match cfg.numeric {
        Numeric::Psi => {
            let bins = Bins::new(&a, cfg.bins);
            Column::psi(cfg, &bins.count(reference), &bins.count(current))
        }
        Numeric::Ks => {
            let b = sorted(current);
            let d = stats::ks_statistic(&a, &b);
            Column::test(cfg, "ks", d, stats::ks_p_value(d, a.len(), b.len()))
        }
    }
}

fn categorical(cfg: &Config, reference: &[Option<String>], current: &[Option<String>]) -> Column {
    // Reference categories, then "other" (new in `current`), then missing.
    let cats: BTreeMap<&str, usize> = reference
        .iter()
        .flatten()
        .map(String::as_str)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .zip(0..)
        .collect();
    let count = |values: &[Option<String>]| {
        let mut counts = vec![0_u64; cats.len() + 2];
        for v in values {
            let i = v.as_deref().map_or(cats.len() + 1, |s| {
                cats.get(s).copied().unwrap_or(cats.len())
            });
            counts[i] += 1;
        }
        counts
    };
    let (r, c) = (count(reference), count(current));
    match cfg.categorical {
        Categorical::Psi => Column::psi(cfg, &r, &c),
        Categorical::Chi2 => {
            let (stat, p) = stats::chi2(&r, &c);
            Column::test(cfg, "chi2", stat, p)
        }
    }
}

fn invalid(path: impl Into<String>, message: impl Into<String>) -> Error {
    Error::Validation(vec![ValidationError::new(path, message)])
}

/// Statistics of every compared column, by name.
fn compare(
    cfg: &Config,
    reference: &RecordBatch,
    current: &RecordBatch,
    cancel: &CancelToken,
) -> Result<BTreeMap<String, Column>, Error> {
    for (port, batch) in [(REFERENCE, reference), (CURRENT, current)] {
        if batch.num_rows() == 0 {
            return Err(invalid(port, "dataset has no rows"));
        }
    }
    let names: Vec<String> = match &cfg.columns {
        Some(c) => c.clone(),
        None => reference
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| current.column_by_name(n).is_some())
            .collect(),
    };
    if names.is_empty() {
        return Err(invalid("columns", "the datasets have no column in common"));
    }
    let mut out = BTreeMap::new();
    for name in names {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let path = format!("columns.{name}");
        let get = |port: &str, batch: &RecordBatch| {
            batch
                .column_by_name(&name)
                .cloned()
                .ok_or_else(|| invalid(&path, format!("column missing in `{port}`")))
        };
        let (r, c) = (get(REFERENCE, reference)?, get(CURRENT, current)?);
        let (rt, ct) = (r.data_type(), c.data_type());
        // Dates and timestamps are compared as raw numbers: the type and unit must match.
        if (rt.is_temporal() || ct.is_temporal()) && rt != ct {
            return Err(invalid(
                path,
                format!("type {rt} in `reference`, {ct} in `current`"),
            ));
        }
        let column = match (values(&r, &path)?, values(&c, &path)?) {
            (Values::Num(r), Values::Num(c)) => numeric(cfg, &r, &c),
            (Values::Cat(r), Values::Cat(c)) => categorical(cfg, &r, &c),
            _ => {
                return Err(invalid(
                    path,
                    "numeric in one dataset and categorical in the other",
                ));
            }
        };
        out.insert(name, column);
    }
    Ok(out)
}

/// The flat `metrics.json`: numbers only.
fn metrics(status: Level, columns: &BTreeMap<String, Column>) -> Map<String, Value> {
    let count = |level| columns.values().filter(|c| c.status == level).count();
    let mut m = Map::new();
    m.insert("status".into(), json!(status as u8));
    m.insert("columns_warn".into(), json!(count(Level::Warn)));
    m.insert("columns_alert".into(), json!(count(Level::Alert)));
    for (name, c) in columns {
        m.insert(format!("{name}.{}", c.method), json!(c.statistic));
        if let Some(p) = c.p_value {
            m.insert(format!("{name}.p_value"), json!(p));
        }
    }
    m
}

/// The `std/monitor.drift` block.
pub(crate) struct MonitorDrift {
    spec: BlockSpec,
}

impl MonitorDrift {
    /// Creates `std/monitor.drift`.
    ///
    /// Note: bump `BlockSpec.version` when the semantics of a statistic change.
    pub(crate) fn new() -> Self {
        let dataset = |name| Port::new(name, ArtifactKind::Dataset).with_format("parquet");
        let spec = BlockSpec::new("std/monitor.drift", "0.1.0", Stage::Monitor)
            .with_input(dataset(REFERENCE))
            .with_input(dataset(CURRENT))
            .with_output(Port::new(DRIFT, ArtifactKind::Metrics).with_format("json"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(crate::schema_of::<Config>());
        Self { spec }
    }
}

impl Block for MonitorDrift {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        Config::parse(config).map(|_| ())
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            if ctx.cancel().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let cfg = Config::parse(ctx.config())?;
            let on_alert = cfg.on_alert;
            let mut files = Vec::new();
            for port in [REFERENCE, CURRENT] {
                if ctx.cancel().is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let dir = ctx
                    .store()
                    .fetch(&inputs.get(port)?.id(), &ctx.workdir().join(port))
                    .await?;
                files.push(dir.join(DATA_FILE));
            }
            let cancel = ctx.cancel().clone();
            let columns = blocking(move || {
                let reference = read_parquet_batch(&files[0], &cancel)?;
                let current = read_parquet_batch(&files[1], &cancel)?;
                compare(&cfg, &reference, &current, &cancel)
            })
            .await?;
            let status = columns
                .values()
                .map(|c| c.status)
                .max()
                .unwrap_or(Level::Ok);

            let dir = ctx.workdir().join(DRIFT);
            let write = |file: &str, doc: Value| {
                let path = dir.join(file);
                std::fs::write(&path, doc.to_string())
                    .map_err(|e| Error::Runtime(format!("{}: {e}", path.display())))
            };
            std::fs::create_dir_all(&dir)
                .map_err(|e| Error::Runtime(format!("{}: {e}", dir.display())))?;
            write("metrics.json", Value::Object(metrics(status, &columns)))?;
            write(
                "drift.json",
                json!({ "v": 1, "status": status, "columns": columns }),
            )?;
            let manifest = Manifest::new(ArtifactKind::Metrics, "json")
                .with_metadata_entry("status", json!(status));
            let outputs = OutputDrafts::new().with(
                DRIFT,
                OutputDraft::new(manifest, DraftPayload::Dir(dir.clone())),
            );

            let alerts: Vec<String> = columns
                .iter()
                .filter(|(_, c)| c.status == Level::Alert)
                .map(|(name, _)| format!("drift.{name}"))
                .collect();
            match on_alert {
                _ if alerts.is_empty() => Ok(BlockOutcome::Produced(outputs)),
                OnAlert::Continue => Ok(BlockOutcome::Produced(outputs)),
                OnAlert::Fail => Err(Error::Validation(
                    alerts
                        .into_iter()
                        .map(|p| ValidationError::new(p, "drift alert"))
                        .collect(),
                )),
                OnAlert::Skip => Ok(BlockOutcome::Skipped {
                    reason: format!("drift alert: {}", alerts.join(", ")),
                    outputs,
                }),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Date32Array, Date64Array, Float64Array, Int64Array, RecordBatchIterator,
        StringArray, TimestampMillisecondArray, TimestampSecondArray,
    };
    use mallops_core::{
        ArtifactStore, BlockRegistry, CancelSource, MemoryStore, PipelineBuilder, RunSummary,
        Runtime, RuntimeConfig, Status,
    };

    use super::*;
    use crate::ingest::write_parquet;
    use crate::rng::SplitMix64;

    /// 1000 rows: a float around `shift`, a category (with `new` as an extra value) and a bool.
    fn sample(seed: u64, shift: f64, new: bool) -> RecordBatch {
        let mut rng = SplitMix64::new(seed);
        let age: Vec<f64> = (0..1000)
            .map(|_| 30.0 + shift + rng.gen_range(10_000) as f64 / 500.0)
            .collect();
        let cats: &[&str] = if new { &["a", "b", "new"] } else { &["a", "b"] };
        let plan: Vec<&str> = (0..1000).map(|_| cats[rng.gen_range(cats.len())]).collect();
        let flag: Vec<bool> = (0..1000).map(|_| rng.gen_range(2) == 0).collect();
        RecordBatch::try_from_iter([
            ("age", Arc::new(Float64Array::from(age)) as ArrayRef),
            ("plan", Arc::new(StringArray::from(plan)) as _),
            ("flag", Arc::new(BooleanArray::from(flag)) as _),
        ])
        .unwrap()
    }

    fn one(name: &str, a: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([(name, a)]).unwrap()
    }

    fn run(
        r: &RecordBatch,
        c: &RecordBatch,
        cfg: Value,
    ) -> Result<BTreeMap<String, Column>, Error> {
        compare(
            &Config::parse(&cfg).unwrap(),
            r,
            c,
            &CancelSource::new().token(),
        )
    }

    #[test]
    fn same_distribution_is_ok_and_shifted_columns_alert() {
        let reference = sample(1, 0.0, false);
        for cfg in [json!({}), json!({"numeric": "ks", "categorical": "chi2"})] {
            let same = run(&reference, &sample(2, 0.0, false), cfg.clone()).unwrap();
            assert!(same.values().all(|c| c.status == Level::Ok), "{same:?}");
            let moved = run(&reference, &sample(2, 8.0, true), cfg).unwrap();
            assert_eq!(moved["age"].status, Level::Alert, "{moved:?}");
            assert_eq!(moved["plan"].status, Level::Alert, "{moved:?}");
            assert_eq!(moved["flag"].status, Level::Ok, "{moved:?}");
        }
    }

    #[test]
    fn missing_values_discrete_numbers_and_temporal_columns() {
        let floats = |v: Vec<Option<f64>>| one("x", Arc::new(Float64Array::from(v)) as ArrayRef);
        // more nulls / NaN is drift for PSI
        let r = floats((0..100).map(|i| Some(f64::from(i))).collect());
        let c = floats(
            (0..100)
                .map(|i| match i % 4 {
                    0 => None,
                    1 => Some(f64::NAN),
                    _ => Some(f64::from(i)),
                })
                .collect(),
        );
        assert_eq!(run(&r, &c, json!({})).unwrap()["x"].status, Level::Alert);
        // a constant reference detects a move on either side
        let constant = floats(vec![Some(5.0); 50]);
        for v in [3.0, 9.0] {
            let c = floats(vec![Some(v); 50]);
            let got = run(&constant, &c, json!({})).unwrap();
            assert_eq!(got["x"].status, Level::Alert, "{v}");
        }
        // -0.0 is 0.0
        let got = run(
            &floats(vec![Some(0.0); 5]),
            &floats(vec![Some(-0.0); 5]),
            json!({}),
        )
        .unwrap();
        assert_eq!(got["x"].statistic, 0.0);
        // an all-null side under KS
        let nulls = floats(vec![None; 50]);
        let got = run(&constant, &nulls, json!({"numeric": "ks"})).unwrap();
        assert_eq!((got["x"].statistic, got["x"].p_value), (1.0, Some(0.0)));
        // timestamps are compared as numbers
        let ts = |from: i64| {
            let a = TimestampMillisecondArray::from_iter_values(from..from + 100);
            one("x", Arc::new(a.with_timezone("UTC")) as ArrayRef)
        };
        let got = run(&ts(0), &ts(1000), json!({"numeric": "ks"})).unwrap();
        assert_eq!(got["x"].statistic, 1.0);
    }

    #[test]
    fn binning_comes_from_reference_only() {
        let ints = |v: Vec<i64>| one("x", Arc::new(Int64Array::from(v)) as ArrayRef);
        let r = ints((1..=100).collect());
        let c = ints((0..100).map(|i| i % 10 + 1).collect());
        let got = run(&r, &c, json!({"bins": 2})).unwrap();
        assert_eq!(got["x"].statistic, stats::psi(&[50, 50], &[100, 0]));

        let text = |v: &[&str]| one("x", Arc::new(StringArray::from(v.to_vec())) as ArrayRef);
        let got = run(
            &text(&["a", "a", "b", "b"]),
            &text(&["a", "b", "c", "d"]),
            json!({}),
        )
        .unwrap();
        // a, b, other, missing
        assert_eq!(got["x"].statistic, stats::psi(&[2, 2, 0, 0], &[1, 1, 2, 0]));
    }

    /// `(reference, current)` moved just enough to warn with the default thresholds.
    fn warn_pair() -> (RecordBatch, RecordBatch) {
        let batch = |age: Vec<i64>, a: usize| {
            let plan: Vec<&str> = (0..100).map(|i| if i < a { "a" } else { "b" }).collect();
            RecordBatch::try_from_iter([
                ("age", Arc::new(Int64Array::from(age)) as ArrayRef),
                ("plan", Arc::new(StringArray::from(plan)) as _),
            ])
            .unwrap()
        };
        (
            batch((0..100).collect(), 50),
            batch((0..50).chain(0..20).chain(50..80).collect(), 66),
        )
    }

    #[test]
    fn warn_level_for_every_method() {
        let (r, c) = warn_pair();
        for cfg in [
            json!({"bins": 2}),
            json!({"numeric": "ks", "categorical": "chi2"}),
        ] {
            let got = run(&r, &c, cfg).unwrap();
            assert!(got.values().all(|c| c.status == Level::Warn), "{got:?}");
            let m = metrics(Level::Warn, &got);
            assert_eq!((&m["status"], &m["columns_warn"]), (&json!(1), &json!(2)));
            assert_eq!(m["columns_alert"], 0);
        }
    }

    #[test]
    fn temporal_types_must_match() {
        let x = |a: ArrayRef| one("x", a);
        let date = x(Arc::new(Date32Array::from(vec![1, 2])));
        let ms = x(Arc::new(TimestampMillisecondArray::from(vec![1, 2])));
        let s = x(Arc::new(TimestampSecondArray::from(vec![1, 2])));
        let int = x(Arc::new(Int64Array::from(vec![1, 2])));
        let date64 = x(Arc::new(Date64Array::from(vec![1, 2])));
        assert!(run(&date, &date, json!({})).is_ok());
        for (r, c) in [(&date, &ms), (&ms, &s), (&int, &ms), (&date64, &date64)] {
            let got = run(r, c, json!({}));
            assert!(
                matches!(&got, Err(Error::Validation(e)) if e[0].path == "columns.x"),
                "{got:?}"
            );
        }
    }

    #[test]
    fn column_errors_carry_a_path() {
        let ints = |name| one(name, Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef);
        let text = one("x", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef);
        let path = |r: &RecordBatch, c: &RecordBatch, cfg: Value| match run(r, c, cfg) {
            Err(Error::Validation(e)) => e[0].path.clone(),
            other => panic!("{other:?}"),
        };
        let cfg = json!({"columns": ["x"]});
        assert_eq!(path(&ints("x"), &ints("y"), cfg.clone()), "columns.x");
        assert_eq!(path(&ints("y"), &ints("x"), cfg), "columns.x");
        assert_eq!(path(&ints("x"), &text, json!({})), "columns.x");
        assert_eq!(path(&ints("x"), &ints("y"), json!({})), "columns");
        let empty = one("x", Arc::new(Int64Array::from(Vec::<i64>::new())) as _);
        assert_eq!(path(&ints("x"), &empty, json!({})), "current");
    }

    #[test]
    fn config_validation() {
        let ok = |v: Value| Config::parse(&v).is_ok();
        assert!(ok(json!({})));
        assert!(ok(Value::Null));
        assert!(ok(json!({"thresholds": {"warn": 0.2, "alert": 0.3}})));
        assert!(ok(json!({
            "numeric": "ks", "categorical": "chi2", "thresholds": {"warn": 0.1, "alert": 0.001}
        })));
        assert!(ok(json!({"numeric": "ks"})));
        for bad in [
            json!({"bins": 1}),
            json!({"bins": 1001}),
            json!({"columns": []}),
            json!({"columns": ["a", "a"]}),
            json!({"numeric": "chi2"}),
            json!({"nope": 1}),
            json!({"thresholds": {"warn": 0.3, "alert": 0.2}}),
            json!({"thresholds": {"warn": 0.1}}),
            json!({"numeric": "ks", "thresholds": {"warn": 0.1, "alert": 0.2}}),
            json!({"numeric": "ks", "categorical": "chi2", "thresholds": {"warn": 0.1, "alert": 0.2}}),
            json!({"columns": ["${secret:K}"]}),
        ] {
            assert!(!ok(bad.clone()), "{bad}");
        }
    }

    // ---- block + gate inside the runtime ----

    struct Src(BlockSpec, RecordBatch);

    impl Block for Src {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            ctx: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async move {
                let path = ctx.workdir().join(DATA_FILE);
                let batch = RecordBatchIterator::new([Ok(self.1.clone())], self.1.schema());
                write_parquet(batch, &path, &path, ctx.cancel())?;
                let manifest = Manifest::new(ArtifactKind::Dataset, "parquet");
                let d = OutputDraft::new(manifest, DraftPayload::File(path));
                Ok(BlockOutcome::Produced(OutputDrafts::new().with("out", d)))
            })
        }
    }

    struct Down(BlockSpec);

    impl Block for Down {
        fn spec(&self) -> &BlockSpec {
            &self.0
        }
        fn run<'a>(
            &'a self,
            _: &'a Context,
            _: Inputs,
        ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
            Box::pin(async { Ok(BlockOutcome::Produced(OutputDrafts::new())) })
        }
    }

    async fn gate_run(shift: f64, cfg: Value) -> (RunSummary, Arc<MemoryStore>) {
        gate_run_with(sample(1, 0.0, false), sample(2, shift, false), cfg).await
    }

    async fn gate_run_with(
        reference: RecordBatch,
        current: RecordBatch,
        cfg: Value,
    ) -> (RunSummary, Arc<MemoryStore>) {
        let dataset = |n| Port::new(n, ArtifactKind::Dataset).with_format("parquet");
        let mut reg = BlockRegistry::new();
        for (id, data) in [("t/reference", reference), ("t/current", current)] {
            let spec = BlockSpec::new(id, "1", Stage::Ingest).with_output(dataset("out"));
            reg.register(Arc::new(Src(spec, data))).unwrap();
        }
        reg.register(Arc::new(MonitorDrift::new())).unwrap();
        let down = BlockSpec::new("t/down", "1", Stage::Custom)
            .with_input(Port::new("in", ArtifactKind::Metrics));
        reg.register(Arc::new(Down(down))).unwrap();
        let mut b = PipelineBuilder::new("monitor");
        b.block("ref", "t/reference".parse().unwrap());
        b.block("cur", "t/current".parse().unwrap());
        b.block("mon", "std/monitor.drift".parse().unwrap())
            .input("reference", "ref.out")
            .input("current", "cur.out")
            .with(cfg);
        b.block("down", "t/down".parse().unwrap())
            .input("in", "mon.drift");
        let p = b.build(&reg).unwrap();
        let store = Arc::new(MemoryStore::new());
        let rt = Runtime::new(RuntimeConfig::new(
            Arc::clone(&store) as Arc<dyn ArtifactStore>
        ));
        (rt.run(&p).await.unwrap(), store)
    }

    /// `(metrics.json, drift.json)` of the `drift` output.
    async fn report(store: &MemoryStore, s: &RunSummary) -> (Value, Value) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = store
            .fetch(&s.nodes["mon"].outputs["drift"], &tmp.path().join("d"))
            .await
            .unwrap();
        let read = |f: &str| serde_json::from_slice(&std::fs::read(dir.join(f)).unwrap()).unwrap();
        (read("metrics.json"), read("drift.json"))
    }

    #[tokio::test]
    async fn gate_continue_produces_both_documents() {
        let (s, store) = gate_run(8.0, json!({})).await;
        assert_eq!(s.nodes["mon"].status, Status::Succeeded);
        assert_eq!(s.nodes["down"].status, Status::Succeeded);
        let (metrics, doc) = report(&store, &s).await;
        assert_eq!(metrics["status"], 2);
        assert_eq!(metrics["columns_alert"], 1);
        assert_eq!(metrics["columns_warn"], 0);
        assert!(metrics["age.psi"].as_f64().unwrap() > 0.25);
        assert!(metrics.as_object().unwrap().values().all(Value::is_number));
        assert_eq!(doc["v"], 1);
        assert_eq!(doc["status"], "alert");
        assert_eq!(doc["columns"]["age"]["method"], "psi");
        assert_eq!(doc["columns"]["plan"]["status"], "ok");
        #[cfg(feature = "lineage-mlflow")]
        {
            let id = s.nodes["mon"].outputs["drift"];
            let read = crate::read_metrics(store.as_ref(), &id).await.unwrap();
            assert!(read.contains(&("status".to_owned(), 2.0)), "{read:?}");
        }
    }

    #[tokio::test]
    async fn gate_fail_skip_and_no_alert() {
        let (s, _) = gate_run(8.0, json!({"on_alert": "fail"})).await;
        assert_eq!(s.nodes["mon"].status, Status::Failed);
        let Some(Error::Validation(errs)) = &s.nodes["mon"].error else {
            panic!("{:?}", s.nodes["mon"].error);
        };
        assert_eq!(errs.len(), 1);
        assert_eq!(errs[0].path, "drift.age");

        let (s, store) = gate_run(8.0, json!({"on_alert": "skip"})).await;
        assert!(s.is_success());
        assert_eq!(s.nodes["mon"].status, Status::Skipped);
        assert_eq!(
            s.nodes["mon"].reason.as_deref(),
            Some("drift alert: drift.age")
        );
        assert_eq!(s.nodes["down"].status, Status::Skipped);
        assert_eq!(report(&store, &s).await.0["status"], 2);

        let (s, store) = gate_run(0.0, json!({"on_alert": "fail"})).await;
        assert_eq!(s.nodes["down"].status, Status::Succeeded);
        assert_eq!(report(&store, &s).await.0["status"], 0);
    }

    #[tokio::test]
    async fn gate_ignores_warn() {
        for on_alert in ["fail", "skip"] {
            let (r, c) = warn_pair();
            let (s, store) = gate_run_with(r, c, json!({"bins": 2, "on_alert": on_alert})).await;
            assert_eq!(s.nodes["mon"].status, Status::Succeeded, "{on_alert}");
            assert_eq!(s.nodes["down"].status, Status::Succeeded, "{on_alert}");
            assert_eq!(report(&store, &s).await.0["status"], 1);
        }
    }

    #[tokio::test]
    async fn p_value_metrics_are_readable() {
        let cfg = json!({"numeric": "ks", "categorical": "chi2"});
        let (s, store) = gate_run(8.0, cfg).await;
        let (metrics, _) = report(&store, &s).await;
        let keys = ["age.ks", "age.p_value", "plan.chi2", "plan.p_value"];
        for key in keys {
            assert!(metrics[key].is_number(), "{key}: {metrics}");
        }
        #[cfg(feature = "lineage-mlflow")]
        {
            let id = s.nodes["mon"].outputs["drift"];
            let read = crate::read_metrics(store.as_ref(), &id).await.unwrap();
            for key in keys {
                assert!(read.iter().any(|(k, _)| k == key), "{key}: {read:?}");
            }
        }
    }

    #[tokio::test]
    async fn data_values_never_leak() {
        const SENTINEL: &str = "SENTINEL_DATA_VALUE";
        let text = |v: &str| one("x", Arc::new(StringArray::from(vec![v; 100])) as ArrayRef);
        for cfg in [json!({}), json!({"categorical": "chi2"})] {
            let (s, store) = gate_run_with(text("a"), text(SENTINEL), cfg).await;
            let (metrics, doc) = report(&store, &s).await;
            assert_eq!(metrics["status"], 2);
            assert!(!format!("{metrics}{doc}").contains(SENTINEL));
        }
        let cfg = json!({"on_alert": "fail"});
        let (s, _) = gate_run_with(text(SENTINEL), text("b"), cfg).await;
        assert_eq!(s.nodes["mon"].status, Status::Failed);
        assert!(!format!("{:?}", s.nodes["mon"].error).contains(SENTINEL));
    }
}
