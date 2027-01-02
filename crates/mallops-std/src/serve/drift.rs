//! Online input drift check: the raw `/predict` rows are counted in tumbling windows against the
//! bounds of the package's input profile. No row and no value is kept: the state is two counters
//! and a streak per column.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use mallops_core::{ArtifactId, Error};
use serde_json::{Map, Value, json};

use crate::PROFILE_FILE;
use crate::monitor::profile::{Bounds, Profile};

/// The drift check of one loaded package or graph node; a swap builds a new one, so windows start
/// from zero.
pub(crate) struct Drift {
    window: usize,
    consecutive: usize,
    max_out: f64,
    columns: Vec<(String, Bounds)>,
    state: Mutex<State>,
}

struct State {
    /// Rows in the open window.
    rows: usize,
    /// Parallel to [`Drift::columns`].
    columns: Vec<Column>,
}

#[derive(Clone, Default)]
struct Column {
    out: usize,
    missing: usize,
    /// Shares out of range and missing in the last closed window.
    last: Option<(f64, f64)>,
    consecutive: usize,
    drifting: bool,
}

#[derive(Debug, Clone, Copy)]
enum Cell {
    In,
    Out,
    Missing,
}

/// The rows of one request, compared with the bounds but not yet counted.
#[derive(Debug)]
pub(crate) struct Flags {
    rows: usize,
    /// Row by row, one cell per column.
    // ponytail: one byte per row and column for the life of the request; a bitmap if wide
    // profiles with huge batches ever matter.
    cells: Vec<Cell>,
}

/// A column that started or stopped drifting.
#[derive(Debug, PartialEq)]
pub(crate) struct Event {
    pub(crate) column: String,
    pub(crate) drifting: bool,
    /// Share out of range in the last closed window.
    pub(crate) out: f64,
    pub(crate) consecutive: usize,
}

impl Drift {
    /// Builds a drift check from a validated `profile`, keeping only columns in `keep` (or all
    /// when `None`). Logs a warning naming `node` (when set) if no column remains.
    pub(crate) fn new(
        profile: Profile,
        keep: Option<&BTreeSet<String>>,
        node: Option<&str>,
    ) -> Self {
        let columns: Vec<_> = profile
            .columns
            .into_iter()
            .filter(|(name, _)| keep.is_none_or(|k| k.contains(name)))
            .collect();
        if columns.is_empty() {
            match node {
                Some(node) => {
                    // Not with `%`: the node id comes from the package and must be escaped.
                    tracing::warn!(
                        node,
                        "no column of the profile reaches this node: nothing to monitor"
                    );
                }
                None => {
                    tracing::warn!(
                        "no column of the input profile is a package input: nothing to monitor"
                    );
                }
            }
        }
        let state = State {
            rows: 0,
            columns: vec![Column::default(); columns.len()],
        };
        Self {
            window: profile.window,
            consecutive: profile.consecutive,
            max_out: profile.max_out,
            columns,
            state: Mutex::new(state),
        }
    }

    /// Reads `profile.json` from `dir` and monitors its columns that are also inputs of the
    /// package (all of them without an `io_schema.input`, none if `io_schema.input` is `[]`).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the file cannot be read or is not a valid profile.
    pub(super) fn load(dir: &Path, io_schema: Option<&Value>) -> Result<Self, Error> {
        let bad = |m: String| Error::Config(format!("invalid input profile: {m}"));
        let bytes = std::fs::read(dir.join(PROFILE_FILE)).map_err(|e| bad(e.to_string()))?;
        let profile: Profile = serde_json::from_slice(&bytes).map_err(|e| bad(e.to_string()))?;
        profile.validate().map_err(bad)?;
        let keep: Option<BTreeSet<String>> = io_schema
            .and_then(|s| s.get("input")?.as_array())
            .map(|inputs| {
                inputs
                    .iter()
                    .filter_map(|c| c.get("name").and_then(Value::as_str).map(str::to_owned))
                    .collect()
            });
        Ok(Self::new(profile, keep.as_ref(), None))
    }

    /// Compares `rows` (JSON objects) with the bounds. Takes no lock.
    pub(crate) fn check(&self, rows: &[Map<String, Value>]) -> Flags {
        let cells = rows
            .iter()
            .flat_map(|row| {
                self.columns.iter().map(move |(name, b)| {
                    match row.get(name).and_then(Value::as_f64) {
                        Some(x) if (b.lo..=b.hi).contains(&x) => Cell::In,
                        Some(_) => Cell::Out,
                        None => Cell::Missing,
                    }
                })
            })
            .collect();
        Flags {
            rows: rows.len(),
            cells,
        }
    }

    /// Counts `flags` into the windows. Returns at most one [`Event`] per column: the change of
    /// its state between before and after the whole request.
    pub(crate) fn record(&self, flags: &Flags) -> Vec<Event> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let State { rows, columns } = &mut *state;
        let before: Vec<bool> = columns.iter().map(|c| c.drifting).collect();
        let width = columns.len();
        for row in 0..flags.rows {
            let cells = &flags.cells[row * width..][..width];
            for (c, cell) in columns.iter_mut().zip(cells) {
                match cell {
                    Cell::In => {}
                    Cell::Out => c.out += 1,
                    Cell::Missing => c.missing += 1,
                }
            }
            *rows += 1;
            if *rows == self.window {
                *rows = 0;
                for c in columns.iter_mut() {
                    self.close(c);
                }
            }
        }
        self.columns
            .iter()
            .zip(columns.iter())
            .zip(before)
            .filter(|((_, c), was)| c.drifting != *was)
            .map(|(((name, _), c), _)| Event {
                column: name.clone(),
                drifting: c.drifting,
                out: c.last.map_or(0.0, |(out, _)| out),
                consecutive: c.consecutive,
            })
            .collect()
    }

    fn close(&self, c: &mut Column) {
        let share = |n: usize| n as f64 / self.window as f64;
        let (out, missing) = (share(c.out), share(c.missing));
        c.last = Some((out, missing));
        c.consecutive = if out > self.max_out {
            c.consecutive.saturating_add(1)
        } else {
            0
        };
        c.drifting = c.consecutive >= self.consecutive;
        (c.out, c.missing) = (0, 0);
    }

    /// State of one monitor (`window`, `rows`, `columns`); `out` and `missing` are `null` until a
    /// window has closed.
    pub(crate) fn node_report(&self) -> Value {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let columns: Map<String, Value> = self
            .columns
            .iter()
            .zip(&state.columns)
            .map(|((name, _), c)| {
                let v = json!({
                    "out": c.last.map(|l| l.0),
                    "missing": c.last.map(|l| l.1),
                    "consecutive": c.consecutive,
                    "drifting": c.drifting,
                });
                (name.clone(), v)
            })
            .collect();
        json!({ "window": self.window, "rows": state.rows, "columns": columns })
    }

    /// The body of `GET /monitor` for a package of 0.2 (`{"package":…,"nodes":{"profile":…}}`);
    /// `out` and `missing` are `null` until a window has closed.
    pub(super) fn report(&self, package: &ArtifactId) -> Value {
        json!({ "package": package, "nodes": { "profile": self.node_report() } })
    }
}

/// Logs the events (WARN). No request value is logged.
pub(super) fn log(package: &ArtifactId, node: Option<&str>, events: &[Event]) {
    for e in events {
        let message = if e.drifting {
            "input drift detected"
        } else {
            "input drift recovered"
        };
        // Not with `%`: node and column names come from the package and must be escaped.
        tracing::warn!(
            package = %package,
            node = node,
            column = e.column,
            out = e.out,
            consecutive = e.consecutive,
            "{message}"
        );
    }
}

/// Enqueues one JSON message per drift event (firing or resolved) for the MQTT transport, without
/// blocking: a full or closed channel drops the event and logs a warning. Never includes request
/// values.
#[cfg(feature = "serve-mqtt")]
pub(super) fn send_mqtt(
    tx: &tokio::sync::mpsc::Sender<Vec<u8>>,
    package: &ArtifactId,
    events: &[Event],
) {
    for e in events {
        let status = if e.drifting { "firing" } else { "resolved" };
        let body = json!({
            "source": "mallops-serve",
            "status": status,
            "package": package,
            "column": e.column,
            "out": e.out,
            "consecutive": e.consecutive,
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            tracing::warn!("failed to serialize MQTT drift event");
            continue;
        };
        if tx.try_send(bytes).is_err() {
            tracing::warn!("MQTT drift event dropped: channel full or closed");
        }
    }
}

/// The webhook told about columns that start drifting ([`super::ServeOptions::on_drift`]).
#[cfg(feature = "serve-on-drift")]
pub(super) struct OnDrift {
    client: reqwest::Client,
    url: reqwest::Url,
    auth: Option<reqwest::header::HeaderValue>,
}

#[cfg(feature = "serve-on-drift")]
impl OnDrift {
    /// # Errors
    ///
    /// [`Error::Config`] if the URL or the token is not acceptable.
    pub(super) fn new(url: &str, token: Option<&mallops_core::Secret>) -> Result<Self, Error> {
        if token.is_some_and(|t| t.expose().trim().is_empty()) {
            return Err(Error::Config("the `on_drift_token` is empty".into()));
        }
        Ok(Self {
            url: crate::check_http_url(url, "on_drift", token.is_some(), "on_drift_token")?,
            auth: crate::bearer(token, "on_drift_token")?,
            client: crate::http_client(std::time::Duration::from_secs(5))?,
        })
    }

    /// Posts the columns of `events` that started drifting, if any, in a task of its own; a failure
    /// is only logged, without URL or values.
    // ponytail: no retry, and a POST in flight at shutdown is lost; a queue drained by the server
    // if the receiver must not miss an event.
    pub(super) fn send(&self, package: &ArtifactId, events: &[Event]) {
        let columns: Vec<&str> = events
            .iter()
            .filter(|e| e.drifting)
            .map(|e| e.column.as_str())
            .collect();
        if columns.is_empty() {
            return;
        }
        let body = json!({
            "source": "mallops-serve",
            "status": "firing",
            "package": package,
            "columns": columns,
        });
        let mut request = self
            .client
            .post(self.url.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string());
        if let Some(auth) = &self.auth {
            request = request.header(reqwest::header::AUTHORIZATION, auth.clone());
        }
        tokio::spawn(async move {
            match request.send().await {
                Ok(r) if r.status().is_success() => {}
                Ok(r) => {
                    tracing::warn!(status = r.status().as_u16(), "drift notification rejected");
                }
                Err(e) => {
                    tracing::warn!(error = %e.without_url(), "drift notification failed");
                }
            }
        });
    }
}

/// Profiles here come from `std/monitor.profile`, so the tests need that feature.
#[cfg(all(test, feature = "monitor-profile"))]
pub(super) mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float64Array, RecordBatch};
    use mallops_core::{
        Artifact, ArtifactKind, ArtifactStore, CancelSource, Manifest, MemoryStore, PayloadSource,
        RelPath,
    };

    use super::*;
    use crate::monitor::profile::{Config, fit};

    /// Fits `std/monitor.profile` on the float `columns` and commits the profile to `store`.
    pub(in crate::serve) async fn profile(
        store: &Arc<dyn ArtifactStore>,
        columns: &[(&str, Vec<f64>)],
        config: Value,
    ) -> Artifact {
        let data = RecordBatch::try_from_iter(
            columns
                .iter()
                .map(|(name, v)| (*name, Arc::new(Float64Array::from(v.clone())) as ArrayRef)),
        )
        .unwrap();
        let cfg = Config::parse(&config).unwrap();
        let p = fit(&cfg, &data, None, &CancelSource::new().token()).unwrap();
        let bytes = serde_json::to_vec(&p).unwrap();
        let files = std::collections::BTreeMap::from([(
            RelPath::parse(PROFILE_FILE).unwrap(),
            bytes.as_slice(),
        )]);
        let m = Manifest::new(ArtifactKind::Transform, "json").with_flavor(crate::PROFILE_FLAVOR);
        let id = store
            .put(m.clone(), PayloadSource::Files(files))
            .await
            .unwrap();
        Artifact::new(id, m)
    }

    /// The training values 0, 1, …, 9999.
    pub(in crate::serve) fn training() -> Vec<f64> {
        (0..10_000).map(f64::from).collect()
    }

    /// The check built from the block's profile of `columns`, each holding [`training`].
    async fn drift(columns: &[&str], config: Value, io_schema: Option<Value>) -> Drift {
        let store: Arc<dyn ArtifactStore> = Arc::new(MemoryStore::new());
        let data: Vec<_> = columns.iter().map(|c| (*c, training())).collect();
        let p = profile(&store, &data, config).await;
        let dir = tempfile::tempdir().unwrap();
        let dir = store.fetch(&p.id(), &dir.path().join("p")).await.unwrap();
        Drift::load(&dir, io_schema.as_ref()).unwrap()
    }

    fn row(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    /// Records `n` rows with `x` set to `value`.
    fn feed(d: &Drift, n: usize, value: f64) -> Vec<Event> {
        d.record(&d.check(&vec![row(json!({ "x": value })); n]))
    }

    fn event(drifting: bool, out: f64, consecutive: usize) -> Event {
        Event {
            column: "x".into(),
            drifting,
            out,
            consecutive,
        }
    }

    fn report(d: &Drift) -> Value {
        d.report(&ArtifactId::from_bytes([1; 32]))["nodes"]["profile"]["columns"]["x"].clone()
    }

    #[cfg(any(feature = "deploy-local", feature = "deploy-docker"))]
    #[tokio::test]
    async fn report_is_read_as_the_deployment_type() {
        let d = drift(&["x"], json!({"window": 10, "consecutive": 1}), None).await;
        let id = ArtifactId::from_bytes([1; 32]);
        let read = || {
            let body = d.report(&id);
            assert_eq!(body["package"], json!(id));
            serde_json::from_value::<std::collections::BTreeMap<String, crate::deploy::NodeDrift>>(
                body["nodes"].clone(),
            )
            .unwrap()
        };
        assert_eq!(read()["profile"].columns["x"].out, None);
        feed(&d, 12, 20_000.0);
        let nodes = read();
        let r = &nodes["profile"];
        assert_eq!((r.window, r.rows), (10, 2));
        let x = &r.columns["x"];
        assert_eq!(
            (x.out, x.missing, x.consecutive, x.drifting),
            (Some(1.0), Some(0.0), 1, true)
        );
    }

    #[tokio::test]
    async fn shifted_feature_is_flagged_at_the_consecutive_th_window() {
        let d = drift(&["x"], json!({"window": 10, "consecutive": 3}), None).await;
        assert_eq!(report(&d)["out"], Value::Null);
        for row in 1..30 {
            assert_eq!(feed(&d, 1, 20_000.0), [], "row {row}");
        }
        assert_eq!(feed(&d, 1, 20_000.0), [event(true, 1.0, 3)]);
        // still drifting: no second event
        assert_eq!(feed(&d, 10, 20_000.0), []);
        assert_eq!(report(&d)["consecutive"], 4);
        assert_eq!(feed(&d, 9, 5000.0), []);
        assert_eq!(feed(&d, 1, 5000.0), [event(false, 0.0, 0)]);
        assert_eq!(
            report(&d),
            json!({"out": 0.0, "missing": 0.0, "consecutive": 0, "drifting": false})
        );
    }

    #[tokio::test]
    async fn windows_and_requests_do_not_need_to_align() {
        let d = drift(&["x"], json!({"window": 10, "consecutive": 2}), None).await;
        // 7 + 6 rows: one window closed, 3 rows left open
        assert_eq!(feed(&d, 7, -1.0), []);
        assert_eq!(feed(&d, 6, -1.0), []);
        assert_eq!(report(&d)["consecutive"], 1);
        // many windows in one request: one event
        assert_eq!(feed(&d, 57, -1.0), [event(true, 1.0, 7)]);
        // drift started and ended inside one request: the state did not change
        assert_eq!(feed(&d, 100, 5000.0), [event(false, 0.0, 0)]);
        let mixed: Vec<_> = [-1.0, 5000.0]
            .into_iter()
            .flat_map(|v| vec![row(json!({ "x": v })); 40])
            .collect();
        assert_eq!(d.record(&d.check(&mixed)), []);
    }

    #[tokio::test]
    async fn missing_values_and_max_out() {
        let d = drift(&["x"], json!({"window": 10, "consecutive": 1}), None).await;
        let rows = [
            row(json!({})),
            row(json!({"x": null})),
            row(json!({"x": "20000"})),
            row(json!({"x": true})),
        ];
        d.record(&d.check(&rows));
        assert_eq!(feed(&d, 6, 5000.0), []);
        assert_eq!(report(&d)["missing"], 0.4);
        assert_eq!(report(&d)["out"], 0.0);
        // max_out 0.05: one row in ten is already above it
        assert_eq!(feed(&d, 9, 5000.0), []);
        assert_eq!(feed(&d, 1, -1.0), [event(true, 0.1, 1)]);
    }

    #[tokio::test]
    async fn only_package_inputs_are_monitored() {
        let columns = |d: &Drift| d.columns.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>();
        let schema = json!({"input": [{"name": "y", "type": "float64"}, {"name": "z"}]});
        let d = drift(&["x", "y"], json!({}), Some(schema)).await;
        assert_eq!(columns(&d), ["y"]);
        let d = drift(&["x"], json!({"window": 10}), Some(json!({"input": []}))).await;
        assert_eq!(columns(&d), [""; 0]);
        // nothing to monitor, rows are still counted
        assert_eq!(feed(&d, 15, -1.0), []);
        assert_eq!(
            d.report(&ArtifactId::from_bytes([1; 32]))["nodes"]["profile"]["rows"],
            5
        );
    }

    /// Same distribution as the training data: no false alarm in a million rows.
    #[tokio::test]
    async fn training_distribution_raises_no_event() {
        let d = drift(&["x", "y"], json!({}), None).await;
        let mut rng = crate::rng::SplitMix64::new(86);
        let mut value = || rng.gen_range(10_000) as f64;
        for _ in 0..1000 {
            let rows: Vec<_> = (0..1000)
                .map(|_| row(json!({ "x": value(), "y": value() })))
                .collect();
            assert_eq!(d.record(&d.check(&rows)), []);
        }
    }

    #[tokio::test]
    async fn concurrent_records_lose_no_rows() {
        let d = drift(&["x"], json!({"window": 1_000_000}), None).await;
        let flags = d.check(&vec![row(json!({"x": 1.0})); 100]);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| (0..500).for_each(|_| _ = d.record(&flags)));
            }
        });
        assert_eq!(d.node_report()["rows"], 400_000);
    }
}
