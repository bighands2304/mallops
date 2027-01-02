//! Prometheus metrics of the server, written by hand in the text exposition format 0.0.4 (no
//! dependency): atomic counters and fixed-bucket histograms.
//!
//! Labels come only from closed sets (route, status code, swap result) plus the id and flavor of
//! the active package; never from request data.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// `Content-Type` of the exposition format.
pub(super) const CONTENT_TYPE: &str = "text/plain; version=0.0.4";

const DURATION_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
const BATCH_BUCKETS: &[f64] = &[
    1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0,
];

/// A histogram with fixed upper bounds (the `+Inf` bucket is implicit).
struct Histogram {
    bounds: &'static [f64],
    /// Observations per bucket, not cumulative; the last slot is `+Inf`.
    buckets: Vec<AtomicU64>,
    /// Sum of the observations (`f64` bits).
    sum: AtomicU64,
}

impl Histogram {
    fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            buckets: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum: AtomicU64::new(0f64.to_bits()),
        }
    }

    fn observe(&self, v: f64) {
        let i = self.bounds.partition_point(|b| *b < v);
        self.buckets[i].fetch_add(1, Relaxed);
        // CAS loop (`fetch_update` is renamed in newer toolchains, newer than the MSRV).
        let mut cur = self.sum.load(Relaxed);
        while let Err(seen) = self.sum.compare_exchange_weak(
            cur,
            (f64::from_bits(cur) + v).to_bits(),
            Relaxed,
            Relaxed,
        ) {
            cur = seen;
        }
    }

    fn render(&self, out: &mut String, name: &str, help: &str) {
        header(out, name, "histogram", help);
        let mut cumulative = 0;
        for (i, b) in self.buckets.iter().enumerate() {
            cumulative += b.load(Relaxed);
            match self.bounds.get(i) {
                Some(le) => writeln!(out, "{name}_bucket{{le=\"{le}\"}} {cumulative}"),
                None => writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {cumulative}"),
            }
            .ok();
        }
        let sum = f64::from_bits(self.sum.load(Relaxed));
        let _ = writeln!(out, "{name}_sum {sum}\n{name}_count {cumulative}");
    }
}

/// The `# HELP` and `# TYPE` lines of a metric.
fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

/// The metrics of one server, shared by its transports.
pub(super) struct Metrics {
    /// `(route, status)` → requests; both come from closed sets.
    requests: Mutex<BTreeMap<(&'static str, String), u64>>,
    duration: Histogram,
    in_flight: AtomicU64,
    batch_size: Histogram,
    /// Swaps that tried to load a package: `[error, ok]`.
    swaps: [AtomicU64; 2],
    /// `node` → rows answered `null` ("not ready") in accepted requests.
    not_ready: Mutex<BTreeMap<String, u64>>,
}

impl Metrics {
    pub(super) fn new() -> Self {
        Self {
            requests: Mutex::new(BTreeMap::new()),
            duration: Histogram::new(DURATION_BUCKETS),
            in_flight: AtomicU64::new(0),
            batch_size: Histogram::new(BATCH_BUCKETS),
            swaps: [AtomicU64::new(0), AtomicU64::new(0)],
            not_ready: Mutex::new(BTreeMap::new()),
        }
    }

    /// Counts a request in flight until the returned guard drops (also on a cancelled future).
    pub(super) fn in_flight(&self) -> InFlight<'_> {
        self.in_flight.fetch_add(1, Relaxed);
        InFlight(self)
    }

    /// A finished request.
    pub(super) fn request(&self, route: &'static str, status: String, seconds: f64) {
        *self
            .requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((route, status))
            .or_default() += 1;
        self.duration.observe(seconds);
    }

    /// Rows of one predictor call (batching only).
    pub(super) fn batch(&self, rows: usize) {
        self.batch_size.observe(rows as f64);
    }

    /// The outcome of a swap that tried to load a package.
    pub(super) fn swap(&self, ok: bool) {
        self.swaps[usize::from(ok)].fetch_add(1, Relaxed);
    }

    /// Rows answered `null` ("not ready") by each node in one accepted request.
    pub(super) fn not_ready(&self, counts: &BTreeMap<String, u64>) {
        if counts.is_empty() {
            return;
        }
        let mut map = self
            .not_ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (node, &n) in counts {
            if n > 0 {
                *map.entry(node.clone()).or_default() += n;
            }
        }
    }

    /// The text exposition format 0.0.4; `package` is the `(id, flavor)` being served.
    pub(super) fn render(&self, package: Option<(&str, &str)>) -> String {
        let mut out = String::new();
        let name = "mallops_serve_requests_total";
        header(
            &mut out,
            name,
            "counter",
            "Requests served, by route and status.",
        );
        let requests = self.requests.lock().unwrap_or_else(PoisonError::into_inner);
        for ((route, status), n) in requests.iter() {
            let _ = writeln!(out, "{name}{{route=\"{route}\",status=\"{status}\"}} {n}");
        }
        drop(requests);
        self.duration.render(
            &mut out,
            "mallops_serve_request_duration_seconds",
            "Request duration in seconds.",
        );
        let name = "mallops_serve_requests_in_flight";
        header(&mut out, name, "gauge", "Requests being served.");
        let _ = writeln!(out, "{name} {}", self.in_flight.load(Relaxed));
        self.batch_size.render(
            &mut out,
            "mallops_serve_batch_size",
            "Rows per predictor call (dynamic batching only).",
        );
        let name = "mallops_serve_package_info";
        header(
            &mut out,
            name,
            "gauge",
            "The package being served (value 1).",
        );
        if let Some((id, flavor)) = package {
            let _ = writeln!(
                out,
                "{name}{{package=\"{}\",flavor=\"{}\"}} 1",
                escape(id),
                escape(flavor)
            );
        }
        let name = "mallops_serve_swaps_total";
        header(
            &mut out,
            name,
            "counter",
            "Package loads and swaps, by result.",
        );
        for (result, n) in ["error", "ok"].into_iter().zip(&self.swaps) {
            let _ = writeln!(out, "{name}{{result=\"{result}\"}} {}", n.load(Relaxed));
        }
        let name = "mallops_serve_not_ready_total";
        header(
            &mut out,
            name,
            "counter",
            "Rows answered null (not ready), by node.",
        );
        let not_ready = self
            .not_ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (node, n) in not_ready.iter() {
            let _ = writeln!(out, "{name}{{node=\"{}\"}} {n}", escape(node));
        }
        drop(not_ready);
        out
    }
}

/// Decrements the in-flight gauge on drop.
pub(super) struct InFlight<'a>(&'a Metrics);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Relaxed);
    }
}

/// A label value: `\`, `"` and newline escaped (needed for the package fields only: the others
/// come from closed sets).
fn escape(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(feature = "deploy-local", feature = "deploy-docker"))]
    #[test]
    fn render_parse_round_trip() {
        let m = Metrics::new();
        let _g = m.in_flight();
        m.request("/predict", "200".into(), 0.003);
        m.request("/predict", "400".into(), 20.0);
        m.batch(4);
        m.swap(true);
        m.not_ready(&BTreeMap::from([("prep".into(), 2)]));
        let s = crate::deploy::metrics::parse(&m.render(Some(("a\"b\\c", "onnx")))).unwrap();
        let p = s.package.unwrap();
        assert_eq!((p.id.as_str(), p.flavor.as_str()), ("a\"b\\c", "onnx"));
        let requests: Vec<_> = s
            .requests
            .iter()
            .map(|r| (r.route.as_str(), r.status.as_str(), r.count))
            .collect();
        assert_eq!(requests, [("/predict", "200", 1), ("/predict", "400", 1)]);
        let d = s.duration_seconds;
        assert_eq!((d.count, d.sum), (2, 20.003));
        assert_eq!(d.buckets.len(), DURATION_BUCKETS.len());
        assert_eq!(d.buckets.last().map(|b| (b.le, b.count)), Some((10.0, 1)));
        assert_eq!((s.in_flight, s.swaps.ok, s.swaps.error), (1, 1, 0));
        let empty = crate::deploy::metrics::parse(&Metrics::new().render(None)).unwrap();
        assert!(empty.package.is_none() && empty.requests.is_empty());
    }

    #[test]
    fn render_format() {
        let m = Metrics::new();
        let g = m.in_flight();
        m.request("/predict", "200".into(), 0.003);
        m.request("/predict", "200".into(), 20.0);
        // a value equal to a bound belongs to that bucket (`le` is inclusive)
        m.batch(4);
        m.swap(true);
        m.not_ready(&BTreeMap::from([("prep".into(), 3), ("zero".into(), 0)]));
        let t = m.render(Some(("ab\"c", "onnx")));
        assert!(t.contains("mallops_serve_requests_total{route=\"/predict\",status=\"200\"} 2\n"));
        assert!(t.contains("request_duration_seconds_bucket{le=\"0.001\"} 0\n"));
        assert!(t.contains("request_duration_seconds_bucket{le=\"0.005\"} 1\n"));
        assert!(t.contains("request_duration_seconds_bucket{le=\"+Inf\"} 2\n"));
        assert!(t.contains("request_duration_seconds_count 2\n"));
        assert!(t.contains("request_duration_seconds_sum 20.003\n"));
        assert!(t.contains("mallops_serve_requests_in_flight 1\n"));
        assert!(t.contains("mallops_serve_batch_size_bucket{le=\"2\"} 0\n"));
        assert!(t.contains("mallops_serve_batch_size_bucket{le=\"4\"} 1\n"));
        assert!(t.contains("package_info{package=\"ab\\\"c\",flavor=\"onnx\"} 1\n"));
        assert!(t.contains("swaps_total{result=\"ok\"} 1\n"));
        assert!(t.contains("swaps_total{result=\"error\"} 0\n"));
        assert!(t.contains("mallops_serve_not_ready_total{node=\"prep\"} 3\n"));
        assert!(!t.contains("node=\"zero\""));
        for n in [
            "requests_total",
            "request_duration_seconds",
            "requests_in_flight",
            "batch_size",
            "package_info",
            "swaps_total",
            "not_ready_total",
        ] {
            assert!(t.contains(&format!("# HELP mallops_serve_{n} ")), "{n}");
            assert!(t.contains(&format!("# TYPE mallops_serve_{n} ")), "{n}");
        }
        drop(g);
        assert!(
            m.render(None)
                .contains("mallops_serve_requests_in_flight 0\n")
        );
        assert!(!m.render(None).contains("package=\""));
    }
}
