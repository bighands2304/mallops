//! Metrics and drift of a deployment (issue #269), read from the server itself: `GET /metrics`
//! (Prometheus text) and `GET /monitor` (`{"package":…,"nodes":{"<node>":…}}`, ADR-0024 D15),
//! asked only after the server at the recorded address was confirmed to be the recorded one.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::Path;

use mallops_core::{Error, Secret, SecretProvider};
use serde::{Deserialize, Serialize};

use super::{Record, Transport, addr_of, check_name, http_get, read_record};

/// Largest answer read from a confirmed server.
const LIMIT: usize = 1024 * 1024;

/// What a deployed server says about itself. Counters start when the server starts.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct DeploymentMetrics {
    /// Deployment name.
    pub name: String,
    /// Package being served; `null` while it is loading.
    pub package: Option<ServedPackage>,
    /// Requests served, sorted by route and status.
    pub requests: Vec<RequestCount>,
    /// Duration of the requests, in seconds.
    pub duration_seconds: DurationHistogram,
    /// Requests being served now.
    pub in_flight: u64,
    /// Package loads and swaps since the server started.
    pub swaps: SwapCounts,
    /// Drift by monitor node (`{}` when the package has no monitors); `null` while loading (`503`)
    /// or with a server without `/monitor` (`404`).
    pub drift: Option<BTreeMap<String, NodeDrift>>,
}

/// The package a server serves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ServedPackage {
    /// Package artifact id.
    pub id: String,
    /// Model flavor.
    pub flavor: String,
}

/// Requests of one route with one status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct RequestCount {
    /// Route, e.g. `/predict`.
    pub route: String,
    /// HTTP status (or gRPC code) as a string.
    pub status: String,
    /// Number of requests.
    pub count: u64,
}

/// Histogram of request durations.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct DurationHistogram {
    /// Number of requests observed.
    pub count: u64,
    /// Sum of their durations, in seconds.
    pub sum: f64,
    /// Cumulative buckets with finite bounds, ascending; above the last one the value is `count`.
    pub buckets: Vec<DurationBucket>,
}

/// One cumulative bucket of a [`DurationHistogram`].
#[derive(Debug, Clone, PartialEq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct DurationBucket {
    /// Upper bound in seconds, inclusive.
    pub le: f64,
    /// Requests that took at most `le` seconds.
    pub count: u64,
}

/// Package loads and swaps, by result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct SwapCounts {
    /// Successful ones.
    pub ok: u64,
    /// Failed ones.
    pub error: u64,
}

/// Drift state of one monitor node. Its windows restart when the package changes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct NodeDrift {
    /// Rows per window.
    pub window: u64,
    /// Rows in the open window.
    pub rows: u64,
    /// State of each monitored column.
    pub columns: BTreeMap<String, ColumnDrift>,
}

/// Drift state of one column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ColumnDrift {
    /// Share of values out of range in the last closed window; `null` before the first one.
    pub out: Option<f64>,
    /// Share of missing values in the last closed window; `null` before the first one.
    pub missing: Option<f64>,
    /// Windows in a row above the threshold.
    pub consecutive: u64,
    /// Whether the column is drifting.
    pub drifting: bool,
}

/// Why [`metrics`] failed. The messages never contain a token or anything a server sent.
#[derive(Debug)]
#[non_exhaustive]
pub enum MetricsError {
    /// The name is not a valid deployment name.
    InvalidName,
    /// There is no record of that name.
    NotFound,
    /// The record cannot be read (I/O or corrupt file).
    Record(Error),
    /// A gRPC deployment, or a server without `/metrics`.
    MetricsUnavailable,
    /// The server is stopped, replaced or cannot be confirmed to be the recorded one.
    NotRunning,
    /// The token secret is not set or cannot be used.
    SecretMissing {
        /// Name of the secret.
        name: String,
    },
    /// The server refused the token.
    TokenRejected,
    /// The server gave no usable answer.
    BadResponse {
        /// HTTP status, when the status was the problem.
        status: Option<u16>,
    },
}

impl fmt::Display for MetricsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName => f.write_str("`name` must be 1-63 characters of [a-z0-9_-]"),
            Self::NotFound => f.write_str("no deployment with that name"),
            Self::Record(e) => write!(f, "cannot read the deployment record: {e}"),
            Self::MetricsUnavailable => f.write_str("the deployment has no metrics to read"),
            Self::NotRunning => f.write_str("the deployment is not running"),
            Self::SecretMissing { name } => {
                write!(f, "secret `{name}` is not set or cannot be used")
            }
            Self::TokenRejected => f.write_str("the server refused the token"),
            Self::BadResponse { status: Some(s) } => {
                write!(f, "bad response from the server (status {s})")
            }
            Self::BadResponse { status: None } => f.write_str("bad response from the server"),
        }
    }
}

impl std::error::Error for MetricsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Record(e) => Some(e),
            _ => None,
        }
    }
}

/// Reads the metrics and drift of the deployment `name` recorded in `state_dir`.
///
/// The token secret of the record, if any, is resolved through `secrets` and sent only to the
/// recorded address, after the server there was confirmed: local, the recorded pid is alive and
/// `/health` reports it with the package; Docker, the container is ours and running and
/// `/health` reports the package (or none yet).
///
/// # Errors
///
/// See [`MetricsError`].
pub async fn metrics(
    state_dir: &Path,
    name: &str,
    secrets: &dyn SecretProvider,
) -> Result<DeploymentMetrics, MetricsError> {
    // Before any path is built from it.
    check_name(name).map_err(|_| MetricsError::InvalidName)?;
    let record = read_record(state_dir, name)
        .map_err(MetricsError::Record)?
        .ok_or(MetricsError::NotFound)?;
    if Transport::of_endpoint(&record.endpoint) == Transport::Grpc {
        return Err(MetricsError::MetricsUnavailable);
    }
    let addr = confirmed_addr(&record, state_dir)
        .await
        .ok_or(MetricsError::NotRunning)?;
    let token = match &record.auth_token_secret {
        Some(n) => Some(token(secrets, n)?),
        None => None,
    };

    let addr = addr.to_string();
    let token = token.as_ref().map(Secret::expose);
    let no_answer = |_| MetricsError::BadResponse { status: None };
    let (status, text) = http_get(&addr, "/metrics", token, LIMIT)
        .await
        .map_err(no_answer)?;
    let scrape = match status {
        200 => parse(&text)?,
        404 => return Err(MetricsError::MetricsUnavailable),
        other => return Err(refused(other)),
    };
    let (status, body) = http_get(&addr, "/monitor", token, LIMIT)
        .await
        .map_err(no_answer)?;
    let drift = match status {
        200 => Some(parse_monitor(&body)?),
        // Still loading, or a server without `/monitor`.
        404 | 503 => None,
        other => return Err(refused(other)),
    };
    Ok(DeploymentMetrics {
        name: record.name,
        drift,
        ..scrape
    })
}

#[derive(Deserialize)]
struct MonitorBody {
    #[allow(dead_code)]
    package: String,
    nodes: BTreeMap<String, NodeDrift>,
}

/// Body of `GET /monitor`: `{"package":…,"nodes":{"<node>":{window,rows,columns}}}` (ADR-0024 D15).
fn parse_monitor(body: &str) -> Result<BTreeMap<String, NodeDrift>, MetricsError> {
    let parsed: MonitorBody =
        serde_json::from_str(body).map_err(|_| MetricsError::BadResponse { status: None })?;
    Ok(parsed.nodes)
}

fn refused(status: u16) -> MetricsError {
    if status == 401 {
        MetricsError::TokenRejected
    } else {
        MetricsError::BadResponse {
            status: Some(status),
        }
    }
}

/// The token named `name`: set, not blank, and safe to put in a header (printable ASCII).
fn token(secrets: &dyn SecretProvider, name: &str) -> Result<Secret, MetricsError> {
    secrets
        .get(name)
        .ok()
        .filter(|s| {
            let v = s.expose();
            !v.trim().is_empty() && v.bytes().all(|b| (b' '..=b'~').contains(&b))
        })
        .ok_or_else(|| MetricsError::SecretMissing { name: name.into() })
}

/// The address of the server of `record`, resolved once, if it is confirmed to be that server.
async fn confirmed_addr(record: &Record, state_dir: &Path) -> Option<SocketAddr> {
    let addr = addr_of(record).ok()?;
    for a in tokio::net::lookup_host(addr).await.ok()? {
        let text = a.to_string();
        // Windows with `deploy-local` only: neither arm below exists.
        #[cfg_attr(
            not(any(unix, feature = "deploy-docker")),
            allow(clippy::match_single_binding)
        )]
        let ours = match record.target.as_str() {
            #[cfg(all(unix, feature = "deploy-local"))]
            "local" => super::local::confirmed(record, &text).await,
            #[cfg(feature = "deploy-docker")]
            "docker" => super::docker::confirmed(record, state_dir, &text).await,
            _ => {
                let _ = (&text, state_dir);
                false
            }
        };
        if ours {
            return Some(a);
        }
    }
    None
}

/// Parses the text of `mallops serve`'s `/metrics` into what it says: `name` is left empty and
/// `drift` is `None`, for the caller to fill. Unknown metrics and labels are ignored; a
/// malformed line, a non-finite number or a missing series is a [`MetricsError::BadResponse`].
pub(crate) fn parse(text: &str) -> Result<DeploymentMetrics, MetricsError> {
    read(text).ok_or(MetricsError::BadResponse { status: None })
}

fn read(text: &str) -> Option<DeploymentMetrics> {
    let finite = |v: &str| v.parse::<f64>().ok().filter(|v| v.is_finite());
    let mut package = None;
    let mut requests = Vec::new();
    let mut buckets = Vec::new();
    let (mut count, mut sum, mut in_flight) = (None, None, None);
    let (mut ok, mut error) = (None, None);
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (name, labels, value) = sample(line)?;
        let label = |key: &str| {
            labels
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.clone())
        };
        let Some(name) = name.strip_prefix("mallops_serve_") else {
            finite(value)?;
            continue;
        };
        match name {
            "requests_total" => requests.push(RequestCount {
                route: label("route")?,
                status: label("status")?,
                count: value.parse().ok()?,
            }),
            "request_duration_seconds_bucket" => {
                let le = label("le")?;
                let n: u64 = value.parse().ok()?;
                // `+Inf` has no JSON number; it equals `count`.
                if le != "+Inf" {
                    buckets.push(DurationBucket {
                        le: finite(&le)?,
                        count: n,
                    });
                }
            }
            "request_duration_seconds_sum" => sum = Some(finite(value)?),
            "request_duration_seconds_count" => count = Some(value.parse().ok()?),
            "requests_in_flight" => in_flight = Some(value.parse().ok()?),
            "package_info" => {
                finite(value)?;
                package = Some(ServedPackage {
                    id: label("package")?,
                    flavor: label("flavor")?,
                });
            }
            "swaps_total" => match label("result")?.as_str() {
                "ok" => ok = Some(value.parse().ok()?),
                "error" => error = Some(value.parse().ok()?),
                _ => {
                    finite(value)?;
                }
            },
            _ => {
                finite(value)?;
            }
        }
    }
    if buckets.is_empty() {
        return None;
    }
    requests.sort_by(|a, b| (&a.route, &a.status).cmp(&(&b.route, &b.status)));
    buckets.sort_by(|a, b| a.le.total_cmp(&b.le));
    Some(DeploymentMetrics {
        name: String::new(),
        drift: None,
        package,
        requests,
        duration_seconds: DurationHistogram {
            count: count?,
            sum: sum?,
            buckets,
        },
        in_flight: in_flight?,
        swaps: SwapCounts {
            ok: ok?,
            error: error?,
        },
    })
}

/// `name{key="value",…} number` as `(name, labels, number)`.
#[allow(clippy::type_complexity)]
fn sample(line: &str) -> Option<(&str, Vec<(&str, String)>, &str)> {
    let end = line.find(['{', ' '])?;
    let (name, mut rest) = line.split_at(end);
    let mut labels = Vec::new();
    if let Some(mut inner) = rest.strip_prefix('{') {
        while !inner.starts_with('}') {
            let (key, quoted) = inner.split_once("=\"")?;
            let mut value = String::new();
            let mut chars = quoted.char_indices();
            let close = loop {
                match chars.next()? {
                    (i, '"') => break i,
                    (_, '\\') => value.push(match chars.next()?.1 {
                        'n' => '\n',
                        c => c,
                    }),
                    (_, c) => value.push(c),
                }
            };
            labels.push((key, value));
            inner = &quoted[close + 1..];
            if !inner.starts_with('}') {
                inner = inner.strip_prefix(',')?;
            }
        }
        rest = &inner[1..];
    }
    Some((name, labels, rest.split_whitespace().next()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "# HELP x y\n\
        mallops_serve_requests_total{route=\"/predict\",status=\"200\"} 2\n\
        mallops_serve_request_duration_seconds_bucket{le=\"0.5\"} 2\n\
        mallops_serve_request_duration_seconds_bucket{le=\"+Inf\"} 2\n\
        mallops_serve_request_duration_seconds_sum 0.25\n\
        mallops_serve_request_duration_seconds_count 2\n\
        mallops_serve_requests_in_flight 0\n\
        mallops_serve_batch_size_count 0\n\
        mallops_serve_package_info{package=\"P\",flavor=\"a\\\"b\"} 1\n\
        mallops_serve_swaps_total{result=\"error\"} 0\n\
        mallops_serve_swaps_total{result=\"ok\"} 1\n";

    #[test]
    fn text_is_parsed_and_bad_text_is_refused() {
        let s = parse(TEXT).unwrap();
        assert_eq!(s.package.unwrap().flavor, "a\"b");
        assert_eq!(s.requests[0].count, 2);
        assert_eq!(s.duration_seconds.buckets.len(), 1);
        assert_eq!((s.swaps.ok, s.swaps.error, s.in_flight), (1, 0, 0));
        for bad in [
            "<html>".to_owned(),
            String::new(),
            TEXT.replace("_sum 0.25", "_sum NaN"),
            TEXT.replace("_sum 0.25", "_sum +Inf"),
            TEXT.replace("le=\"0.5\"", "le=\"NaN\""),
            TEXT.replace("in_flight 0", "in_flight -1"),
            TEXT.replace("mallops_serve_requests_in_flight 0\n", ""),
            TEXT.replace("status=\"200\"} 2", "status=\"200"),
            format!("{TEXT}other{{a=\"b\"}} inf\n"),
            TEXT.replace("flavor=\"a\\\"b\"} 1", "flavor=\"f\"} NaN"),
            format!("{TEXT}mallops_serve_swaps_total{{result=\"new\"}} x\n"),
            TEXT.replace("\",status=", "\"status="),
        ] {
            assert!(parse(&bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn name_record_and_transport_are_checked_first() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir(&state).unwrap();
        // A record outside the state directory is not reachable by name.
        std::fs::write(dir.path().join("x.json"), "{}").unwrap();
        let secrets = mallops_core::MemorySecretProvider::default();
        let get = async |n| metrics(&state, n, &secrets).await.unwrap_err();
        assert!(matches!(get("../x").await, MetricsError::InvalidName));
        assert!(matches!(get("nope").await, MetricsError::NotFound));
        std::fs::write(state.join("bad.json"), "{").unwrap();
        assert!(matches!(get("bad").await, MetricsError::Record(_)));
        let record = r#"{"target":"local","name":"g","package":"P","endpoint":"grpc://127.0.0.1:1","pid":1}"#;
        std::fs::write(state.join("g.json"), record).unwrap();
        assert!(matches!(get("g").await, MetricsError::MetricsUnavailable));
    }

    #[cfg(all(unix, feature = "deploy-local"))]
    mod served {
        use std::sync::{Arc, Mutex};

        use mallops_core::MemorySecretProvider;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        use super::*;

        const TOKEN: &str = "s3cret-t0ken";

        /// Answers of the fake server: `(status, body)` per path.
        #[derive(Clone)]
        struct Answers {
            health: String,
            metrics: (u16, String),
            monitor: (u16, String),
        }

        fn answers() -> Answers {
            Answers {
                health: format!("{{\"pid\":{},\"package\":\"P\"}}", std::process::id()),
                metrics: (200, TEXT.into()),
                monitor: (404, String::new()),
            }
        }

        /// [`ask_as`] a record of this process, with the secret `TOK` set to `secret` or unset.
        async fn ask(
            a: Answers,
            secret: Option<&str>,
        ) -> (Result<DeploymentMetrics, MetricsError>, Vec<String>) {
            let secrets = match secret {
                Some(v) => MemorySecretProvider::default().with_secret("TOK", v),
                None => MemorySecretProvider::default(),
            };
            ask_as(std::process::id(), a, &secrets).await
        }

        /// Runs [`metrics`] against a fake server, on a record of `pid`; returns the result and
        /// the requests received.
        async fn ask_as(
            pid: u32,
            a: Answers,
            secrets: &dyn SecretProvider,
        ) -> (Result<DeploymentMetrics, MetricsError>, Vec<String>) {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let log = Arc::clone(&seen);
            let server = tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match s.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let request = String::from_utf8_lossy(&request).into_owned();
                    let (status, body) = match request.split_whitespace().nth(1) {
                        Some("/health") => (200, a.health.clone()),
                        Some("/metrics") => a.metrics.clone(),
                        _ => a.monitor.clone(),
                    };
                    log.lock().unwrap().push(request);
                    let reply = format!("HTTP/1.0 {status} X\r\n\r\n{body}");
                    let _ = s.write_all(reply.as_bytes()).await;
                }
            });
            let dir = tempfile::tempdir().unwrap();
            let record = serde_json::json!({
                "target": "local", "name": "a", "package": "P",
                "endpoint": format!("http://{addr}"), "pid": pid,
                "auth_token_secret": "TOK"
            });
            std::fs::write(dir.path().join("a.json"), record.to_string()).unwrap();
            let result = metrics(dir.path(), "a", secrets).await;
            server.abort();
            if let Err(e) = &result {
                let text = format!("{e} {e:?}");
                assert!(!text.contains(TOKEN), "{text}");
            }
            let seen = seen.lock().unwrap().clone();
            (result, seen)
        }

        fn sent_token(requests: &[String]) -> bool {
            requests.iter().any(|r| r.contains("Authorization"))
        }

        #[tokio::test]
        async fn a_confirmed_server_gets_the_token_and_is_read() {
            let drift = r#"{"package":"P","nodes":{"watch":{"window":10,"rows":1,"columns":{"x":
                {"out":null,"missing":null,"consecutive":0,"drifting":false}}}}}"#;
            let a = Answers {
                monitor: (200, drift.into()),
                ..answers()
            };
            let (result, seen) = ask(a, Some(TOKEN)).await;
            let m = result.unwrap();
            assert_eq!(m.package.unwrap().id, "P");
            assert_eq!(m.drift.unwrap()["watch"].columns["x"].out, None);
            let header = format!("Authorization: Bearer {TOKEN}\r\n");
            for r in &seen {
                let health = r.starts_with("GET /health");
                assert_eq!(r.contains(&header), !health, "{r}");
            }
            assert_eq!(seen.len(), 3);
        }

        #[tokio::test]
        async fn server_answers_map_to_errors() {
            type Check = fn(&Result<DeploymentMetrics, MetricsError>) -> bool;
            let metrics = |status, body: &str| Answers {
                metrics: (status, body.into()),
                ..answers()
            };
            let monitor = |status, body: &str| Answers {
                monitor: (status, body.into()),
                ..answers()
            };
            let rejected: Check = |r| matches!(r, Err(MetricsError::TokenRejected));
            let bad: Check = |r| matches!(r, Err(MetricsError::BadResponse { .. }));
            let no_drift: Check = |r| matches!(r, Ok(m) if m.drift.is_none());
            let empty_drift: Check =
                |r| matches!(r, Ok(m) if m.drift.as_ref().is_some_and(BTreeMap::is_empty));
            let huge = format!("{TEXT}# {}\n", "x".repeat(LIMIT));
            let legacy = r#"{"package":"P","window":10,"rows":1,"columns":{}}"#;
            let cases: [(Answers, Check); 13] = [
                (metrics(401, TOKEN), rejected),
                (monitor(401, TOKEN), rejected),
                (metrics(404, ""), |r| {
                    matches!(r, Err(MetricsError::MetricsUnavailable))
                }),
                (metrics(503, TOKEN), bad),
                (metrics(200, TOKEN), bad),
                (metrics(200, &huge), bad),
                (metrics(200, &TEXT.replace("0.25", "inf")), bad),
                (monitor(200, TOKEN), bad),
                (monitor(200, legacy), bad),
                (monitor(200, r#"{"package":"P","nodes":{}}"#), empty_drift),
                (monitor(200, r#"{"package":"P","nodes":[]}"#), bad),
                (monitor(503, ""), no_drift),
                (monitor(404, ""), no_drift),
            ];
            for (i, (a, check)) in cases.into_iter().enumerate() {
                let (result, _) = ask(a, Some(TOKEN)).await;
                assert!(check(&result), "case {i}: {result:?}");
            }
        }

        #[tokio::test]
        async fn a_server_that_is_not_the_recorded_one_gets_no_token() {
            let pid = std::process::id();
            for health in [
                format!("{{\"pid\":{},\"package\":\"P\"}}", pid + 1),
                format!("{{\"pid\":{pid},\"package\":\"Q\"}}"),
            ] {
                let (result, seen) = ask(
                    Answers {
                        health,
                        ..answers()
                    },
                    Some(TOKEN),
                )
                .await;
                assert!(matches!(result, Err(MetricsError::NotRunning)));
                assert!(!seen.is_empty() && !sent_token(&seen), "{seen:?}");
            }
        }

        /// Counts the secrets asked for, and has none.
        #[derive(Default)]
        struct Asked(std::sync::atomic::AtomicUsize);

        impl SecretProvider for Asked {
            fn get(&self, name: &str) -> Result<Secret, Error> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(Error::Secret(name.into()))
            }
        }

        /// The recorded process is gone, and what took its port repeats its `/health`: nothing
        /// is sent, and the secret is not even looked up.
        #[tokio::test]
        async fn a_dead_pid_is_not_running_and_no_secret_is_read() {
            let mut child = std::process::Command::new("true").spawn().unwrap();
            let pid = child.id();
            child.wait().unwrap();
            let a = Answers {
                health: format!("{{\"pid\":{pid},\"package\":\"P\"}}"),
                ..answers()
            };
            let asked = Asked::default();
            let (result, seen) = ask_as(pid, a, &asked).await;
            assert!(
                matches!(result, Err(MetricsError::NotRunning)),
                "{result:?}"
            );
            assert!(!seen.is_empty() && !sent_token(&seen), "{seen:?}");
            assert_eq!(asked.0.into_inner(), 0);
        }

        #[tokio::test]
        async fn an_unusable_secret_is_not_sent() {
            let injected = format!("{TOKEN}\r\nX: y");
            for secret in [None, Some(""), Some("  "), Some(injected.as_str())] {
                let (result, seen) = ask(answers(), secret).await;
                let e = result.unwrap_err();
                assert_eq!(e.to_string(), "secret `TOK` is not set or cannot be used");
                assert!(!sent_token(&seen), "{seen:?}");
            }
        }
    }
}
