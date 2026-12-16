//! OpenLineage sink: conformance against a mock endpoint, fixture, best-effort and anti-leak (#110).
#![cfg(feature = "lineage-openlineage")]

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mallops_core::lineage::conformance::check_sink;
use mallops_core::{BoxFuture, Error, LineageEvent, LineageSink, Secret};
use mallops_std::OpenLineageSink;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

type Captured = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Mock {
    url: String,
    reqs: Captured,
}

/// HTTP/1.1 mock (`Connection: close`): records head + body, answers `status` with `reply`;
/// `mute` accepts and reads but never answers.
async fn mock(status: u16, reply: &'static str, mute: bool) -> Mock {
    mock_gated(status, reply, mute.then(|| Arc::new(Semaphore::new(0)))).await
}

/// Like [`mock`], but every request waits for a permit of `gate` before it is answered.
async fn mock_gated(status: u16, reply: &'static str, gate: Option<Arc<Semaphore>>) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/api/v1/lineage", listener.local_addr().unwrap());
    let reqs: Captured = Arc::default();
    let seen = Arc::clone(&reqs);
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let seen = Arc::clone(&seen);
            let gate = gate.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                };
                let head = lower_names(&String::from_utf8_lossy(&buf[..head_end]));
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                while buf.len() < head_end + len {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                seen.lock()
                    .unwrap()
                    .push((head, buf[head_end..head_end + len].to_vec()));
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                let resp = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    Mock { url, reqs }
}

/// Lower-cases the header names of an HTTP head, leaving values as sent.
fn lower_names(head: &str) -> String {
    head.lines()
        .map(|l| match l.split_once(':') {
            Some((n, v)) => format!("{}:{v}", n.to_lowercase()),
            None => l.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn sink(url: &str, key: Option<&str>, timeout_secs: u64) -> OpenLineageSink {
    let key = key.map(Secret::new);
    OpenLineageSink::new(url, "ns", "pipe", key.as_ref(), timeout_secs).unwrap()
}

/// UUIDs and ULIDs (random per run) become `<uuid-N>` / `<run-N>` in order of appearance.
fn normalize(v: &mut Value, seen: &mut HashMap<String, String>) {
    match v {
        Value::String(s) => {
            let b = s.as_bytes();
            // Lowercase hex, version 8, RFC 4122 variant.
            let is_uuid = b.len() == 36
                && b.iter().enumerate().all(|(i, c)| match i {
                    8 | 13 | 18 | 23 => *c == b'-',
                    14 => *c == b'8',
                    19 => matches!(c, b'8' | b'9' | b'a' | b'b'),
                    _ => matches!(c, b'0'..=b'9' | b'a'..=b'f'),
                });
            let is_ulid = b.len() == 26
                && b.iter()
                    .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase());
            if is_uuid || is_ulid {
                let tag = if is_uuid { "uuid" } else { "run" };
                let n = seen.keys().filter(|k| k.len() == s.len()).count() + 1;
                *s = seen
                    .entry(s.clone())
                    .or_insert_with(|| format!("<{tag}-{n}>"))
                    .clone();
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|x| normalize(x, seen)),
        Value::Object(m) => m.values_mut().for_each(|x| normalize(x, seen)),
        _ => {}
    }
}

#[tokio::test]
async fn lineage_openlineage_conformance_matches_fixture() {
    let m = mock(200, "", false).await;
    check_sink(&sink(&m.url, None, 5), |_| async { None }).await;

    let mut seen = HashMap::new();
    let bodies: Vec<Value> = m
        .reqs
        .lock()
        .unwrap()
        .iter()
        .map(|(head, body)| {
            assert!(head.starts_with("POST /api/v1/lineage "), "{head}");
            assert!(head.contains("content-type: application/json"), "{head}");
            assert!(!head.contains("authorization"), "{head}");
            let mut v: Value = serde_json::from_slice(body).unwrap();
            normalize(&mut v, &mut seen);
            v
        })
        .collect();
    let actual = serde_json::to_string_pretty(&bodies).unwrap() + "\n";
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/openlineage/check_sink.json"
    );
    if std::env::var_os("UPDATE_FIXTURE").is_some() {
        std::fs::write(path, &actual).unwrap();
    }
    // Compared as JSON: a Windows checkout may turn the fixture's line endings into CRLF.
    let expected: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(Value::Array(bodies), expected, "fixture {path}");
}

/// Delegates to `inner`, timing every `record`; only the first `run_finished` is forwarded
/// (each one waits up to the drain deadline on an unresponsive endpoint).
struct Timed {
    inner: OpenLineageSink,
    times: Mutex<Vec<(bool, Duration)>>,
    finals: AtomicUsize,
}

impl LineageSink for Timed {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let last = matches!(event, LineageEvent::RunFinished { .. });
            if last && self.finals.fetch_add(1, Ordering::Relaxed) > 0 {
                return Ok(());
            }
            let t = Instant::now();
            let r = self.inner.record(event).await;
            self.times.lock().unwrap().push((last, t.elapsed()));
            r
        })
    }
}

async fn assert_best_effort(url: &str) {
    init_logs();
    let timed = Timed {
        inner: sink(url, None, 1),
        times: Mutex::default(),
        finals: AtomicUsize::new(0),
    };
    check_sink(&timed, |_| async { None }).await; // panics on any `Err`
    let times = timed.times.lock().unwrap();
    assert!(times.iter().any(|(last, _)| *last));
    for (last, d) in times.iter() {
        if *last {
            assert!(*d < Duration::from_millis(2500), "RunFinished took {d:?}");
        } else {
            assert!(*d < Duration::from_millis(500), "record took {d:?}");
        }
    }
}

#[tokio::test]
async fn lineage_openlineage_mute_endpoint_never_blocks_or_fails() {
    assert_best_effort(&mock(200, "", true).await.url).await;
}

#[tokio::test]
async fn lineage_openlineage_down_endpoint_never_blocks_or_fails() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/x", l.local_addr().unwrap());
    drop(l);
    assert_best_effort(&url).await;
}

/// Swallows `run_finished`, so the queue is never flushed.
struct Lossy(OpenLineageSink);

impl LineageSink for Lossy {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if matches!(event, LineageEvent::RunFinished { .. }) {
                return Ok(());
            }
            self.0.record(event).await
        })
    }
}

#[tokio::test]
async fn lineage_openlineage_full_queue_drops_are_counted_not_returned() {
    init_logs();
    // A long timeout: the mute endpoint must not fail the first request before the queue fills.
    let lossy = Lossy(sink(&mock(200, "", true).await.url, None, 60));
    let dropped = || {
        let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
        logged.matches("events dropped").count()
    };
    // Each pass queues a few dozen events; `check_sink` panics on any `Err` of `record`.
    for _ in 0..200 {
        check_sink(&lossy, |_| async { None }).await;
        if dropped() > 0 {
            break;
        }
    }
    assert_eq!(dropped(), 1, "queue never filled");
}

const QUEUE_LEN: usize = 1024;

/// Records the events of `check_sink`.
struct Capture(Mutex<Vec<LineageEvent>>);

impl LineageSink for Capture {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        })
    }
}

/// A `RunStarted` and the `RunFinished` of the same run (events cannot be built outside the core).
async fn start_and_finish() -> (LineageEvent, LineageEvent) {
    let capture = Capture(Mutex::default());
    check_sink(&capture, |_| async { None }).await;
    let events = capture.0.into_inner().unwrap();
    let find =
        |wanted: fn(&LineageEvent) -> bool| events.iter().find(|e| wanted(e)).unwrap().clone();
    (
        find(|e| matches!(e, LineageEvent::RunStarted { .. })),
        find(|e| matches!(e, LineageEvent::RunFinished { .. })),
    )
}

/// Runs `first` against a gated endpoint: its request is held while the queue is filled with
/// `drops` more events than it holds (all counted as dropped), then the gate opens and
/// `RunFinished` drains everything; the answers are all 200, so only the drops can be failures.
async fn fill_queue_then_finish(
    sink: &dyn LineageSink,
    gate: &Semaphore,
    seen: &Captured,
    drops: usize,
) {
    let (started, finished) = start_and_finish().await;
    sink.record(&started).await.unwrap();
    while seen.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for _ in 0..QUEUE_LEN + drops {
        sink.record(&started).await.unwrap();
    }
    gate.add_permits(1 << 20);
    sink.record(&finished).await.unwrap();
}

#[tokio::test]
async fn lineage_openlineage_full_queue_drops_reach_the_final_warning() {
    init_logs();
    let gate = Arc::new(Semaphore::new(0));
    let m = mock_gated(200, "", Some(Arc::clone(&gate))).await;
    fill_queue_then_finish(&sink(&m.url, None, 60), &gate, &m.reqs, 7).await;
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert_eq!(logged.matches("events dropped").count(), 1, "{logged}");
    assert!(
        logged.contains("openlineage: 7 events failed to deliver"),
        "{logged}"
    );
}

#[tokio::test]
async fn lineage_openlineage_expired_drain_still_reports_the_drops() {
    init_logs();
    // Mute endpoint, 1 s timeout: the drain gives up at 2 s with the queue still full.
    let gate = Arc::new(Semaphore::new(0));
    let m = mock_gated(200, "", Some(Arc::clone(&gate))).await;
    let s = sink(&m.url, None, 1);
    let (started, finished) = start_and_finish().await;
    s.record(&started).await.unwrap();
    while m.reqs.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for _ in 0..QUEUE_LEN + 7 {
        s.record(&started).await.unwrap();
    }
    s.record(&finished).await.unwrap();
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert!(logged.contains("openlineage: "), "{logged}");
    assert!(logged.contains("events failed to deliver"), "{logged}");
    assert!(logged.contains("events may be undelivered"), "{logged}");
}

#[test]
fn lineage_openlineage_check_config_rejects_bad_options() {
    let check = |url: &str, ns: &str| OpenLineageSink::check_config(url, ns, 5, false);
    assert!(check("https://h/x", "ns").is_ok());
    for url in [
        "ftp://h/x",
        "file:///x",
        "http://user:pw@h/x",
        "http://h/x?a=1",
        "http://h/x#f",
        "http://h/${secret:K}",
    ] {
        let err = check(url, "ns").unwrap_err().to_string();
        assert!(
            !err.contains("user:") && !err.contains("pw") && !err.contains("h/x"),
            "{url}: {err}"
        );
    }
    for ns in ["", "  ", "${secret:K}"] {
        assert!(check("https://h/x", ns).is_err(), "namespace {ns:?}");
    }
    assert!(OpenLineageSink::check_config("https://h/x", "ns", 0, false).is_err());
    assert!(OpenLineageSink::check_config("http://example.com/x", "ns", 5, true).is_err());
    assert!(OpenLineageSink::check_config("http://[::1]:5000/x", "ns", 5, true).is_ok());
}

std::thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

struct LogWriter;

impl std::io::Write for LogWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        LOG.with(|l| l.borrow_mut().extend_from_slice(b));
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Global subscriber (a thread-local one would lose events to callsite interest caching) that
/// writes into a per-thread buffer: every test runs on its own thread, so logs stay isolated.
fn init_logs() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt().with_writer(|| LogWriter).finish(),
        )
        .unwrap();
    });
}

#[tokio::test]
async fn lineage_anti_leak_openlineage() {
    const TOKEN: &str = "tok-SECRET-4f9a";
    init_logs();
    // The endpoint rejects every event and echoes the token in its reply.
    let m = mock(500, "boom tok-SECRET-4f9a", false).await;
    let s = sink(&m.url, Some(TOKEN), 1);
    check_sink(&s, |_| async { None }).await;

    let reqs = m.reqs.lock().unwrap();
    assert!(!reqs.is_empty());
    for (head, body) in reqs.iter() {
        assert!(
            head.contains(&format!("authorization: Bearer {TOKEN}")),
            "{head}"
        );
        assert!(!String::from_utf8_lossy(body).contains(TOKEN));
    }
    assert!(!format!("{s:?}").contains(TOKEN));
    let logged = String::from_utf8(LOG.with(|l| l.borrow().clone())).unwrap();
    assert!(
        logged.contains("openlineage"),
        "no warning logged: {logged}"
    );
    assert!(
        !logged.contains(TOKEN) && !logged.contains("boom"),
        "{logged}"
    );

    let bad = Secret::new(format!("{TOKEN}\n"));
    let err = OpenLineageSink::new(&m.url, "ns", "p", Some(&bad), 1)
        .unwrap_err()
        .to_string();
    assert!(!err.contains(TOKEN), "{err}");
    let err = OpenLineageSink::new(
        "http://example.com/x",
        "ns",
        "p",
        Some(&Secret::new(TOKEN)),
        1,
    )
    .unwrap_err()
    .to_string();
    assert!(
        !err.contains(TOKEN) && !err.contains("example.com"),
        "{err}"
    );
}
