//! OpenLineage sink: conformance against a mock endpoint, fixture, best-effort and anti-leak (#110).
#![cfg(feature = "lineage-openlineage")]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mallops_core::lineage::conformance::check_sink;
use mallops_core::{BoxFuture, Error, LineageEvent, LineageSink, Secret};
use mallops_std::OpenLineageSink;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

type Captured = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Mock {
    url: String,
    reqs: Captured,
}

/// HTTP/1.1 mock (`Connection: close`): records head + body, answers `status` with `reply`;
/// `mute` accepts and reads but never answers.
async fn mock(status: u16, reply: &'static str, mute: bool) -> Mock {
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
                let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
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
                if mute {
                    std::future::pending::<()>().await;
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

fn sink(url: &str, key: Option<&str>, timeout_secs: u64) -> OpenLineageSink {
    let key = key.map(Secret::new);
    OpenLineageSink::new(url, "ns", "pipe", key.as_ref(), timeout_secs).unwrap()
}

/// UUIDs and ULIDs (random per run) become `<uuid-N>` / `<run-N>` in order of appearance.
fn normalize(v: &mut Value, seen: &mut HashMap<String, String>) {
    match v {
        Value::String(s) => {
            let b = s.as_bytes();
            let is_uuid = b.len() == 36
                && b.iter().enumerate().all(|(i, c)| {
                    if matches!(i, 8 | 13 | 18 | 23) {
                        *c == b'-'
                    } else {
                        c.is_ascii_hexdigit()
                    }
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
            assert!(head.starts_with("post /api/v1/lineage "), "{head}");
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
    assert_eq!(
        actual,
        std::fs::read_to_string(path).unwrap(),
        "fixture {path}"
    );
}

/// Delegates to `inner`, timing every `record` (final events are `run_finished`).
struct Timed {
    inner: OpenLineageSink,
    times: Mutex<Vec<(bool, Duration)>>,
}

impl LineageSink for Timed {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let last = serde_json::to_value(event).unwrap()["event"] == "run_finished";
            let t = Instant::now();
            let r = self.inner.record(event).await;
            self.times.lock().unwrap().push((last, t.elapsed()));
            r
        })
    }
}

async fn assert_best_effort(url: &str) {
    let timed = Timed {
        inner: sink(url, None, 1),
        times: Mutex::default(),
    };
    check_sink(&timed, |_| async { None }).await; // panics on any `Err`
    let times = timed.times.lock().unwrap();
    assert!(times.iter().any(|(last, _)| *last));
    for (last, d) in times.iter() {
        if *last {
            assert!(*d < Duration::from_millis(2500), "RunFinished took {d:?}");
        } else {
            assert!(*d < Duration::from_millis(100), "record took {d:?}");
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

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn lineage_anti_leak_openlineage() {
    const TOKEN: &str = "tok-SECRET-4f9a";
    // Global (not thread-local): tests of this binary hit the same callsites first without a
    // subscriber, which would cache `Interest::never`. Other tests' logs never hold the token.
    static LOGS: std::sync::OnceLock<Logs> = std::sync::OnceLock::new();
    let logs = LOGS.get_or_init(|| {
        let logs = Logs::default();
        let w = logs.clone();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(move || w.clone())
                .finish(),
        )
        .unwrap();
        logs
    });
    // The endpoint rejects every event and echoes the token in its reply.
    let m = mock(500, "boom tok-SECRET-4f9a", false).await;
    let s = sink(&m.url, Some(TOKEN), 1);
    check_sink(&s, |_| async { None }).await;

    let reqs = m.reqs.lock().unwrap();
    assert!(!reqs.is_empty());
    for (head, body) in reqs.iter() {
        assert!(
            head.contains(&format!("authorization: bearer {}", TOKEN.to_lowercase())),
            "{head}"
        );
        assert!(!String::from_utf8_lossy(body).contains(TOKEN));
    }
    assert!(!format!("{s:?}").contains(TOKEN));
    let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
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
