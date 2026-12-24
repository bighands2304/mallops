//! Runs started by `mallops api` (issue #201, ADR-0014 D4): each one is a `mallops run` child of
//! this binary, one at a time. Its progress is kept in memory, so a late subscriber gets a replay.
//!
//! The child's stdin is the cancel channel: closing it is Ctrl-C for the run, on every OS, and it
//! also closes if this process dies.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::stream::{Stream, unfold};
use mallops_core::config::PipelineConfig;
use mallops_core::{ArtifactStore, CancelSource, RelPath, RunId};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use super::{Api, ApiError, blocking, load_config, open_read_store, optional_body, run_not_found};
use crate::run::{base_dir, events_source, require_persistent};

/// Log bytes kept per run.
const MAX_LOG: usize = 1 << 20;
/// Fixed cost of a kept log line, so empty lines count too.
const LINE_COST: usize = 64;
/// A longer line is split.
const MAX_LINE: u64 = 64 << 10;
/// Runs whose events are kept.
const KEEP_RUNS: usize = 16;
/// From the cancel to `kill` (short in the unit test of the kill).
const CANCEL_GRACE: Duration = Duration::from_millis(if cfg!(test) { 200 } else { 10_000 });
/// Wait for the last output and node events of an exited run.
const DRAIN: Duration = Duration::from_secs(2);
/// Interval between two reads of the lineage.
const POLL: Duration = Duration::from_millis(500);

/// One Server-Sent Event of `GET /v1/runs/{id}/events`: `event` is its SSE event name, `data` its
/// JSON data. `finished` is the last one.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
pub(super) enum RunEvent {
    /// The run started.
    Status {
        /// `running`.
        status: &'static str,
    },
    /// A line printed by the run.
    Log {
        /// `stdout` or `stderr`.
        stream: &'static str,
        line: String,
    },
    /// A node changed status (only with a `json` or `sqlite` lineage sink).
    Node {
        node: String,
        /// `running`, `succeeded`, `failed`, `skipped` or `cancelled`.
        status: String,
    },
    /// The run ended.
    Finished {
        /// `succeeded`, `failed` or `cancelled`.
        status: &'static str,
        /// `null` when the process was killed.
        exit_code: Option<i32>,
    },
}

impl RunEvent {
    /// What the event counts towards [`MAX_LOG`]: 0 for anything but a log line.
    fn log_size(&self) -> usize {
        match self {
            Self::Log { line, .. } => line.len() + LINE_COST,
            _ => 0,
        }
    }
}

/// The events of a run, numbered from 0.
#[derive(Default)]
struct Buffer {
    events: VecDeque<(u64, RunEvent)>,
    next: u64,
    log_size: usize,
    finished: bool,
}

impl Buffer {
    fn push(&mut self, event: RunEvent) {
        self.log_size += event.log_size();
        self.finished |= matches!(event, RunEvent::Finished { .. });
        self.events.push_back((self.next, event));
        self.next += 1;
        // ponytail: logs live in memory, the oldest lines go first past the cap (a gap in the SSE
        // ids); upgrade: a log file per run.
        while self.log_size > MAX_LOG {
            let Some(i) = self.events.iter().position(|(_, e)| e.log_size() > 0) else {
                break;
            };
            if let Some((_, e)) = self.events.remove(i) {
                self.log_size -= e.log_size();
            }
        }
    }

    /// The first kept event with number `from` or higher.
    fn at(&self, from: u64) -> Option<&(u64, RunEvent)> {
        self.events
            .get(self.events.partition_point(|(n, _)| *n < from))
    }
}

pub(super) struct ApiRun {
    pub(super) id: RunId,
    buffer: watch::Sender<Buffer>,
    pub(super) cancel: CancelSource,
}

impl ApiRun {
    fn new(id: RunId) -> Self {
        Self {
            id,
            buffer: watch::Sender::default(),
            cancel: CancelSource::new(),
        }
    }

    fn push(&self, event: RunEvent) {
        self.buffer.send_modify(|b| b.push(event));
    }

    fn active(&self) -> bool {
        !self.buffer.borrow().finished
    }

    /// Waits for the end of the run: its `finished` status.
    pub(super) async fn ended(&self) -> &'static str {
        let mut rx = self.buffer.subscribe();
        let Ok(buffer) = rx.wait_for(|b| b.finished).await else {
            return "unknown";
        };
        match buffer.events.back() {
            Some((_, RunEvent::Finished { status, .. })) => status,
            _ => "unknown",
        }
    }
}

/// The runs started by this process, oldest first; at most one is active.
#[derive(Default)]
pub(super) struct Runs(Mutex<Started>);

#[derive(Default)]
struct Started {
    /// Shutting down: no new runs.
    closed: bool,
    runs: VecDeque<Arc<ApiRun>>,
}

impl Runs {
    fn lock(&self) -> MutexGuard<'_, Started> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn active(&self) -> Option<Arc<ApiRun>> {
        self.lock().runs.iter().find(|r| r.active()).cloned()
    }

    /// Waits until no run is active.
    pub(super) async fn idle(&self) {
        while let Some(run) = self.active() {
            run.ended().await;
        }
    }

    /// Starts the run whose process `spawn` creates: `409 run_active` while another one is active,
    /// `503 shutting_down` once [`Runs::shutdown`] began.
    pub(super) fn start(
        &self,
        feed: Option<NodeFeed>,
        spawn: impl FnOnce(RunId) -> std::io::Result<Child>,
    ) -> Result<Arc<ApiRun>, ApiError> {
        // Held from the check to the insert.
        let mut st = self.lock();
        if st.closed {
            let msg = "the API is shutting down";
            return Err(ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "shutting_down",
                msg,
            ));
        }
        if let Some(r) = st.runs.iter().find(|r| r.active()) {
            let msg = format!("run {} is still active", r.id);
            return Err(ApiError::new(StatusCode::CONFLICT, "run_active", msg));
        }
        let id = RunId::new();
        let child =
            spawn(id).map_err(|e| ApiError::internal(format!("cannot start the run: {e}")))?;
        let run = Arc::new(ApiRun::new(id));
        run.push(RunEvent::Status { status: "running" });
        if st.runs.len() == KEEP_RUNS {
            st.runs.pop_front();
        }
        st.runs.push_back(Arc::clone(&run));
        tokio::spawn(supervise(Arc::clone(&run), child, feed));
        Ok(run)
    }

    fn get(&self, id: &str) -> Result<Arc<ApiRun>, ApiError> {
        let parsed: Option<RunId> = id.parse().ok();
        let st = self.lock();
        let run = st.runs.iter().find(|r| Some(r.id) == parsed);
        run.cloned()
            .ok_or_else(|| run_not_found(&format!("{id} (not started by this API process)")))
    }

    /// Refuses new runs, cancels the active one and waits for its end (bounded by
    /// [`CANCEL_GRACE`] and [`DRAIN`]).
    pub(super) async fn shutdown(&self) {
        let active = {
            let mut st = self.lock();
            st.closed = true;
            st.runs.iter().find(|r| r.active()).cloned()
        };
        if let Some(run) = active {
            run.cancel.cancel();
            let _ = run.buffer.subscribe().wait_for(|b| b.finished).await;
        }
    }
}

/// `POST /v1/runs` body: the flags of `mallops run`.
#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct StartBody {
    jobs: Option<usize>,
    #[serde(default)]
    no_cache: bool,
}

/// `POST /v1/runs` and `POST /v1/runs/{id}/cancel`.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct RunRef {
    /// Run id, as in `GET /v1/runs`.
    id: String,
}

/// `202` with the id of `run`.
fn accepted(run: &ApiRun) -> (StatusCode, Json<RunRef>) {
    let id = run.id.to_string();
    (StatusCode::ACCEPTED, Json(RunRef { id }))
}

/// `POST /v1/runs`: starts `mallops run`, `409 run_active` while another one is active.
pub(super) async fn start(
    State(api): State<Arc<Api>>,
    body: Bytes,
) -> Result<(StatusCode, Json<RunRef>), ApiError> {
    let req: StartBody = optional_body(&body)?;
    let run = start_run(&api, req, false).await?;
    Ok(accepted(&run))
}

/// Starts `mallops run` on the pipeline file; with `wait_lock` it waits for a locked pipeline.
pub(super) async fn start_run(
    api: &Api,
    req: StartBody,
    wait_lock: bool,
) -> Result<Arc<ApiRun>, ApiError> {
    let file = api.file.clone();
    let feed = blocking(move || NodeFeed::new(&file)).await?;
    api.runs
        .start(feed, |id| spawn(&api.file, &req, id, wait_lock))
}

fn spawn(file: &Path, req: &StartBody, id: RunId, wait_lock: bool) -> std::io::Result<Child> {
    let mut cmd = Command::new(std::env::current_exe()?);
    cmd.arg("-f").arg(file).arg("run");
    if let Some(n) = req.jobs {
        cmd.arg("--jobs").arg(n.to_string());
    }
    if req.no_cache {
        cmd.arg("--no-cache");
    }
    if wait_lock {
        cmd.arg("--wait-lock");
    }
    cmd.args(["--run-id", &id.to_string(), "--cancel-on-stdin-close"])
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Own process group: a terminal Ctrl-C reaches only the API, which cancels the run.
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(windows)]
    cmd.creation_flags(0x0000_0200); // CREATE_NEW_PROCESS_GROUP
    cmd.spawn()
}

/// Follows `child` to its end: output, node events, cancel, then `finished`.
async fn supervise(run: Arc<ApiRun>, mut child: Child, mut feed: Option<NodeFeed>) {
    // Taken out because `Child::wait` closes a stdin it still owns, and that cancels the run.
    let stdin = child.stdin.take();
    let mut readers = JoinSet::new();
    if let Some(s) = child.stdout.take() {
        readers.spawn(read_lines(Arc::clone(&run), "stdout", s));
    }
    if let Some(s) = child.stderr.take() {
        readers.spawn(read_lines(Arc::clone(&run), "stderr", s));
    }
    let cancel = run.cancel.token();
    // The exit status, and whether the cancel came before it: one that arrives later (while the
    // output is drained) does not turn a failed run into a cancelled one.
    let exit = async {
        tokio::select! {
            biased;
            s = child.wait() => return (s, false),
            () = cancel.cancelled() => {}
        }
        drop(stdin);
        if let Ok(s) = timeout(CANCEL_GRACE, child.wait()).await {
            return (s, true);
        }
        // ponytail: kills only the `mallops run` process, not what it started (`std/external`
        // stops its own on the cancel); upgrade: kill the process group if that leaves orphans.
        let _ = child.start_kill();
        (child.wait().await, true)
    };
    // Never ends: only the exit does.
    let feeding = async {
        match &mut feed {
            Some(f) => loop {
                sleep(POLL).await;
                f.poll(&run).await;
            },
            None => std::future::pending::<Infallible>().await,
        }
    };
    let (exit, cancelled) = tokio::select! {
        s = exit => s,
        never = feeding => match never {},
    };
    // Bounded: a process the run left behind can hold its pipes open.
    let _ = timeout(DRAIN, async {
        while readers.join_next().await.is_some() {}
    })
    .await;
    drop(readers);
    if let Some(f) = &mut feed {
        let _ = timeout(DRAIN, f.poll(&run)).await;
    }
    let exit = exit
        .inspect_err(|e| eprintln!("warning: run {}: {e}", run.id))
        .ok();
    let status = if exit.is_some_and(|s| s.success()) {
        "succeeded"
    } else if cancelled {
        "cancelled"
    } else {
        "failed"
    };
    run.push(RunEvent::Finished {
        status,
        exit_code: exit.and_then(|s| s.code()),
    });
}

/// Pushes every line of `src` as a `log` event of `stream`.
async fn read_lines(run: Arc<ApiRun>, stream: &'static str, src: impl AsyncRead + Unpin) {
    let mut src = BufReader::new(src);
    let mut buf = Vec::new();
    while let Ok(1..) = (&mut src).take(MAX_LINE).read_until(b'\n', &mut buf).await {
        let line = String::from_utf8_lossy(&buf);
        let line = line.trim_end_matches(['\r', '\n']).to_owned();
        run.push(RunEvent::Log { stream, line });
        buf.clear();
    }
}

/// Reads the node events of a run from the lineage, the source of `runs list`.
pub(super) struct NodeFeed {
    file: PathBuf,
    cfg: Arc<PipelineConfig>,
    /// The `sqlite` database; `None` = the `json` document in the store.
    sqlite: Option<PathBuf>,
    /// Opened once it exists: the first run creates it.
    store: Option<Arc<dyn ArtifactStore>>,
    /// Lineage events of the run already read.
    seen: usize,
}

impl NodeFeed {
    /// `None` when the pipeline has no readable `json` or `sqlite` sink: the `json` document of a
    /// `memory` store stays in the run's process (an invalid file fails the run, which logs why).
    fn new(file: &Path) -> Option<Self> {
        let cfg = load_config(file, true).ok()?;
        let sqlite = events_source(&cfg, "runs").ok()?;
        if sqlite.is_none() {
            require_persistent(&cfg, "runs").ok()?;
        }
        Some(Self {
            file: file.to_owned(),
            sqlite: sqlite.map(|p| base_dir(file).join(p)),
            cfg: Arc::new(cfg),
            store: None,
            seen: 0,
        })
    }

    /// Pushes the node events recorded since the last call; a failed read is retried by the next.
    async fn poll(&mut self, run: &ApiRun) {
        let Some(events) = self.read(run.id).await else {
            return;
        };
        for ev in events.get(self.seen..).unwrap_or_default() {
            let status = match ev["event"].as_str() {
                Some("block_started") => Some("running"),
                Some("block_finished") => ev["status"].as_str(),
                _ => None,
            };
            if let (Some(node), Some(status)) = (ev["node"].as_str(), status) {
                run.push(RunEvent::Node {
                    node: node.to_owned(),
                    status: status.to_owned(),
                });
            }
        }
        self.seen = self.seen.max(events.len());
    }

    /// Every lineage event of run `id` so far.
    async fn read(&mut self, id: RunId) -> Option<Vec<Value>> {
        if let Some(db) = self.sqlite.clone() {
            // ponytail: reads the whole database on every poll; upgrade: filter by run in
            // `mallops_std::read_events`.
            let bodies = blocking(move || mallops_std::read_events(&db)).await.ok()?;
            let id = id.to_string();
            let events = bodies.ok()?.into_iter();
            return Some(
                events
                    .filter(|b| b.contains(&id))
                    .filter_map(|b| serde_json::from_str::<Value>(&b).ok())
                    .filter(|e| e["run"] == id.as_str())
                    .collect(),
            );
        }
        if self.store.is_none() {
            let (file, cfg) = (self.file.clone(), Arc::clone(&self.cfg));
            self.store = blocking(move || open_read_store(&file, &cfg))
                .await
                .and_then(|r| r)
                .ok()?;
        }
        let key = RelPath::parse(&format!("runs/{id}/lineage.json")).ok()?;
        let doc = self.store.as_ref()?.get_meta(&key).await.ok()??;
        match serde_json::from_slice::<Value>(&doc).ok()?["events"].take() {
            Value::Array(events) => Some(events),
            _ => None,
        }
    }
}

/// `GET /v1/runs/{id}/events`: the events of a run started by this process, from the first one,
/// until `finished`.
pub(super) async fn events(
    State(api): State<Arc<Api>>,
    UrlPath(id): UrlPath<String>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let rx = api.runs.get(&id)?.buffer.subscribe();
    let stream = unfold(Some((rx, 0)), |state| async move {
        let (mut rx, from) = state?;
        loop {
            let next = rx.borrow_and_update().at(from).map(|(n, e)| {
                let last = matches!(e, RunEvent::Finished { .. });
                (*n, last, serde_json::to_value(e).unwrap_or_default())
            });
            if let Some((n, last, e)) = next {
                let event = Event::default()
                    .id(n.to_string())
                    .event(e["event"].as_str().unwrap_or_default())
                    .data(e["data"].to_string());
                return Some((Ok(event), (!last).then_some((rx, n + 1))));
            }
            rx.changed().await.ok()?;
        }
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

/// `POST /v1/runs/{id}/cancel`: Ctrl-C on the run, `409 run_not_active` once it ended. The end is
/// the `finished` event.
pub(super) async fn cancel(
    State(api): State<Arc<Api>>,
    UrlPath(id): UrlPath<String>,
) -> Result<(StatusCode, Json<RunRef>), ApiError> {
    let run = api.runs.get(&id)?;
    if !run.active() {
        let msg = format!("run {id} already ended");
        return Err(ApiError::new(StatusCode::CONFLICT, "run_not_active", msg));
    }
    run.cancel.cancel();
    Ok(accepted(&run))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_drops_the_oldest_log_lines_only() {
        let mut b = Buffer::default();
        b.push(RunEvent::Status { status: "running" });
        for _ in 0..3 {
            b.push(RunEvent::Log {
                stream: "stdout",
                line: "x".repeat(MAX_LOG / 2 - LINE_COST),
            });
        }
        let kept: Vec<u64> = b.events.iter().map(|(n, _)| *n).collect();
        assert_eq!(kept, [0, 2, 3]);
        assert_eq!(b.log_size, MAX_LOG);
        // A subscriber waiting for the dropped line goes on with the next one.
        assert_eq!(b.at(1).map(|(n, _)| *n), Some(2));
        assert!(b.at(4).is_none() && !b.finished);
    }

    /// Not a test: the child of the next one, which never looks at its stdin.
    #[test]
    #[ignore = "helper process"]
    fn child_ignores_stdin() {
        std::thread::sleep(Duration::from_secs(60));
    }

    #[test]
    fn a_run_that_ignores_the_cancel_is_killed_after_the_grace() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let child = Command::new(std::env::current_exe().unwrap())
                .args(["child_ignores_stdin", "--ignored"])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            assert_eq!(end_status(child).await, "cancelled");
        });
    }

    /// The `finished` status of `child` when the cancel is already there.
    async fn end_status(child: Child) -> &'static str {
        let run = Arc::new(ApiRun::new(RunId::new()));
        run.cancel.cancel();
        let end = supervise(Arc::clone(&run), child, None);
        timeout(Duration::from_secs(30), end).await.unwrap();
        match run.buffer.borrow().events.back() {
            Some((_, RunEvent::Finished { status, .. })) => status,
            _ => "not finished",
        }
    }

    #[test]
    fn a_cancel_after_the_exit_does_not_change_a_failure() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .arg("--no-such-flag")
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            assert!(!child.wait().await.unwrap().success());
            assert_eq!(end_status(child).await, "failed");
        });
    }

    #[test]
    fn no_node_feed_for_a_json_sink_on_a_memory_store() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mallops.yaml");
        let feed = |sink: &str| {
            let yaml = format!(
                "version: 1\nname: p\nstore: {{ kind: memory }}\nlineage:\n  - {sink}\n\
                 blocks:\n  a: {{ use: core/noop }}\n"
            );
            std::fs::write(&file, yaml).unwrap();
            NodeFeed::new(&file).is_some()
        };
        assert!(!feed("sink: json"));
        assert!(feed("{ sink: sqlite, with: { path: l.db } }"));
    }
}
