//! Long-lived child process that exchanges NDJSON v1 lines on stdin/stdout (protocol documented
//! in `predictor/worker.py`).
//!
//! One request runs at a time. A request that times out, gets an invalid reply, finds the worker
//! dead, or is dropped mid-flight kills the worker so the next request starts a new one; dropping
//! [`RowsWorker`] kills it too. Only the direct child is killed (no process group, on Windows as
//! on Unix), so a worker must not leave subprocesses.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use mallops_core::Error;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

/// Bytes of worker stderr kept for error messages (the most recent ones).
const STDERR_TAIL: usize = 4 * 1024;
/// Longest accepted protocol line; a longer one is a protocol violation.
const MAX_LINE: u64 = 64 << 20;
/// How long to wait for the stderr reader after the worker dies, to report its last words.
const STDERR_DRAIN: Duration = Duration::from_secs(1);

/// How to (re)start a worker.
pub(crate) struct WorkerSpec {
    pub(crate) argv: Vec<String>,
    pub(crate) cwd: PathBuf,
    /// The whole environment of the process: nothing is inherited, not even `PATH`.
    pub(crate) env: Vec<(String, String)>,
    pub(crate) timeout: Duration,
}

/// A running worker that sent `ready`. Dropping it kills the process.
struct Worker {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_tail: Arc<std::sync::Mutex<Vec<u8>>>,
    stderr_task: JoinHandle<()>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stderr_task.abort();
    }
}

impl Worker {
    /// Spawns the worker and waits (bounded by `spec.timeout`) for its `ready` line.
    async fn spawn(spec: &WorkerSpec) -> Result<Self, Error> {
        let Some((program, args)) = spec.argv.split_first() else {
            return Err(Error::Runtime("worker command must not be empty".into()));
        };
        let mut child = Command::new(program)
            .args(args)
            .current_dir(&spec.cwd)
            .env_clear()
            .envs(spec.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| Error::Runtime(format!("failed to spawn `{program}`: {e}")))?;
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return Err(Error::Runtime("worker pipes unavailable".into()));
        };
        let stderr_tail = Arc::default();
        let stderr_task = tokio::spawn(keep_tail(stderr, Arc::clone(&stderr_tail)));
        let mut worker = Self {
            _child: child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr_tail,
            stderr_task,
        };
        let ready = tokio::time::timeout(spec.timeout, worker.read_line())
            .await
            .map_err(|_| {
                Error::Runtime(format!(
                    "worker handshake timed out after {:?}",
                    spec.timeout
                ))
            })??;
        if ready != json!({"v": 1, "type": "ready"}) {
            return Err(Error::Runtime(format!(
                "worker sent {ready} instead of {{\"v\":1,\"type\":\"ready\"}}"
            )));
        }
        Ok(worker)
    }

    /// Writes `request` and reads the reply, which must carry `id`.
    async fn exchange(&mut self, request: &[u8], id: u64) -> Result<Value, Error> {
        if self.stdin.write_all(request).await.is_err() || self.stdin.flush().await.is_err() {
            return Err(self.died().await);
        }
        let reply = self.read_line().await?;
        match reply.get("id") {
            Some(got) if *got == json!(id) => Ok(reply),
            got => Err(Error::Runtime(format!(
                "worker answered id {}, expected {id}",
                got.unwrap_or(&Value::Null)
            ))),
        }
    }

    /// Reads one protocol line.
    async fn read_line(&mut self) -> Result<Value, Error> {
        let mut line = Vec::new();
        let read = (&mut self.stdout)
            .take(MAX_LINE)
            .read_until(b'\n', &mut line)
            .await;
        if read.is_err() || !line.ends_with(b"\n") {
            if line.len() as u64 == MAX_LINE {
                return Err(Error::Runtime(format!(
                    "worker line longer than {MAX_LINE} bytes"
                )));
            }
            return Err(self.died().await);
        }
        serde_json::from_slice(&line)
            .map_err(|e| Error::Runtime(format!("invalid worker line: {e}")))
    }

    /// The error for a worker that closed its pipes, with the tail of its stderr. Call once.
    async fn died(&mut self) -> Error {
        let _ = tokio::time::timeout(STDERR_DRAIN, &mut self.stderr_task).await;
        let tail = self
            .stderr_tail
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Error::Runtime(format!(
            "worker exited unexpectedly; stderr: {}",
            String::from_utf8_lossy(&tail).trim_end()
        ))
    }
}

/// Reads `stderr` to EOF keeping only its last [`STDERR_TAIL`] bytes in `tail`.
async fn keep_tail(mut stderr: ChildStderr, tail: Arc<std::sync::Mutex<Vec<u8>>>) {
    let mut chunk = [0; 1024];
    while let Ok(n @ 1..) = stderr.read(&mut chunk).await {
        let mut tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
        tail.extend_from_slice(&chunk[..n]);
        let excess = tail.len().saturating_sub(STDERR_TAIL);
        tail.drain(..excess);
    }
}

/// A long-lived worker; restarted on the next request after a failure.
pub(crate) struct RowsWorker {
    spec: WorkerSpec,
    // ponytail: one worker, requests serialized; a pool of workers if throughput matters.
    worker: Mutex<Option<Worker>>,
    next_id: AtomicU64,
}

impl RowsWorker {
    /// Spawns the first worker process and waits for its `ready` line.
    pub(crate) async fn start(spec: WorkerSpec) -> Result<Self, Error> {
        let worker = Worker::spawn(&spec).await?;
        Ok(Self {
            spec,
            worker: Mutex::new(Some(worker)),
            next_id: AtomicU64::new(0),
        })
    }

    /// Sends `predict` (or `predict_batch` with an array `payload`) and returns the reply's
    /// `output` (`outputs`, checked to have one item per input).
    pub(crate) async fn call(&self, batch: bool, payload: Value) -> Result<Value, Error> {
        let (kind, field, reply_field) = if batch {
            ("predict_batch", "inputs", "outputs")
        } else {
            ("predict", "input", "output")
        };
        let expected = payload.as_array().map(Vec::len).filter(|_| batch);
        let mut slot = self.worker.lock().await;
        // Taken before writing: only a complete, valid reply puts it back. On any other outcome,
        // this future being dropped included, the worker is dropped, which kills it.
        let mut worker = match slot.take() {
            Some(worker) => worker,
            None => Worker::spawn(&self.spec).await?,
        };
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut request = json!({"id": id, "type": kind});
        request[field] = payload;
        let mut request = serde_json::to_vec(&request)
            .map_err(|e| Error::Runtime(format!("cannot encode request: {e}")))?;
        request.push(b'\n');
        let mut reply = tokio::time::timeout(self.spec.timeout, worker.exchange(&request, id))
            .await
            .map_err(|_| Error::Runtime(format!("timed out after {:?}", self.spec.timeout)))??;
        let invalid = || Error::Runtime(format!("invalid worker reply to `{kind}`"));
        let result = match reply.get("ok") {
            Some(Value::Bool(true)) => {
                let out = reply
                    .get_mut(reply_field)
                    .map(Value::take)
                    .ok_or_else(invalid)?;
                if expected.is_some() && out.as_array().map(Vec::len) != expected {
                    return Err(invalid());
                }
                Ok(out)
            }
            Some(Value::Bool(false)) => Err(Error::Runtime(format!(
                "worker error: {}",
                reply.get("error").and_then(Value::as_str).unwrap_or("")
            ))),
            _ => return Err(invalid()),
        };
        *slot = Some(worker);
        result
    }
}
