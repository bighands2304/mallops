//! Long-lived child process that exchanges NDJSON v1 lines on stdin/stdout (protocol documented
//! in `predictor/worker.py` and ADR-0024 D10).
//!
//! One request runs at a time. A request that times out, gets an invalid reply, finds the worker
//! dead, or is dropped mid-flight kills the worker so the next request starts a new one; dropping
//! [`RowsWorker`] kills it too. On Unix the child starts in its own process group so `SIGTERM` /
//! `Ctrl-C` sent to the server's group does not kill a worker with requests in flight. Only the
//! direct child is killed on failure or drop (on Windows as on Unix), so a worker must not leave
//! subprocesses. If the server dies with `SIGKILL`, the worker exits when it reads EOF on stdin;
//! a blocked worker may survive.

#![cfg_attr(
    not(any(feature = "predict-external", feature = "serve-http", all(test, unix))),
    expect(dead_code, reason = "used by `std/predict.batch` (#293)")
)]

use std::future::Future;
use std::path::PathBuf;
use std::pin::pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::task::Poll;
use std::time::Duration;

use mallops_core::{CancelToken, Error};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, MutexGuard};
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
    /// Secret values, masked as `***` in every error text coming out of [`RowsWorker`].
    pub(crate) secrets: Vec<String>,
}

/// Why a [`RowsWorker::call`] failed.
#[derive(Debug)]
pub(crate) enum CallError {
    /// The worker refused row `index` of the batch (`reject`); it keeps running.
    Rejected { index: usize, message: String },
    /// The worker reported an application error (`error`); it keeps running.
    /// Its message may be returned to callers (unlike crash stderr, which stays in logs).
    Worker(String),
    /// Anything else: timeout, invalid reply, dead worker, cancellation, I/O error.
    Failed(Error),
}

impl From<Error> for CallError {
    fn from(e: Error) -> Self {
        Self::Failed(e)
    }
}

impl From<CallError> for Error {
    fn from(e: CallError) -> Self {
        match e {
            CallError::Rejected { index, message } => {
                Self::Runtime(format!("worker rejected row {index}: {message}"))
            }
            CallError::Worker(message) => Self::Runtime(format!("worker error: {message}")),
            CallError::Failed(e) => e,
        }
    }
}

/// Masks secret values in text.
struct Redactor(Vec<String>);

impl Redactor {
    /// Ignores empty values, also includes each value's trimmed form when non-empty (so a secret
    /// with a trailing newline still masks its body), and tries the longest first so a secret
    /// containing another one is masked whole.
    fn new(secrets: &[String]) -> Self {
        let mut values = Vec::with_capacity(secrets.len());
        for s in secrets {
            if !s.is_empty() {
                values.push(s.clone());
            }
            let trimmed = s.trim();
            if !trimmed.is_empty() && trimmed != s {
                values.push(trimmed.to_owned());
            }
        }
        values.sort_by_key(|s| std::cmp::Reverse(s.len()));
        values.dedup();
        Self(values)
    }

    fn apply(&self, text: &str) -> String {
        self.0
            .iter()
            .fold(text.to_owned(), |text, s| text.replace(s, "***"))
    }

    /// For text whose start was cut off: drops a leading proper suffix of a secret (and the
    /// replacement chars of a split character), which `apply` cannot recognize.
    fn drop_cut_prefix(&self, text: &str) -> String {
        let text = text.trim_start_matches(char::REPLACEMENT_CHARACTER);
        let cut = self
            .0
            .iter()
            .flat_map(|s| {
                (1..s.len())
                    .filter(|&i| s.is_char_boundary(i) && text.starts_with(&s[i..]))
                    .map(|i| s.len() - i)
            })
            .max()
            .unwrap_or(0);
        text[cut..].to_owned()
    }

    fn error(&self, e: Error) -> Error {
        match e {
            Error::Runtime(m) => Error::Runtime(self.apply(&m)),
            e => e,
        }
    }
}

/// The last bytes of the worker's stderr.
#[derive(Default)]
struct Tail {
    bytes: Vec<u8>,
    /// Whether older bytes were dropped.
    cut: bool,
}

/// A running worker that sent `ready`. Dropping it kills the process.
struct Worker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_tail: Arc<std::sync::Mutex<Tail>>,
    stderr_task: JoinHandle<()>,
    redactor: Arc<Redactor>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stderr_task.abort();
    }
}

impl Worker {
    /// Spawns the worker and waits (bounded by `spec.timeout`) for its `ready` line.
    async fn spawn(spec: &WorkerSpec, redactor: &Arc<Redactor>) -> Result<Self, Error> {
        let Some((program, args)) = spec.argv.split_first() else {
            return Err(Error::Runtime("worker command must not be empty".into()));
        };
        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(&spec.cwd)
            .env_clear()
            .envs(spec.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd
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
            child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr_tail,
            stderr_task,
            redactor: Arc::clone(redactor),
        };
        let ready = tokio::time::timeout(spec.timeout, worker.read_line())
            .await
            .map_err(|_| {
                Error::Runtime(format!(
                    "worker handshake timed out after {:?}",
                    spec.timeout
                ))
            })??;
        // Extra fields are fine. The line is not echoed: it may repeat a secret.
        if ready.get("v") != Some(&json!(1)) || ready.get("type") != Some(&json!("ready")) {
            return Err(Error::Runtime(
                "worker did not send {\"v\":1,\"type\":\"ready\"} first".into(),
            ));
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
            // The id is not echoed unless numeric: it may repeat a secret.
            got => Err(Error::Runtime(match got.and_then(Value::as_u64) {
                Some(got) => format!("worker answered id {got}, expected {id}"),
                None => format!("worker answered a missing or non-numeric id, expected {id}"),
            })),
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
        tokio::task::spawn_blocking(move || {
            serde_json::from_slice(&line)
                .map_err(|e| Error::Runtime(format!("invalid worker line: {e}")))
        })
        .await
        .map_err(|e| Error::Runtime(format!("decode task: {e}")))?
    }

    /// The error for a worker that closed its pipes, with the tail of its stderr. Call once.
    async fn died(&mut self) -> Error {
        let _ = tokio::time::timeout(STDERR_DRAIN, &mut self.stderr_task).await;
        let tail = self
            .stderr_tail
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let text = self.redactor.apply(&String::from_utf8_lossy(&tail.bytes));
        let text = if tail.cut {
            self.redactor.drop_cut_prefix(&text)
        } else {
            text
        };
        Error::Runtime(format!(
            "worker exited unexpectedly; stderr: {}",
            text.trim_end()
        ))
    }
}

/// Reads `stderr` to EOF keeping only its last [`STDERR_TAIL`] bytes in `tail`.
async fn keep_tail(mut stderr: ChildStderr, tail: Arc<std::sync::Mutex<Tail>>) {
    let mut chunk = [0; 1024];
    while let Ok(n @ 1..) = stderr.read(&mut chunk).await {
        let mut tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
        tail.bytes.extend_from_slice(&chunk[..n]);
        let excess = tail.bytes.len().saturating_sub(STDERR_TAIL);
        tail.bytes.drain(..excess);
        tail.cut |= excess > 0;
    }
}

/// Acquires `mutex`, or returns [`Error::Cancelled`] immediately if `cancel` fires first.
async fn lock_or_cancel<'a, T>(
    mutex: &'a Mutex<T>,
    cancel: Option<&CancelToken>,
) -> Result<MutexGuard<'a, T>, Error> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        return Err(Error::Cancelled);
    }
    let Some(cancel) = cancel else {
        return Ok(mutex.lock().await);
    };
    // ponytail: hand-rolled select, `tokio::select!` needs the `macros` feature.
    let mut lock = pin!(mutex.lock());
    let mut cancelled = pin!(cancel.cancelled());
    std::future::poll_fn(|cx| {
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Error::Cancelled));
        }
        lock.as_mut().poll(cx).map(Ok)
    })
    .await
}

/// A long-lived worker; restarted on the next request after a failure.
pub(crate) struct RowsWorker {
    spec: WorkerSpec,
    redactor: Arc<Redactor>,
    // ponytail: one worker, requests serialized; a pool of workers if throughput matters.
    worker: Mutex<Option<Worker>>,
    next_id: AtomicU64,
}

impl RowsWorker {
    /// Spawns the first worker process and waits for its `ready` line.
    pub(crate) async fn start(spec: WorkerSpec) -> Result<Self, Error> {
        let redactor = Arc::new(Redactor::new(&spec.secrets));
        let worker = Worker::spawn(&spec, &redactor)
            .await
            .map_err(|e| redactor.error(e))?;
        Ok(Self {
            spec,
            redactor,
            worker: Mutex::new(Some(worker)),
            next_id: AtomicU64::new(0),
        })
    }

    /// Sends `predict` (or `predict_batch` with an array `payload`) and returns the reply's
    /// `output` (`outputs`, checked to have one item per input). Secrets are masked in every
    /// error text. A valid `reject` or `error` reply keeps the worker; an invalid one kills it.
    ///
    /// If `cancel` fires while waiting for the lock (or before writing, including after a
    /// worker restart), returns [`CallError::Failed`]`(`[`Error::Cancelled`]`)` without sending
    /// anything and keeps the worker alive. Once written, a request is not interrupted by
    /// `cancel`.
    pub(crate) async fn call(
        &self,
        batch: bool,
        payload: Value,
        cancel: Option<&CancelToken>,
    ) -> Result<Value, CallError> {
        self.call_unredacted(batch, payload, cancel)
            .await
            .map_err(|e| match e {
                CallError::Rejected { index, message } => CallError::Rejected {
                    index,
                    message: self.redactor.apply(&message),
                },
                CallError::Worker(message) => CallError::Worker(self.redactor.apply(&message)),
                CallError::Failed(e) => CallError::Failed(self.redactor.error(e)),
            })
    }

    async fn call_unredacted(
        &self,
        batch: bool,
        payload: Value,
        cancel: Option<&CancelToken>,
    ) -> Result<Value, CallError> {
        let (kind, field, reply_field) = if batch {
            ("predict_batch", "inputs", "outputs")
        } else {
            ("predict", "input", "output")
        };
        let expected = payload.as_array().map(Vec::len).filter(|_| batch);
        let mut slot = lock_or_cancel(&self.worker, cancel).await?;
        // Taken before writing: only a complete, valid reply (or pre-write cancellation) puts it
        // back. On any other outcome, this future being dropped included, the worker is dropped,
        // which kills it. If the idle worker exited on its own, start a fresh one before writing.
        let live = slot
            .take()
            .and_then(|mut w| matches!(w.child.try_wait(), Ok(None)).then_some(w));
        let worker = match live {
            Some(worker) => worker,
            None => Worker::spawn(&self.spec, &self.redactor).await?,
        };
        if cancel.is_some_and(CancelToken::is_cancelled) {
            *slot = Some(worker);
            return Err(Error::Cancelled.into());
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // Keep the live worker in the slot while encoding off the runtime, so a drop during
        // encoding does not kill an idle worker.
        *slot = Some(worker);
        let request = tokio::task::spawn_blocking(move || {
            let mut request = json!({"id": id, "type": kind});
            request[field] = payload;
            let mut bytes = serde_json::to_vec(&request)
                .map_err(|e| Error::Runtime(format!("cannot encode request: {e}")))?;
            bytes.push(b'\n');
            Ok::<_, Error>(bytes)
        })
        .await
        .map_err(|e| Error::Runtime(format!("encode task: {e}")))??;
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(Error::Cancelled.into());
        }
        let Some(mut worker) = slot.take() else {
            return Err(Error::Runtime("worker disappeared".into()).into());
        };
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
                    return Err(invalid().into());
                }
                Ok(out)
            }
            Some(Value::Bool(false)) => match (reply.get("reject"), reply.get("error")) {
                (None, Some(Value::String(error))) => Err(CallError::Worker(error.clone())),
                (Some(reject), None) => {
                    let index = reject.get("index").and_then(Value::as_u64);
                    let index = index.and_then(|i| usize::try_from(i).ok());
                    let message = reject.get("message").and_then(Value::as_str);
                    match (index.filter(|&i| i < expected.unwrap_or(1)), message) {
                        (Some(index), Some(message)) => Err(CallError::Rejected {
                            index,
                            message: message.to_owned(),
                        }),
                        _ => return Err(invalid().into()),
                    }
                }
                _ => return Err(invalid().into()),
            },
            _ => return Err(invalid().into()),
        };
        *slot = Some(worker);
        result
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::time::Instant;

    use mallops_core::CancelSource;

    use super::*;

    const READY: &str = r#"echo '{"v":1,"type":"ready"}'"#;

    /// Loop in `/bin/sh` that extracts `"id"` from each JSON line and prints `body` with `$id`
    /// and `$$` (pid) expanded.
    fn sh_loop(body: &str) -> String {
        format!(
            r#"{READY}; while IFS= read -r line; do id=$(printf '%s' "$line" | sed 's/.*"id":\([0-9]*\).*/\1/'); {body}; done"#
        )
    }

    fn path_env() -> Vec<(String, String)> {
        std::env::var("PATH")
            .map(|p| vec![("PATH".into(), p)])
            .unwrap_or_default()
    }

    fn spec(script: String, secrets: &[&str]) -> WorkerSpec {
        WorkerSpec {
            argv: vec!["/bin/sh".into(), "-c".into(), script],
            cwd: std::env::temp_dir(),
            env: path_env(),
            timeout: Duration::from_secs(10),
            secrets: secrets.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    fn run<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f)
    }

    fn start_err(script: String, secrets: &[&str]) -> String {
        match run(RowsWorker::start(spec(script, secrets))) {
            Err(Error::Runtime(m)) => m,
            _ => panic!("start must fail"),
        }
    }

    /// The error of one `call` against a worker that answers `reply` (id 0).
    fn call_err(reply: &str, secrets: &[&str]) -> CallError {
        let script = format!("{READY}; read line; echo '{reply}'");
        run(async {
            let worker = RowsWorker::start(spec(script, secrets)).await.unwrap();
            worker.call(true, json!([1]), None).await.unwrap_err()
        })
    }

    #[test]
    fn ready_accepts_extra_fields_but_not_other_versions() {
        let script = r#"echo '{"v":1,"type":"ready","extra":[1]}'; read line; echo '{"id":0,"ok":true,"outputs":[7]}'"#;
        let out = run(async {
            let worker = RowsWorker::start(spec(script.into(), &[])).await.unwrap();
            worker.call(true, json!([1]), None).await.unwrap()
        });
        assert_eq!(out, json!([7]));
        for bad in [
            r#"{"v":2,"type":"ready"}"#,
            r#"{"v":1,"type":"hello"}"#,
            r#"{"type":"ready"}"#,
        ] {
            assert!(start_err(format!("echo '{bad}'"), &[]).contains("ready"));
        }
    }

    #[test]
    fn reject_and_worker_error_keep_process_alive() {
        // Replies with pid on `"pid"`, `reject` on `"reject"`, `error` on `"err"`.
        let script = sh_loop(
            r#"case "$line" in
                *'"reject"'*) printf '{"id":%s,"ok":false,"reject":{"index":1,"message":"bad row"}}\n' "$id" ;;
                *'"err"'*)    printf '{"id":%s,"ok":false,"error":"division by zero"}\n' "$id" ;;
                *)            printf '{"id":%s,"ok":true,"outputs":[%s]}\n' "$id" "$$" ;;
            esac"#,
        );
        run(async {
            let worker = RowsWorker::start(spec(script, &[])).await.unwrap();
            let pid1 = worker.call(true, json!(["pid"]), None).await.unwrap();

            let err = worker
                .call(true, json!(["ok", "reject"]), None)
                .await
                .unwrap_err();
            assert!(
                matches!(err, CallError::Rejected { index: 1, ref message } if message == "bad row"),
                "{err:?}"
            );
            assert_eq!(worker.call(true, json!(["pid"]), None).await.unwrap(), pid1);

            let err = worker.call(true, json!(["err"]), None).await.unwrap_err();
            assert!(
                matches!(err, CallError::Worker(ref m) if m == "division by zero"),
                "{err:?}"
            );
            assert_eq!(worker.call(true, json!(["pid"]), None).await.unwrap(), pid1);
        });
    }

    #[test]
    fn invalid_replies_kill_and_restart_worker() {
        // First request returns pid; second returns the bad reply under test; third returns new pid.
        let cases = [
            // ok: false with both reject and error
            r#"{"id":$id,"ok":false,"reject":{"index":0,"message":"x"},"error":"y"}"#,
            // ok: false with neither
            r#"{"id":$id,"ok":false}"#,
            // ok: false with reject index out of bounds (batch of 1 -> valid index is 0)
            r#"{"id":$id,"ok":false,"reject":{"index":1,"message":"oob"}}"#,
            // wrong number of outputs (2 for 1 input)
            r#"{"id":$id,"ok":true,"outputs":[1,2]}"#,
            // reply without ok
            r#"{"id":$id,"outputs":[1]}"#,
            // ok: true without outputs
            r#"{"id":$id,"ok":true}"#,
        ];
        for bad_tpl in cases {
            let body = format!(
                r#"case "$line" in
                    *'"bad"'*) printf '%s\n' "{bad}" ;;
                    *) printf '{{"id":%s,"ok":true,"outputs":[%s]}}\n' "$id" "$$" ;;
                esac"#,
                bad = bad_tpl.replace('"', r#"\""#),
            );
            let script = sh_loop(&body);
            run(async {
                let worker = RowsWorker::start(spec(script, &[])).await.unwrap();
                let pid1 = worker.call(true, json!(["pid"]), None).await.unwrap();
                let err = worker.call(true, json!(["bad"]), None).await.unwrap_err();
                assert!(
                    matches!(err, CallError::Failed(Error::Runtime(_))),
                    "{bad_tpl}: got {err:?}"
                );
                let pid2 = worker.call(true, json!(["pid"]), None).await.unwrap();
                assert_ne!(pid1, pid2, "{bad_tpl}: worker must be restarted");
            });
        }
    }

    #[test]
    fn secrets_are_masked_in_every_error_text() {
        let s = ["TOPSECRET", "SHORT"];
        let m = start_err(r#"echo '{"v":"TOPSECRET","type":"ready"}'"#.into(), &s);
        assert!(!m.contains("TOPSECRET"), "{m}");
        let m = start_err("echo 'TOPSECRET and SHORT' >&2".into(), &s);
        assert!(m.contains("*** and ***"), "{m}");

        let CallError::Failed(Error::Runtime(m)) = call_err(r#"{"id":"TOPSECRET","ok":true}"#, &s)
        else {
            panic!("wrong id")
        };
        assert!(m.contains("id") && !m.contains("TOPSECRET"), "{m}");
        let CallError::Worker(m) =
            call_err(r#"{"id":0,"ok":false,"error":"bad SHORT TOPSECRET"}"#, &s)
        else {
            panic!("worker error")
        };
        assert_eq!(m, "bad *** ***");
        let CallError::Rejected { index, message } = call_err(
            r#"{"id":0,"ok":false,"reject":{"index":0,"message":"no TOPSECRET"}}"#,
            &s,
        ) else {
            panic!("reject")
        };
        assert_eq!((index, message.as_str()), (0, "no ***"));
        // Empty secrets are ignored; the longest goes first; trimmed forms are masked too without
        // ever introducing an empty pattern from whitespace-only secrets.
        let r = Redactor::new(&[
            String::new(),
            "   \n\t ".into(),
            "ab".into(),
            "abc".into(),
            "tok\n".into(),
            "  pad  ".into(),
        ]);
        assert_eq!(r.apply("abc ab"), "*** ***");
        assert_eq!(r.apply("bad tok here and tok\n"), "bad *** here and ***");
        assert_eq!(r.apply("x pad y"), "x *** y");
        assert_eq!(r.apply("hello"), "hello");
    }

    #[test]
    fn stderr_keeps_the_end_and_drops_a_secret_cut_by_it() {
        // 11 + 4090 bytes: the last 4096 start inside the secret, at its `TVALUE`.
        let script = "printf SECRETVALUE >&2; i=0; while [ $i -lt 409 ]; do printf aaaaaaaaaa >&2; i=$((i+1)); done; echo END >&2";
        let m = start_err(script.into(), &["SECRETVALUE"]);
        assert!(m.contains("aaaa") && m.ends_with("END"), "{m}");
        assert!(!m.contains("VALUE") && !m.contains("TVALUE"), "{m}");
        // Without a secret the tail is just the end.
        let script = "printf START >&2; i=0; while [ $i -lt 500 ]; do printf bbbbbbbbbb >&2; i=$((i+1)); done; echo END >&2";
        let m = start_err(script.into(), &[]);
        assert!(!m.contains("START") && m.ends_with("bbbbbEND"), "{m}");
        assert!(m.len() <= STDERR_TAIL + 40, "{}", m.len());
    }

    #[test]
    fn cancelled_while_queued_returns_immediately_and_keeps_worker() {
        // Logs every request to a file; blocks on `"slow"` until the `release` signal file appears.
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("seen");
        let release = dir.path().join("release");
        let script = sh_loop(&format!(
            r#"echo "$line" >> "{log}";
            case "$line" in *'"slow"'*) while [ ! -f "{release}" ]; do sleep 0.01; done ;; esac;
            printf '{{"id":%s,"ok":true,"outputs":[%s]}}\n' "$id" "$$""#,
            log = log.display(),
            release = release.display(),
        ));
        run(async {
            let worker = Arc::new(RowsWorker::start(spec(script, &[])).await.unwrap());
            let pid1 = worker.call(true, json!(["pid"]), None).await.unwrap();

            // Pre-cancelled token never touches the worker.
            let pre = CancelSource::new();
            pre.cancel();
            let err = worker
                .call(true, json!(["never"]), Some(&pre.token()))
                .await
                .unwrap_err();
            assert!(
                matches!(err, CallError::Failed(Error::Cancelled)),
                "{err:?}"
            );

            // Start a slow request holding the lock, then queue a second one and cancel it.
            let w1 = Arc::clone(&worker);
            let slow_cancel = CancelSource::new();
            let slow_tok = slow_cancel.token();
            let slow =
                tokio::spawn(async move { w1.call(true, json!(["slow"]), Some(&slow_tok)).await });
            // Wait until the worker actually received `"slow"`.
            let deadline = Instant::now() + Duration::from_secs(5);
            while !std::fs::read_to_string(&log)
                .unwrap_or_default()
                .contains("slow")
            {
                assert!(Instant::now() < deadline, "slow request never started");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            let queued_cancel = CancelSource::new();
            let queued_tok = queued_cancel.token();
            let w2 = Arc::clone(&worker);
            let queued =
                tokio::spawn(
                    async move { w2.call(true, json!(["queued"]), Some(&queued_tok)).await },
                );
            tokio::time::sleep(Duration::from_millis(20)).await;
            queued_cancel.cancel();
            // Must return while `slow` is still blocked on `release`.
            let queued_err = tokio::time::timeout(Duration::from_secs(5), queued)
                .await
                .expect("cancelled waiter did not release while slow was still running")
                .unwrap()
                .unwrap_err();
            assert!(
                matches!(queued_err, CallError::Failed(Error::Cancelled)),
                "{queued_err:?}"
            );
            assert!(!slow.is_finished());

            // Cancelling an already-sent request must NOT interrupt it.
            slow_cancel.cancel();
            std::fs::write(&release, "go").unwrap();
            assert_eq!(slow.await.unwrap().unwrap(), pid1);

            // Worker is still the same process and never saw `"never"` or `"queued"`.
            assert_eq!(worker.call(true, json!(["pid"]), None).await.unwrap(), pid1);
            let seen = std::fs::read_to_string(&log).unwrap();
            assert!(
                !seen.contains("never") && !seen.contains("queued"),
                "{seen}"
            );
        });
    }

    #[test]
    fn dead_idle_worker_restarts_before_writing() {
        let script = sh_loop(r#"printf '{"id":%s,"ok":true,"outputs":[%s]}\n' "$id" "$$""#);
        run(async {
            let worker = RowsWorker::start(spec(script, &[])).await.unwrap();
            let pid1 = worker.call(true, json!(["pid"]), None).await.unwrap()[0]
                .as_u64()
                .unwrap();

            // Kill the idle worker externally and wait for it to die.
            let status = std::process::Command::new("/bin/sh")
                .args(["-c", &format!("kill -9 {pid1}")])
                .status()
                .unwrap();
            assert!(status.success());
            let deadline = Instant::now() + Duration::from_secs(5);
            while std::process::Command::new("/bin/sh")
                .args(["-c", &format!("kill -0 {pid1} 2>/dev/null")])
                .status()
                .unwrap()
                .success()
            {
                // Still alive (or zombie, which `try_wait` will reap).
                // On Unix a zombie still responds to `kill -0`, so check via `ps -o stat=`.
                let stat = std::process::Command::new("ps")
                    .args(["-o", "stat=", "-p", &pid1.to_string()])
                    .output()
                    .unwrap();
                let s = String::from_utf8_lossy(&stat.stdout);
                if s.trim().is_empty() || s.trim().starts_with('Z') {
                    break;
                }
                assert!(Instant::now() < deadline, "worker did not die");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            // First request after idle death must succeed on a freshly spawned worker.
            let pid2 = worker.call(true, json!(["pid"]), None).await.unwrap()[0]
                .as_u64()
                .unwrap();
            assert_ne!(pid1, pid2);
        });
    }

    #[test]
    fn cancel_during_restart_skips_write_and_keeps_new_worker() {
        // Records every start to `spawns`; on the second start creates `restarting` and waits for
        // `release` before sending `ready` so the caller can cancel deterministically mid-restart.
        let dir = tempfile::tempdir().unwrap();
        let spawns = dir.path().join("spawns");
        let restarting = dir.path().join("restarting");
        let release = dir.path().join("release");
        let log = dir.path().join("seen");
        let script = format!(
            r#"echo "$$" >> "{spawns}"
            if [ "$(wc -l < "{spawns}")" -ge 2 ]; then
                : > "{restarting}"
                while [ ! -f "{release}" ]; do sleep 0.01; done
            fi
            {READY};
            while IFS= read -r line; do
                id=$(printf '%s' "$line" | sed 's/.*"id":\([0-9]*\).*/\1/')
                echo "$line" >> "{log}"
                case "$line" in *'"crash"'*) exit 1 ;; esac
                printf '{{"id":%s,"ok":true,"outputs":[%s]}}\n' "$id" "$$"
            done"#,
            spawns = spawns.display(),
            restarting = restarting.display(),
            release = release.display(),
            log = log.display(),
        );
        run(async {
            let worker = Arc::new(RowsWorker::start(spec(script, &[])).await.unwrap());
            // Crash the first worker so the next call has to respawn it.
            let _ = worker.call(true, json!(["crash"]), None).await.unwrap_err();

            let cancel = CancelSource::new();
            let tok = cancel.token();
            let w = Arc::clone(&worker);
            let task =
                tokio::spawn(
                    async move { w.call(true, json!(["after-restart"]), Some(&tok)).await },
                );
            let deadline = Instant::now() + Duration::from_secs(5);
            while !restarting.exists() {
                assert!(Instant::now() < deadline, "restart never started");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.cancel();
            std::fs::write(&release, "go").unwrap();

            let err = task.await.unwrap().unwrap_err();
            assert!(
                matches!(err, CallError::Failed(Error::Cancelled)),
                "{err:?}"
            );

            // The cancelled request was never sent, and the new worker stayed alive (no third spawn).
            let seen = std::fs::read_to_string(&log).unwrap();
            assert!(!seen.contains("after-restart"), "{seen}");
            assert!(worker.call(true, json!(["ok"]), None).await.is_ok());
            let count = std::fs::read_to_string(&spawns).unwrap().lines().count();
            assert_eq!(
                count, 2,
                "restarted worker must be reused without a third spawn"
            );
        });
    }

    #[test]
    fn worker_runs_in_its_own_process_group() {
        let script = sh_loop(
            r#"pgid=$(ps -o pgid= -p $$ | tr -d ' '); printf '{"id":%s,"ok":true,"outputs":[%s]}\n' "$id" "$pgid""#,
        );
        let our_pgid: u64 = String::from_utf8(
            std::process::Command::new("ps")
                .args(["-o", "pgid=", "-p", &std::process::id().to_string()])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .parse()
        .unwrap();
        let child_pgid = run(async {
            let worker = RowsWorker::start(spec(script, &[])).await.unwrap();
            worker.call(true, json!(["pgid"]), None).await.unwrap()[0]
                .as_u64()
                .unwrap()
        });
        assert_ne!(child_pgid, our_pgid);
    }
}
