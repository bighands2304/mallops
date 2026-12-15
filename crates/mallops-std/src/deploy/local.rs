//! `std/deploy.local`: a detached `mallops serve` in its own process group.

use std::io::{Read as _, Seek as _, SeekFrom};
use std::time::{Duration, Instant};

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context, DraftPayload,
    Error, Inputs, Manifest, OutputDraft, OutputDrafts, Port, Stage,
};
use serde_json::Value;

use super::{Common, Launcher, Record, health, http_get, probe_addr, read_record, state_file};

const POLL: Duration = Duration::from_millis(200);
const TERM_GRACE: Duration = Duration::from_secs(10);
const TAIL_LINES: usize = 20;

pub(super) struct DeployLocal {
    spec: BlockSpec,
    launcher: Launcher,
}

impl DeployLocal {
    pub(super) fn new(launcher: Launcher) -> Self {
        Self {
            spec: BlockSpec::new("std/deploy.local", "1.0.0", Stage::Deploy)
                .with_input(Port::new("package", ArtifactKind::Package))
                .with_output(Port::new("deployment", ArtifactKind::Blob).with_format("json")),
            launcher,
        }
    }
}

impl Block for DeployLocal {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        let c: Common =
            serde_json::from_value(config.clone()).map_err(|e| Error::Config(e.to_string()))?;
        c.check()?;
        if c.image.is_some() || c.mallops_bin.is_some() {
            return Err(Error::Config(
                "`image` and `mallops_bin` belong to std/deploy.docker".into(),
            ));
        }
        Ok(())
    }

    fn cache_policy<'a>(&'a self, _ctx: &'a Context) -> BoxFuture<'a, Result<CachePolicy, Error>> {
        Box::pin(async { Ok(CachePolicy::Uncacheable) })
    }

    fn run<'a>(
        &'a self,
        ctx: &'a Context,
        inputs: Inputs,
    ) -> BoxFuture<'a, Result<BlockOutcome, Error>> {
        Box::pin(async move {
            let cfg: Common = ctx.config_as()?;
            cfg.check()?;
            if self.launcher.state_dir.as_os_str().is_empty() {
                return Err(Error::Runtime(
                    "std/deploy.local needs a pipeline file to locate its state".into(),
                ));
            }
            // Fail before starting anything when the token is missing.
            if let Some(name) = &cfg.auth_token_secret {
                ctx.secret(name)?;
            }
            let package = inputs.get("package")?.id().to_string();
            let record = deploy(&self.launcher, &cfg, &package, ctx).await?;
            let bytes = serde_json::to_vec_pretty(&record)
                .map_err(|e| Error::Runtime(format!("deployment record: {e}")))?;
            let draft = OutputDraft::new(
                Manifest::new(ArtifactKind::Blob, "json"),
                DraftPayload::Bytes(bytes),
            );
            Ok(BlockOutcome::Produced(
                OutputDrafts::new().with("deployment", draft),
            ))
        })
    }
}

#[cfg(unix)]
async fn deploy(l: &Launcher, cfg: &Common, package: &str, ctx: &Context) -> Result<Record, Error> {
    use std::process::Stdio;

    let probe = cfg.probe_addr();
    let endpoint = cfg.endpoint();
    if let Some(old) = read_record(&l.state_dir, &cfg.name)? {
        // Same package, same endpoint, same live process: nothing to do.
        let h = health(&probe).await;
        let same = old.target == "local"
            && old.package == package
            && old.endpoint == endpoint
            && h.as_ref()
                .is_some_and(|h| h["package"] == package && old.pid.is_some_and(|p| h["pid"] == p));
        if same {
            return Ok(old);
        }
        stop(&old).await?;
    }

    std::fs::create_dir_all(&l.state_dir)
        .map_err(|e| Error::Runtime(format!("{}: {e}", l.state_dir.display())))?;
    let log_path = state_file(&l.state_dir, &cfg.name, "log");
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|e| Error::Runtime(format!("{}: {e}", log_path.display())))?;
    let start = log.metadata().map_or(0, |m| m.len());
    let io = |e: std::io::Error| Error::Runtime(format!("{}: {e}", log_path.display()));

    let mut cmd = tokio::process::Command::new(&l.program);
    cmd.args(&l.args)
        .args(["serve", package, "--host", &cfg.host, "--port"])
        .arg(cfg.port.to_string())
        .stdin(Stdio::null())
        .stdout(log.try_clone().map_err(io)?)
        .stderr(log)
        // ponytail: own group (not setsid, which needs unsafe `pre_exec`); a terminal's SIGHUP
        // still reaches it through the session.
        .process_group(0);
    if cfg.trust_unsafe_flavors {
        cmd.arg("--trust-unsafe-flavors");
    }
    if let Some(n) = &cfg.auth_token_secret {
        cmd.args(["--auth-token-secret", n]);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| Error::Runtime(format!("cannot start `{}`: {e}", l.program.display())))?;
    let pid = child
        .id()
        .ok_or_else(|| Error::Runtime("server exited immediately".into()))?;

    let deadline = Instant::now() + Duration::from_secs(cfg.ready_timeout_secs);
    let outcome = loop {
        if ctx.cancel().is_cancelled() {
            break Err(Error::Cancelled);
        }
        if let Ok(Some(status)) = child.try_wait() {
            break Err(Error::Runtime(format!("server exited ({status})")));
        }
        if let Ok((200, body)) = http_get(&probe, "/ready").await
            && serde_json::from_str::<Value>(&body).is_ok_and(|v| v["package"] == package)
        {
            // A foreign server on the port also answers: it must be our child.
            if health(&probe).await.is_some_and(|h| h["pid"] == pid) {
                break Ok(());
            }
            break Err(Error::Runtime(format!(
                "{probe} is served by another process"
            )));
        }
        if Instant::now() >= deadline {
            break Err(Error::Runtime(format!(
                "server not ready after {}s",
                cfg.ready_timeout_secs
            )));
        }
        tokio::time::sleep(POLL).await;
    };
    if let Err(e) = outcome {
        kill_group(pid, nix::sys::signal::Signal::SIGKILL);
        let _ = child.wait().await;
        if matches!(e, Error::Cancelled) {
            return Err(e);
        }
        return Err(Error::Runtime(format!("{e}\n{}", tail(&log_path, start))));
    }

    let record = Record {
        target: "local".into(),
        name: cfg.name.clone(),
        package: package.into(),
        endpoint,
        pid: Some(pid),
        container: None,
        image: None,
    };
    let rec_path = state_file(&l.state_dir, &cfg.name, "json");
    let bytes = serde_json::to_vec_pretty(&record)
        .map_err(|e| Error::Runtime(format!("deployment record: {e}")))?;
    if let Err(e) = std::fs::write(&rec_path, bytes) {
        kill_group(pid, nix::sys::signal::Signal::SIGKILL);
        return Err(Error::Runtime(format!("{}: {e}", rec_path.display())));
    }
    // The child stays running after this process exits; it is reaped by init.
    drop(child);
    Ok(record)
}

#[cfg(not(unix))]
async fn deploy(_: &Launcher, _: &Common, _: &str, _: &Context) -> Result<Record, Error> {
    Err(Error::Runtime(
        "std/deploy.local is supported on Unix only".into(),
    ))
}

/// Last [`TAIL_LINES`] lines the server wrote to `log` since byte `from`.
#[cfg(unix)]
fn tail(log: &std::path::Path, from: u64) -> String {
    let mut text = String::new();
    if let Ok(mut f) = std::fs::File::open(log)
        && f.seek(SeekFrom::Start(from)).is_ok()
    {
        let mut bytes = Vec::new();
        let _ = f.read_to_end(&mut bytes);
        text = String::from_utf8_lossy(&bytes).into_owned();
    }
    let lines: Vec<&str> = text.lines().collect();
    let shown = &lines[lines.len().saturating_sub(TAIL_LINES)..];
    format!("server log ({}):\n{}", log.display(), shown.join("\n"))
}

#[cfg(unix)]
fn kill_group(pid: u32, sig: nix::sys::signal::Signal) {
    if let Ok(raw) = i32::try_from(pid)
        && raw > 0
    {
        // ESRCH (already gone) is expected.
        let _ = nix::sys::signal::killpg(nix::unistd::Pid::from_raw(raw), sig);
    }
}

/// Stops the server of `record`; see [`super::stop`].
#[cfg(unix)]
pub(super) async fn stop(record: &Record) -> Result<String, Error> {
    use nix::sys::signal::Signal;

    let name = &record.name;
    let addr = record
        .endpoint
        .strip_prefix("http://")
        .map(|hp| hp.rsplit_once(':'))
        .and_then(|hp| hp.map(|(h, p)| (h, p.parse::<u16>().ok())))
        .and_then(|(h, p)| p.map(|p| probe_addr(h, p)))
        .ok_or_else(|| Error::Runtime(format!("bad endpoint `{}`", record.endpoint)))?;
    let Some(pid) = record.pid else {
        return Err(Error::Runtime(format!("record of `{name}` has no pid")));
    };
    let Some(h) = health(&addr).await else {
        return Ok(format!("{name}: not running (record removed)"));
    };
    // Loading (`package: null`) still counts: serve was started for this package.
    let ours = h["pid"] == pid && (h["package"].is_null() || h["package"] == record.package);
    if !ours {
        return Ok(format!(
            "{name}: {addr} is not served by pid {pid}, nothing killed (record removed)"
        ));
    }
    kill_group(pid, Signal::SIGTERM);
    let deadline = Instant::now() + TERM_GRACE;
    while health(&addr).await.is_some_and(|h| h["pid"] == pid) {
        if Instant::now() >= deadline {
            kill_group(pid, Signal::SIGKILL);
            tokio::time::sleep(POLL).await;
            break;
        }
        tokio::time::sleep(POLL).await;
    }
    if health(&addr).await.is_some_and(|h| h["pid"] == pid) {
        return Err(Error::Runtime(format!("pid {pid} did not stop")));
    }
    Ok(format!("{name}: stopped (pid {pid})"))
}

#[cfg(not(unix))]
pub(super) async fn stop(_: &Record) -> Result<String, Error> {
    Err(Error::Runtime(
        "std/deploy.local is supported on Unix only".into(),
    ))
}
