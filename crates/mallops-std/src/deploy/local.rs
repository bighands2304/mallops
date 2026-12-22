//! `std/deploy.local`: a detached `mallops serve` in its own process group.

// ponytail: the Unix-only implementation is cfg-gated below; the rest is unused elsewhere.
#![cfg_attr(not(unix), allow(dead_code, unused_imports))]

use std::path::Path;
use std::time::{Duration, Instant};

use mallops_core::{
    ArtifactKind, Block, BlockOutcome, BlockSpec, BoxFuture, CachePolicy, Context, Error, Inputs,
    Port, Stage,
};
use serde_json::Value;

use super::{Common, Launcher, Record, outcome, preflight};
use super::{health, probe_addr, read_record, state_file, wait_ready, write_record};

const POLL: Duration = Duration::from_millis(200);
const TERM_GRACE: Duration = Duration::from_secs(10);
const TAIL_LINES: usize = 20;

pub(super) struct DeployLocal {
    spec: BlockSpec,
    launcher: Launcher,
}

impl DeployLocal {
    pub(super) fn new(launcher: Launcher) -> Self {
        let spec = BlockSpec::new("std/deploy.local", "0.1.0", Stage::Deploy)
            .with_input(Port::new("package", ArtifactKind::Package))
            .with_output(Port::new("deployment", ArtifactKind::Blob).with_format("json"));
        #[cfg(feature = "schema")]
        let spec = spec.with_config_schema(config_schema());
        Self { spec, launcher }
    }
}

/// Schema of [`Common`] without the `docker`-only fields.
#[cfg(feature = "schema")]
fn config_schema() -> Value {
    let mut schema = crate::schema_of::<Common>();
    for key in ["image", "mallops_bin"] {
        let removed = schema["properties"]
            .as_object_mut()
            .and_then(|p| p.remove(key));
        assert!(removed.is_some(), "no `{key}` in the deploy schema");
    }
    schema
}

impl Block for DeployLocal {
    fn spec(&self) -> &BlockSpec {
        &self.spec
    }

    fn validate_config(&self, config: &Value) -> Result<(), Error> {
        let c = Common::parse(config)?;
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
            let state_dir = preflight(&self.launcher, &cfg, ctx, "std/deploy.local")?;
            let package = inputs.get("package")?.id().to_string();
            outcome(&deploy(&self.launcher, state_dir, &cfg, &package, ctx).await?)
        })
    }
}

#[cfg(unix)]
async fn deploy(
    l: &Launcher,
    state_dir: &Path,
    cfg: &Common,
    package: &str,
    ctx: &Context,
) -> Result<Record, Error> {
    use std::process::Stdio;

    let probe = probe_addr(&cfg.host, cfg.port);
    let want = cfg.record("local", package);
    if let Some(old) = read_record(state_dir, &cfg.name)? {
        // Same settings, same live process: nothing to do.
        let h = health(&probe).await;
        let same = old.same_config(&want)
            && h.as_ref()
                .is_some_and(|h| h["package"] == package && old.pid.is_some_and(|p| h["pid"] == p));
        if same {
            return Ok(old);
        }
        // Whatever the old target was; removes the record, so a failed start leaves none.
        super::stop(state_dir, &cfg.name).await?;
    }

    std::fs::create_dir_all(state_dir)
        .map_err(|e| Error::Runtime(format!("{}: {e}", state_dir.display())))?;
    let log_path = state_file(state_dir, &cfg.name, "log");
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
        // The readiness probe is HTTP: never inherit `serve.transport: grpc`.
        .args(["--transport", "http"])
        .stdin(Stdio::null())
        .stdout(log.try_clone().map_err(io)?)
        .stderr(log)
        // ponytail: own group (not setsid, which needs unsafe `pre_exec`); a terminal's SIGHUP
        // still reaches it through the session.
        .process_group(0);
    // Other `MALLOPS_SECRET_*` of the pipeline are not the server's business.
    for (k, _) in std::env::vars_os() {
        let own = cfg
            .auth_token_secret
            .as_ref()
            .is_some_and(|n| k.to_string_lossy() == format!("MALLOPS_SECRET_{n}"));
        if k.to_string_lossy().starts_with("MALLOPS_SECRET_") && !own {
            cmd.env_remove(k);
        }
    }
    if cfg.trust_unsafe_flavors {
        cmd.arg("--trust-unsafe-flavors");
    }
    if let Some(n) = &cfg.auth_token_secret {
        cmd.args(["--auth-token-secret", n]);
    }
    let child = cmd
        .spawn()
        .map_err(|e| Error::Runtime(format!("cannot start `{}`: {e}", l.program.display())))?;
    let pid = child
        .id()
        .ok_or_else(|| Error::Runtime("server exited immediately".into()))?;
    // `Mutex` only so the liveness probe below is `Send`.
    let child = std::sync::Mutex::new(child);

    let outcome = async {
        wait_ready(ctx, &probe, package, cfg.ready_timeout_secs, POLL, || {
            let exited = child
                .lock()
                .ok()
                .and_then(|mut c| c.try_wait().ok().flatten());
            Box::pin(std::future::ready(match exited {
                Some(status) => Err(Error::Runtime(format!("server exited ({status})"))),
                None => Ok(()),
            }))
        })
        .await?;
        // A foreign server on the port also answers: it must be our child.
        if health(&probe).await.is_some_and(|h| h["pid"] == pid) {
            Ok(())
        } else {
            Err(Error::Runtime(format!(
                "{probe} is served by another process"
            )))
        }
    }
    .await;
    if let Err(e) = outcome {
        kill_group(pid, nix::sys::signal::Signal::SIGKILL);
        reap(child).await;
        if matches!(e, Error::Cancelled) {
            return Err(e);
        }
        return Err(Error::Runtime(format!("{e}\n{}", tail(&log_path, start))));
    }

    let record = Record {
        pid: Some(pid),
        ..want
    };
    if let Err(e) = write_record(state_dir, &record) {
        kill_group(pid, nix::sys::signal::Signal::SIGKILL);
        reap(child).await;
        return Err(e);
    }
    // The child stays running after this process exits; it is reaped by init.
    drop(child);
    Ok(record)
}

#[cfg(not(unix))]
async fn deploy(_: &Launcher, _: &Path, _: &Common, _: &str, _: &Context) -> Result<Record, Error> {
    Err(Error::Runtime(
        "std/deploy.local is supported on Unix only".into(),
    ))
}

#[cfg(unix)]
async fn reap(child: std::sync::Mutex<tokio::process::Child>) {
    if let Ok(mut c) = child.into_inner() {
        let _ = c.wait().await;
    }
}

/// Last [`TAIL_LINES`] lines the server wrote to `log` since byte `from`.
#[cfg(unix)]
fn tail(log: &std::path::Path, from: u64) -> String {
    let bytes = std::fs::read(log).unwrap_or_default();
    let text = String::from_utf8_lossy(
        bytes
            .get(usize::try_from(from).unwrap_or(0)..)
            .unwrap_or_default(),
    );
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

/// `host:port` to probe, from the endpoint of `record`.
#[cfg(unix)]
fn addr_of(record: &Record) -> Result<String, Error> {
    record
        .endpoint
        .strip_prefix("http://")
        .map(|hp| hp.rsplit_once(':'))
        .and_then(|hp| hp.map(|(h, p)| (h, p.parse::<u16>().ok())))
        .and_then(|(h, p)| p.map(|p| probe_addr(h, p)))
        .ok_or_else(|| Error::Runtime(format!("bad endpoint `{}`", record.endpoint)))
}

/// Whether the `/health` answer `h` is the server of `pid` for `package`. Loading
/// (`package: null`) still counts: serve was started for this package.
#[cfg(unix)]
fn is_ours(h: &Value, pid: u32, package: &str) -> bool {
    h["pid"] == pid && (h["package"].is_null() || h["package"] == package)
}

/// Whether the server of `record` is up and is the recorded process (same rule as `stop`).
#[cfg(unix)]
pub(super) async fn is_running(record: &Record) -> bool {
    let (Ok(addr), Some(pid)) = (addr_of(record), record.pid) else {
        return false;
    };
    health(&addr)
        .await
        .is_some_and(|h| is_ours(&h, pid, &record.package))
}

#[cfg(not(unix))]
pub(super) async fn is_running(_: &Record) -> bool {
    false
}

/// Stops the server of `record`; see [`super::stop`].
#[cfg(unix)]
pub(super) async fn stop(record: &Record) -> Result<String, Error> {
    use nix::sys::signal::Signal;

    let name = &record.name;
    let addr = addr_of(record)?;
    let Some(pid) = record.pid else {
        return Err(Error::Runtime(format!("record of `{name}` has no pid")));
    };
    let Some(h) = health(&addr).await else {
        return Ok(format!("{name}: not running (record removed)"));
    };
    if !is_ours(&h, pid, &record.package) {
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

#[cfg(all(test, unix))]
mod tests {
    use serde_json::json;

    use super::is_ours;

    #[test]
    fn ours_needs_same_pid_and_package_or_loading() {
        assert!(!is_ours(&json!({"pid": 2, "package": "P"}), 1, "P"));
        assert!(!is_ours(&json!({"pid": 1, "package": "Q"}), 1, "P"));
        assert!(is_ours(&json!({"pid": 1, "package": null}), 1, "P"));
        assert!(is_ours(&json!({"pid": 1, "package": "P"}), 1, "P"));
    }
}
