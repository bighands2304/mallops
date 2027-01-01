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

#[cfg(unix)]
use super::addr_of;
#[cfg(unix)]
use super::health;
use super::{Common, Launcher, Probe, Record, Resolved, Transport, outcome, preflight, prepare};
use super::{grpc_probe, http_ready, probe_addr};
use super::{read_record, state_file, wait_ready, write_record};

const POLL: Duration = Duration::from_millis(200);
const TERM_GRACE: Duration = Duration::from_secs(10);
const TAIL_LINES: usize = 20;

pub(super) struct DeployLocal {
    spec: BlockSpec,
    launcher: Launcher,
}

impl DeployLocal {
    pub(super) fn new(launcher: Launcher) -> Self {
        let spec = BlockSpec::new("std/deploy.local", "0.2.0", Stage::Deploy)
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
            let package = inputs.get("package")?;
            let resolved = prepare(&self.launcher, &cfg, package, ctx, false).await?;
            outcome(&deploy(&self.launcher, state_dir, &cfg, &resolved, ctx).await?)
        })
    }
}

#[cfg(unix)]
async fn deploy(
    l: &Launcher,
    state_dir: &Path,
    cfg: &Common,
    resolved: &Resolved,
    ctx: &Context,
) -> Result<Record, Error> {
    use std::process::Stdio;

    let package = resolved.package.as_str();
    let transport = resolved.transport;
    let probe = probe_addr(&cfg.host, cfg.port);
    let want = cfg.record("local", package, transport);
    if let Some(old) = read_record(state_dir, &cfg.name)? {
        // Same settings, same live process: nothing to do.
        if old.same_config(&want)
            && let Some(pid) = old.pid
            && check(&old, &probe, pid).await == (Probe::Ours { ready: true })
        {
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
        .stdin(Stdio::null())
        .stdout(log.try_clone().map_err(io)?)
        .stderr(log)
        // ponytail: own group (not setsid, which needs unsafe `pre_exec`); a terminal's SIGHUP
        // still reaches it through the session.
        .process_group(0);
    if !resolved.is_graph {
        // Always explicit for 0.2 packages: the probe must match, whatever `serve.transport` says.
        cmd.args(["--transport", transport.as_str()]);
    }
    // Other `MALLOPS_SECRET_*` of the pipeline are not the server's business.
    for (k, _) in std::env::vars_os() {
        if strip_secret_var(&k.to_string_lossy(), cfg, resolved) {
            cmd.env_remove(k);
        }
    }
    if cfg.trust_unsafe_flavors {
        cmd.arg("--trust-unsafe-flavors");
    }
    if cfg.trust_package_io {
        cmd.arg("--trust-package-io");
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
        wait_ready(ctx, cfg.ready_timeout_secs, POLL, || {
            let exited = child
                .lock()
                .ok()
                .and_then(|mut c| c.try_wait().ok().flatten());
            let probe = &probe;
            Box::pin(async move {
                if let Some(status) = exited {
                    return Err(Error::Runtime(format!("server exited ({status})")));
                }
                // `None`: the port is served by another process.
                let ready = match transport {
                    // A foreign HTTP server also answers `/ready`: it must be our child.
                    Transport::Http if http_ready(probe, package).await => health(probe)
                        .await
                        .is_some_and(|h| h["pid"] == pid)
                        .then_some(true),
                    Transport::Http => Some(false),
                    Transport::Grpc => match grpc_pid(probe, pid).await {
                        Probe::Ours { ready } => Some(ready),
                        Probe::NoAnswer => Some(false),
                        Probe::Other => None,
                    },
                };
                ready.ok_or_else(|| Error::Runtime(format!("{probe} is served by another process")))
            })
        })
        .await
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
async fn deploy(
    _: &Launcher,
    _: &Path,
    _: &Common,
    _: &Resolved,
    _: &Context,
) -> Result<Record, Error> {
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

/// Whether environment variable `key` is a `MALLOPS_SECRET_*` not needed by the deployed server.
#[cfg(unix)]
fn strip_secret_var(key: &str, cfg: &Common, resolved: &Resolved) -> bool {
    key.strip_prefix("MALLOPS_SECRET_").is_some_and(|secret| {
        cfg.auth_token_secret.as_deref() != Some(secret) && !resolved.secrets.contains(secret)
    })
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

/// Whether the `/health` answer `h` is the server of `pid` for `package`. Loading
/// (`package: null`) still counts: serve was started for this package.
#[cfg(unix)]
fn is_ours(h: &Value, pid: u32, package: &str) -> bool {
    h["pid"] == pid
        && h.get("package")
            .is_some_and(|p| p.is_null() || p == package)
}

/// The gRPC server of process `pid` at `addr`.
#[cfg(unix)]
async fn grpc_pid(addr: &str, pid: u32) -> Probe {
    let absent = crate::pid_service(0);
    grpc_probe(addr, &crate::pid_service(pid), Some(&absent)).await
}

/// Whether what answers at `addr` is, now, the server of `record` running as `pid`, probed with
/// the transport of the record.
#[cfg(unix)]
async fn check(record: &Record, addr: &str, pid: u32) -> Probe {
    match Transport::of_endpoint(&record.endpoint) {
        Transport::Grpc => grpc_pid(addr, pid).await,
        Transport::Http => match health(addr).await {
            None => Probe::NoAnswer,
            Some(h) if is_ours(&h, pid, &record.package) => Probe::Ours {
                ready: !h["package"].is_null(),
            },
            Some(_) => Probe::Other,
        },
    }
}

/// Whether the server of `record` is up and is the recorded process (same rule as `stop`).
#[cfg(unix)]
pub(super) async fn is_running(record: &Record) -> bool {
    let (Ok(addr), Some(pid)) = (addr_of(record), record.pid) else {
        return false;
    };
    matches!(check(record, &addr, pid).await, Probe::Ours { .. })
}

#[cfg(not(unix))]
pub(super) async fn is_running(_: &Record) -> bool {
    false
}

/// Whether `addr` is, now, confirmed to be the HTTP server of `record`: asked before a token is
/// sent there, so the recorded process must also be alive.
#[cfg(unix)]
pub(super) async fn confirmed(record: &Record, addr: &str) -> bool {
    let Some(pid) = record.pid else {
        return false;
    };
    let answers = health(addr)
        .await
        .is_some_and(|h| is_ours(&h, pid, &record.package));
    // Last, closest to the request that carries the token.
    answers
        && i32::try_from(pid).is_ok_and(|p| {
            p > 0 && nix::sys::signal::kill(nix::unistd::Pid::from_raw(p), None).is_ok()
        })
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
    match check(record, &addr, pid).await {
        Probe::NoAnswer => return Ok(format!("{name}: not running (record removed)")),
        Probe::Other => {
            return Ok(format!(
                "{name}: {addr} is not served by pid {pid}, nothing killed (record removed)"
            ));
        }
        Probe::Ours { .. } => {}
    }
    let ours = async || matches!(check(record, &addr, pid).await, Probe::Ours { .. });
    kill_group(pid, Signal::SIGTERM);
    let deadline = Instant::now() + TERM_GRACE;
    while ours().await {
        if Instant::now() >= deadline {
            kill_group(pid, Signal::SIGKILL);
            tokio::time::sleep(POLL).await;
            break;
        }
        tokio::time::sleep(POLL).await;
    }
    if ours().await {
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

    use super::super::tests::context;
    use super::*;

    /// A "server" that writes its pid to `pid_file` and sleeps, never opening the port.
    fn sleeper(pid_file: &Path) -> Launcher {
        let script = format!("echo $$ > '{}'; exec sleep 60", pid_file.display());
        Launcher::new("sh".into(), vec!["-c".into(), script], None, None)
    }

    fn grpc_config(port: u16, ready_timeout_secs: u64) -> Common {
        Common::parse(&json!({
            "name": "a", "port": port, "transport": "grpc",
            "ready_timeout_secs": ready_timeout_secs
        }))
        .unwrap()
    }

    fn grpc_resolved() -> Resolved {
        Resolved {
            package: "P".into(),
            transport: Transport::Grpc,
            is_graph: false,
            env: Default::default(),
            secrets: Default::default(),
        }
    }

    fn assert_gone(pid_file: &Path) {
        let pid = std::fs::read_to_string(pid_file).unwrap();
        let pid = nix::unistd::Pid::from_raw(pid.trim().parse().unwrap());
        assert!(nix::sys::signal::kill(pid, None).is_err(), "still alive");
    }

    /// Serves only the health service of `health` on `l`.
    #[cfg(feature = "serve-grpc")]
    async fn serve_health<S: tonic_health::pb::health_server::Health>(
        l: tokio::net::TcpListener,
        health: tonic_health::pb::health_server::HealthServer<S>,
    ) {
        tonic::transport::Server::builder()
            .add_service(health)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(l))
            .await
            .unwrap();
    }

    /// A gRPC server that never answers: no record, and the started process is gone.
    #[tokio::test]
    async fn never_ready_leaves_no_record_and_no_process() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let l = sleeper(&pid_file);
        // Bound but not listening: nothing answers, and no parallel test can take the port.
        let reserved = tokio::net::TcpSocket::new_v4().unwrap();
        reserved.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let cfg = grpc_config(reserved.local_addr().unwrap().port(), 1);
        let e = deploy(&l, dir.path(), &cfg, &grpc_resolved(), &context(dir.path()))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("not ready after 1s"), "{e}");
        assert!(read_record(dir.path(), "a").unwrap().is_none());
        assert_gone(&pid_file);
    }

    /// The started server answers `NOT_SERVING` (still loading) until the timeout.
    #[cfg(feature = "serve-grpc")]
    #[tokio::test]
    async fn not_serving_is_not_ready() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("pid");
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let file = pid_file.clone();
        // Probes wait in the backlog until the pid is known and registered.
        tokio::spawn(async move {
            let pid = loop {
                match std::fs::read_to_string(&file) {
                    Ok(s) if s.ends_with('\n') => break s.trim().parse().unwrap(),
                    _ => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            };
            let (reporter, health) = tonic_health::server::health_reporter();
            let loading = tonic_health::ServingStatus::NotServing;
            reporter
                .set_service_status(crate::pid_service(pid), loading)
                .await;
            serve_health(l, health).await;
        });
        let cfg = grpc_config(port, 1);
        let e = deploy(
            &sleeper(&pid_file),
            dir.path(),
            &cfg,
            &grpc_resolved(),
            &context(dir.path()),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("not ready after 1s"), "{e}");
        assert!(read_record(dir.path(), "a").unwrap().is_none());
        assert_gone(&pid_file);
    }

    /// Another gRPC server holds the port: an error at once, not after the timeout.
    #[cfg(feature = "serve-grpc")]
    #[tokio::test]
    async fn foreign_server_on_the_port_fails_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let (_reporter, health) = tonic_health::server::health_reporter();
        tokio::spawn(serve_health(l, health));
        let launcher = sleeper(&dir.path().join("pid"));
        let cfg = grpc_config(port, 5);
        let e = deploy(
            &launcher,
            dir.path(),
            &cfg,
            &grpc_resolved(),
            &context(dir.path()),
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("served by another process"), "{e}");
        assert!(read_record(dir.path(), "a").unwrap().is_none());
    }

    /// The recorded pid was recycled by a process that is not the server on the port.
    #[cfg(feature = "serve-grpc")]
    #[tokio::test]
    async fn stop_never_signals_a_pid_the_server_does_not_confirm() {
        use std::os::unix::process::CommandExt as _;

        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let server = crate::serve::Server::new(crate::serve::ServeOptions::default()).unwrap();
        tokio::spawn(server.run_grpc(l, std::future::pending()));
        let mut sleep = std::process::Command::new("sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .unwrap();
        let record: Record = serde_json::from_value(json!({
            "target": "local", "name": "a", "package": "P",
            "endpoint": format!("grpc://{addr}"), "pid": sleep.id()
        }))
        .unwrap();
        assert!(!is_running(&record).await);
        let note = stop(&record).await.unwrap();
        let alive = sleep.try_wait().unwrap().is_none();
        sleep.kill().unwrap();
        sleep.wait().unwrap();
        assert!(note.contains("nothing killed"), "{note}");
        assert!(alive, "a foreign process was signalled");
    }

    /// A server that also knows the impossible name is not believed about the recorded pid.
    #[cfg(feature = "serve-grpc")]
    #[tokio::test]
    async fn stop_ignores_a_server_that_knows_every_pid() {
        use std::os::unix::process::CommandExt as _;

        let mut sleep = std::process::Command::new("sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (reporter, health) = tonic_health::server::health_reporter();
        for pid in [0, sleep.id()] {
            let up = tonic_health::ServingStatus::Serving;
            reporter
                .set_service_status(crate::pid_service(pid), up)
                .await;
        }
        tokio::spawn(serve_health(l, health));
        let record: Record = serde_json::from_value(json!({
            "target": "local", "name": "a", "package": "P",
            "endpoint": format!("grpc://{addr}"), "pid": sleep.id()
        }))
        .unwrap();
        let running = is_running(&record).await;
        let note = stop(&record).await;
        let alive = sleep.try_wait().unwrap().is_none();
        let _ = sleep.kill();
        sleep.wait().unwrap();
        assert!(!running);
        assert!(alive, "a foreign process was signalled");
        let note = note.unwrap();
        assert!(note.contains("nothing killed"), "{note}");
    }

    /// A record as written by 0.2.0 (HTTP, no other fields) is read and can be stopped.
    #[tokio::test]
    async fn old_record_is_read_and_stopped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            state_file(dir.path(), "a", "json"),
            r#"{"target":"local","name":"a","package":"P","endpoint":"http://127.0.0.1:1","pid":999999}"#,
        )
        .unwrap();
        let note = super::super::stop(dir.path(), "a").await.unwrap();
        assert!(note.contains("not running"), "{note}");
        assert!(read_record(dir.path(), "a").unwrap().is_none());
    }

    #[test]
    fn ours_needs_same_pid_and_package_or_loading() {
        assert!(!is_ours(&json!({"pid": 1}), 1, "P"));
        assert!(!is_ours(&json!({"pid": 2, "package": "P"}), 1, "P"));
        assert!(!is_ours(&json!({"pid": 1, "package": "Q"}), 1, "P"));
        assert!(is_ours(&json!({"pid": 1, "package": null}), 1, "P"));
        assert!(is_ours(&json!({"pid": 1, "package": "P"}), 1, "P"));
    }

    #[test]
    fn strip_secret_var_keeps_auth_token_and_graph_secrets() {
        let cfg = Common::parse(&json!({ "name": "a", "auth_token_secret": "AUTH" })).unwrap();
        let resolved = Resolved {
            secrets: ["GRAPH_KEY".into()].into_iter().collect(),
            ..grpc_resolved()
        };
        assert!(!strip_secret_var("PATH", &cfg, &resolved));
        assert!(!strip_secret_var("MALLOPS_SECRET_AUTH", &cfg, &resolved));
        assert!(!strip_secret_var(
            "MALLOPS_SECRET_GRAPH_KEY",
            &cfg,
            &resolved
        ));
        assert!(strip_secret_var("MALLOPS_SECRET_OTHER", &cfg, &resolved));
    }

    #[tokio::test]
    async fn spawn_passes_trust_package_io_and_filters_secret_env() {
        const GUARD: &str = "MALLOPS_DEPLOY_LOCAL_ENV_TEST";
        if std::env::var_os(GUARD).is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "deploy::local::tests::spawn_passes_trust_package_io_and_filters_secret_env",
                ])
                .env(GUARD, "1")
                .env("MALLOPS_SECRET_AUTH", "v-auth")
                .env("MALLOPS_SECRET_GRAPH_KEY", "v-graph")
                .env("MALLOPS_SECRET_FOREIGN", "v-foreign")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let args_file = dir.path().join("args");
        let env_file = dir.path().join("env");
        let script = format!(
            "printf '%s\\n' \"$@\" > '{}'; env | cut -d= -f1 > '{}'; exit 1",
            args_file.display(),
            env_file.display()
        );
        let l = Launcher::new(
            "sh".into(),
            vec!["-c".into(), script, "sh".into()],
            None,
            None,
        );
        let resolved = Resolved {
            package: "PKG".into(),
            transport: Transport::Http,
            is_graph: true,
            env: Default::default(),
            secrets: ["GRAPH_KEY".into()].into_iter().collect(),
        };

        let run = async |trust_io: bool| {
            let cfg = Common::parse(&json!({
                "name": "a",
                "port": 1,
                "auth_token_secret": "AUTH",
                "trust_package_io": trust_io,
                "ready_timeout_secs": 5,
            }))
            .unwrap();
            let err = deploy(&l, dir.path(), &cfg, &resolved, &context(dir.path()))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("server exited"), "{err}");
            let lines = |p: &Path| -> Vec<String> {
                std::fs::read_to_string(p)
                    .unwrap()
                    .lines()
                    .map(str::to_owned)
                    .collect()
            };
            (lines(&args_file), lines(&env_file))
        };

        let (argv, names) = run(true).await;
        assert!(argv.iter().any(|a| a == "--trust-package-io"), "{argv:?}");
        assert!(!argv.iter().any(|a| a == "--transport"), "{argv:?}");
        assert!(
            names.iter().any(|n| n == "MALLOPS_SECRET_AUTH"),
            "{names:?}"
        );
        assert!(
            names.iter().any(|n| n == "MALLOPS_SECRET_GRAPH_KEY"),
            "{names:?}"
        );
        assert!(
            !names.iter().any(|n| n == "MALLOPS_SECRET_FOREIGN"),
            "{names:?}"
        );

        let (argv_off, _) = run(false).await;
        assert!(
            !argv_off.iter().any(|a| a == "--trust-package-io"),
            "{argv_off:?}"
        );
    }
}
